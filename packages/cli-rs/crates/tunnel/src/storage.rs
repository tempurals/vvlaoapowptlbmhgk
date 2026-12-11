use std::path::{Path, PathBuf};

use opencode_local::paths::Paths;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::Error;

#[derive(Clone)]
pub struct Identity {
    pub id: String,
    pub hostname: String,
    pub token: String,
    pub private_key: String,
    pub certificate: String,
    pub chain: String,
    /// The API's RFC 3339 expiry; the disk field remains `certificateExpiry`.
    pub certificate_expiry: String,
}

impl Identity {
    pub fn expiry_ms(&self) -> Result<i64, Error> {
        opencode_util::time::parse_rfc3339(&self.certificate_expiry)
            .ok_or_else(|| Error::Invalid("Invalid tunnel certificate expiry".into()))
    }
}

#[derive(Clone)]
pub struct Pending {
    pub id: String,
    pub hostname: String,
    pub token: String,
    pub private_key: String,
    pub csr: String,
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    id: String,
    hostname: String,
    #[serde(rename = "certificateExpiry")]
    certificate_expiry: String,
}

#[derive(Serialize, Deserialize)]
struct PendingMetadata {
    id: String,
    hostname: String,
    csr: String,
}

/// Always the default profile shared with the OpenTunnel SDK and CLI.
#[derive(Clone)]
pub struct Storage {
    root: PathBuf,
}

impl Storage {
    pub fn from_paths(paths: &Paths) -> Self {
        let data = std::env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .unwrap_or_else(|| paths.home.join(".local").join("share"));
        Self::new(data.join("opentunnel").join("default"))
    }

    pub fn new(default_profile_directory: PathBuf) -> Self {
        Self { root: default_profile_directory }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub async fn load(&self) -> Result<Option<Identity>, Error> {
        self.check_directory().await?;
        let Some(metadata) = read_optional(&self.root.join("tunnel.json")).await? else { return Ok(None) };
        if metadata.is_empty() {
            return Ok(None);
        }
        let metadata: Metadata = serde_json::from_str(&metadata)?;
        crate::protocol::validate_hostname(&metadata.hostname)?;
        let identity = Identity {
            id: metadata.id,
            hostname: metadata.hostname,
            token: self.required("token", false).await?.trim().to_owned(),
            private_key: self.required("private-key.pem", false).await?,
            certificate: self.required("certificate.pem", false).await?,
            chain: self.required("chain.pem", true).await?,
            certificate_expiry: metadata.certificate_expiry,
        };
        identity.expiry_ms()?;
        if identity.token.is_empty() {
            return Err(Error::Invalid("Empty tunnel token".into()));
        }
        Ok(Some(identity))
    }

    pub async fn load_pending(&self) -> Result<Option<Pending>, Error> {
        self.check_directory().await?;
        let Some(metadata) = read_optional(&self.root.join("pending.json")).await? else { return Ok(None) };
        if metadata.is_empty() {
            return Ok(None);
        }
        let metadata: PendingMetadata = serde_json::from_str(&metadata)?;
        crate::protocol::validate_hostname(&metadata.hostname)?;
        Ok(Some(Pending {
            id: metadata.id,
            hostname: metadata.hostname,
            token: self.required("token", false).await?.trim().to_owned(),
            private_key: self.required("private-key.pem", false).await?,
            csr: metadata.csr,
        }))
    }

    pub async fn save_pending(&self, pending: &Pending) -> Result<(), Error> {
        crate::protocol::validate_hostname(&pending.hostname)?;
        self.directory().await?;
        self.write("token", &format!("{}\n", pending.token)).await?;
        self.write("private-key.pem", &pending.private_key).await?;
        self.write(
            "pending.json",
            &serde_json::to_string_pretty(&PendingMetadata {
                id: pending.id.clone(),
                hostname: pending.hostname.clone(),
                csr: pending.csr.clone(),
            })?,
        )
        .await
    }

    pub async fn save(&self, identity: &Identity) -> Result<(), Error> {
        crate::protocol::validate_hostname(&identity.hostname)?;
        identity.expiry_ms()?;
        self.directory().await?;
        self.write("token", &format!("{}\n", identity.token)).await?;
        self.write("private-key.pem", &identity.private_key).await?;
        self.write("certificate.pem", &identity.certificate).await?;
        self.write("chain.pem", &identity.chain).await?;
        // Publish metadata last, so readers cannot see a newly completed identity before its files exist.
        self.write(
            "tunnel.json",
            &serde_json::to_string_pretty(&Metadata {
                id: identity.id.clone(),
                hostname: identity.hostname.clone(),
                certificate_expiry: iso_expiry(identity.expiry_ms()?),
            })?,
        )
        .await?;
        match tokio::fs::remove_file(self.root.join("pending.json")).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    async fn required(&self, name: &str, empty: bool) -> Result<String, Error> {
        match read_optional(&self.root.join(name)).await? {
            Some(value) if empty || !value.trim().is_empty() => Ok(value),
            _ => Err(Error::Invalid("Incomplete tunnel identity for default".into())),
        }
    }

    async fn directory(&self) -> Result<(), Error> {
        self.check_directory().await?;
        let mut builder = tokio::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        builder.mode(0o700);
        builder.create(&self.root).await?;
        self.check_directory().await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&self.root, std::fs::Permissions::from_mode(0o700)).await?;
        }
        Ok(())
    }

    async fn check_directory(&self) -> Result<(), Error> {
        match tokio::fs::symlink_metadata(&self.root).await {
            Ok(metadata) if !metadata.file_type().is_dir() => {
                Err(Error::Invalid("Tunnel profile must be a directory, not a symlink or special file".into()))
            }
            Ok(_) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    async fn write(&self, name: &str, text: &str) -> Result<(), Error> {
        let temp = self.root.join(format!(".{name}.{}.tmp", opencode_local::id::v4()));
        let mut options = tokio::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        options.mode(0o600);
        let result = async {
            let mut file = options.open(&temp).await?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(std::fs::Permissions::from_mode(0o600)).await?;
            }
            file.write_all(text.as_bytes()).await?;
            file.sync_all().await?;
            drop(file);
            tokio::fs::rename(&temp, self.root.join(name)).await
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(temp).await;
        }
        result.map_err(Error::from)
    }
}

async fn read_optional(path: &Path) -> Result<Option<String>, Error> {
    let metadata = match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !metadata.file_type().is_file() {
        return Err(Error::Invalid(
            "Tunnel identity files must be regular files, not symlinks or special files".into(),
        ));
    }
    const LIMIT: u64 = 2 * 1024 * 1024;
    if metadata.len() > LIMIT {
        return Err(Error::Invalid("Tunnel identity file exceeds 2 MiB".into()));
    }
    let mut file = tokio::fs::File::open(path).await?.take(LIMIT + 1);
    let mut value = String::new();
    file.read_to_string(&mut value).await?;
    if value.len() as u64 > LIMIT {
        return Err(Error::Invalid("Tunnel identity file exceeds 2 MiB".into()));
    }
    Ok(Some(value))
}

fn iso_expiry(ms: i64) -> String {
    let date = opencode_util::time::Date::from_days(ms.div_euclid(86_400_000));
    let time = ms.rem_euclid(86_400_000);
    format!("{date}T{:02}:{:02}:{:02}.{:03}Z", time / 3_600_000, time / 60_000 % 60, time / 1000 % 60, time % 1000)
}
