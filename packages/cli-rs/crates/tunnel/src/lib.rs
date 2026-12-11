//! OpenTunnel 0.6.1's API, storage and WebSocket protocol, without a JavaScript host.

mod api;
mod bridge;
mod certificate;
mod protocol;
mod proxy;
mod storage;

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use opencode_local::paths::Paths;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use url::Url;

pub use api::Api;
pub use proxy::ProxyConfig;
pub use storage::{Identity, Pending, Storage};

/// Never derive Debug on identities, proxy settings, or URL state: each contains private data.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Fatal(String),
    #[error("Bridge attach failed: {0}")]
    Attach(String),
    #[error("Tunnel API HTTP {status}: {tag}: {message}")]
    Api { status: u16, tag: String, message: String },
    #[error("Tunnel API transport failed")]
    Transport,
    #[error("Tunnel operation timed out")]
    Timeout,
    #[error("Tunnel operation cancelled")]
    Cancelled,
    #[error("Tunnel storage: {0}")]
    Storage(#[from] std::io::Error),
    #[error("Invalid tunnel metadata: {0}")]
    Json(#[from] serde_json::Error),
}

impl Error {
    pub fn fatal(&self) -> bool {
        matches!(self, Self::Fatal(_) | Self::Attach(_))
    }
}

#[derive(Clone)]
pub struct Options {
    pub api: Url,
    pub storage: Storage,
    pub proxy: ProxyConfig,
}

impl Options {
    pub fn from_env(paths: &Paths) -> Result<Self, Error> {
        Ok(Self {
            api: opencode_api::js::parse_url("https://opentunnel.xyz")
                .map_err(|_| Error::Invalid("Invalid tunnel API URL".into()))?,
            storage: Storage::from_paths(paths),
            proxy: ProxyConfig::from_env(),
        })
    }

    pub fn client(&self) -> Result<Api, Error> {
        Api::new(self.api.clone(), self.storage.clone(), self.proxy.clone())
    }
}

/// The hostname becomes available only when a complete identity has been committed.
pub async fn hostname(storage: &Storage, route: &str) -> Result<Option<String>, Error> {
    protocol::validate_route(route)?;
    Ok(storage
        .load()
        .await?
        .map(|identity| if route == "@" { identity.hostname } else { format!("{route}.{}", identity.hostname) }))
}

/// Provision before changing service configuration, leaving pending issuance resumable on cancellation.
pub async fn ensure(options: &Options) -> Result<String, Error> {
    let api = options.client()?;
    let provision = async {
        if api.storage().load_pending().await?.is_some() || api.storage().load().await?.is_none() {
            eprintln!("Setting up remote access; this can take a minute...");
        }
        api.ensure().await
    };
    match tokio::time::timeout(Duration::from_secs(300), provision).await {
        Ok(Err(Error::Timeout)) | Err(_) => {
            Err(Error::Invalid("Timed out creating the remote access tunnel; run the command again to resume".into()))
        }
        Ok(result) => result.map(|identity| identity.hostname),
    }
}

pub type UrlState = Arc<RwLock<Option<String>>>;

#[derive(Clone)]
pub(crate) struct Cancel(watch::Sender<bool>);

impl Cancel {
    pub(crate) fn new() -> Self {
        Self(watch::channel(false).0)
    }

    pub(crate) fn cancel(&self) {
        self.0.send_replace(true);
    }

    pub(crate) async fn cancelled(&self) {
        let mut receiver = self.0.subscribe();
        loop {
            if *receiver.borrow_and_update() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Own this alongside the listener, and close it before completing server shutdown.
pub struct Tunnel {
    cancel: Cancel,
    task: Option<JoinHandle<()>>,
}

impl Tunnel {
    pub fn start(options: Options, route: String, target: String, urls: UrlState) -> Result<Self, Error> {
        protocol::validate_route(&route)?;
        let target = protocol::Target::parse(&target)?;
        let routes = BTreeMap::from([(route, target)]);
        let api = options.client()?;
        let cancel = Cancel::new();
        let stopped = cancel.clone();
        let task = tokio::spawn(async move {
            // This task owns URL publication even if issuance/attachment never completes.
            let mut delay = 1;
            loop {
                let identity = tokio::select! {
                    biased;
                    () = stopped.cancelled() => break,
                    result = api.ensure() => result,
                };
                let result = match identity {
                    Ok(identity) => bridge::run(&api, identity, &routes, &urls, &stopped).await,
                    Err(error) => Err(error),
                };
                *urls.write().unwrap_or_else(|poison| poison.into_inner()) = None;
                match result {
                    Ok(()) | Err(Error::Cancelled) => break,
                    Err(error) if error.fatal() => {
                        eprintln!(
                            "remote access tunnel stopped; run `opencode service set remote true` to retry: {error}"
                        );
                        break;
                    }
                    Err(error) => eprintln!("remote access tunnel unavailable; retrying: {error}"),
                }
                tokio::select! {
                    () = stopped.cancelled() => break,
                    () = tokio::time::sleep(Duration::from_secs(delay)) => {}
                }
                delay = (delay * 2).min(30);
            }
            *urls.write().unwrap_or_else(|poison| poison.into_inner()) = None;
        });
        Ok(Self { cancel, task: Some(task) })
    }

    pub async fn close(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[cfg(test)]
mod tests;
