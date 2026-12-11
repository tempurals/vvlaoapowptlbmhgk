//! Sessions and their transcripts in SQLite.
//!
//! One `sessions` row and one `messages` row per record, the transcript ordered by `rowid`. A mutation rewrites the
//! one row it touches instead of the whole document, which is what the JSON store could not do: appending a message
//! there cost a rewrite of every message in the session.
//!
//! Every query runs on the blocking pool. The connection is shared behind a mutex and opened with WAL, so a reader
//! never waits for a writer and a crashed process leaves a recoverable database.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::message::{Message, Part, ToolPart};
use crate::session::Session;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    updated REAL NOT NULL,
    data TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    id TEXT NOT NULL,
    created REAL NOT NULL,
    data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_by_session ON messages (session_id, seq);
CREATE UNIQUE INDEX IF NOT EXISTS messages_by_id ON messages (session_id, id);
CREATE TABLE IF NOT EXISTS snapshots (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    step INTEGER NOT NULL,
    created REAL NOT NULL,
    data TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS snapshots_by_step ON snapshots (session_id, message_id, step);
CREATE INDEX IF NOT EXISTS snapshots_by_session ON snapshots (session_id, seq);
";

fn other(error: rusqlite::Error) -> std::io::Error {
    std::io::Error::other(error.to_string())
}

pub struct Store {
    db: Arc<Mutex<Connection>>,
    path: PathBuf,
}

impl Store {
    /// Opens (or creates) the database at `path`, applies the schema, and imports a neighbouring JSON store once.
    pub fn open(path: impl Into<PathBuf>) -> std::io::Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let connection = Connection::open(&path).map_err(other)?;
        connection.pragma_update(None, "journal_mode", "WAL").map_err(other)?;
        connection.pragma_update(None, "synchronous", "NORMAL").map_err(other)?;
        connection.busy_timeout(std::time::Duration::from_secs(5)).map_err(other)?;
        connection.execute_batch(SCHEMA).map_err(other)?;

        let store = Self { db: Arc::new(Mutex::new(connection)), path };
        store.import_legacy();
        Ok(store)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Runs `query` with the connection on the blocking pool.
    async fn query<T, F>(&self, query: F) -> std::io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let held = db.lock().unwrap_or_else(|poison| poison.into_inner());
            query(&held).map_err(|error| std::io::Error::other(error.to_string()))
        })
        .await
        .map_err(|error| std::io::Error::other(error.to_string()))?
    }

    /// Captures the transcript as it stands at one step boundary of an assistant message.
    ///
    /// The whole transcript is copied, not referenced, so a snapshot still loads after later messages are edited or
    /// removed. Re-capturing the same `(message, step)` replaces the earlier snapshot.
    pub async fn snapshot(
        &self,
        session: &str,
        message: &str,
        step: i64,
        messages: Vec<Value>,
    ) -> std::io::Result<Value> {
        let id = crate::session::id("snp");
        let created = crate::session::now();
        let key = session.to_string();
        let message = message.to_string();
        let document = serde_json::json!({
            "id": id,
            "sessionID": key,
            "messageID": message,
            "step": step,
            "created": created,
            "count": messages.len(),
            "messages": messages,
        });
        let text = document.to_string();
        self.query(move |db| {
            db.execute(
                "INSERT INTO snapshots (id, session_id, message_id, step, created, data)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(session_id, message_id, step)
                 DO UPDATE SET id = excluded.id, created = excluded.created, data = excluded.data",
                params![id, key, message, step, created, text],
            )?;
            Ok(())
        })
        .await?;
        Ok(document)
    }

    /// The snapshots of a session, oldest first, without the transcript copies.
    pub async fn snapshots(&self, session: &str) -> Vec<Value> {
        let key = session.to_string();
        self.query(move |db| {
            let mut statement = db.prepare("SELECT data FROM snapshots WHERE session_id = ?1 ORDER BY seq")?;
            let rows = statement.query_map(params![key], |row| row.get::<_, String>(0))?;
            Ok(rows
                .flatten()
                .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
                .map(|mut value| {
                    if let Some(object) = value.as_object_mut() {
                        object.remove("messages");
                    }
                    value
                })
                .collect())
        })
        .await
        .unwrap_or_default()
    }

    /// One snapshot, transcript included.
    pub async fn snapshot_get(&self, session: &str, id: &str) -> Option<Value> {
        let key = session.to_string();
        let id = id.to_string();
        self.query(move |db| {
            let text: Option<String> = db
                .query_row("SELECT data FROM snapshots WHERE session_id = ?1 AND id = ?2", params![key, id], |row| {
                    row.get(0)
                })
                .optional()?;
            Ok(text.and_then(|text| serde_json::from_str::<Value>(&text).ok()))
        })
        .await
        .ok()
        .flatten()
    }

    /// Replaces the session transcript with the one in a snapshot.
    pub async fn snapshot_restore(&self, session: &str, id: &str) -> std::io::Result<Option<Value>> {
        let Some(document) = self.snapshot_get(session, id).await else { return Ok(None) };
        let messages: Vec<Value> = document["messages"].as_array().cloned().unwrap_or_default();
        let key = session.to_string();
        self.query(move |db| {
            db.execute("DELETE FROM messages WHERE session_id = ?1", params![key])?;
            for message in &messages {
                let id = message["id"].as_str().unwrap_or_default();
                let created = message["time"]["created"].as_f64().unwrap_or_else(crate::session::now);
                db.execute(
                    "INSERT INTO messages (session_id, id, created, data) VALUES (?1, ?2, ?3, ?4)",
                    params![key, id, created, message.to_string()],
                )?;
            }
            Ok(())
        })
        .await?;
        Ok(Some(document))
    }

    /// Newest first, archived included: the client filters them.
    pub async fn list(&self) -> Vec<Value> {
        self.query(|db| {
            let mut statement = db.prepare("SELECT data FROM sessions ORDER BY updated DESC")?;
            let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
            Ok(rows.flatten().filter_map(|text| serde_json::from_str::<Value>(&text).ok()).collect())
        })
        .await
        .unwrap_or_default()
    }

    pub async fn get(&self, id: &str) -> Option<Value> {
        let id = id.to_string();
        self.query(move |db| {
            let text: Option<String> =
                db.query_row("SELECT data FROM sessions WHERE id = ?1", params![id], |row| row.get(0)).optional()?;
            Ok(text.and_then(|text| serde_json::from_str::<Value>(&text).ok()))
        })
        .await
        .ok()
        .flatten()
    }

    pub async fn create(&self, session: Session) -> std::io::Result<Value> {
        let value = session.to_value();
        let text = value.to_string();
        let updated = session.updated;
        let id = session.id.clone();
        self.query(move |db| {
            db.execute("INSERT INTO sessions (id, updated, data) VALUES (?1, ?2, ?3)", params![id, updated, text])?;
            Ok(())
        })
        .await?;
        Ok(value)
    }

    /// Applies `edit` to one session in place; `None` when no session has that id.
    pub async fn update(
        &self,
        id: &str,
        edit: impl FnOnce(&mut Session) + Send + 'static,
    ) -> std::io::Result<Option<Value>> {
        let id = id.to_string();
        self.query(move |db| {
            let text: Option<String> =
                db.query_row("SELECT data FROM sessions WHERE id = ?1", params![id], |row| row.get(0)).optional()?;
            let Some(text) = text else { return Ok(None) };
            let Some(mut session) = serde_json::from_str::<Value>(&text).ok().as_ref().and_then(Session::from_value)
            else {
                return Ok(None);
            };
            edit(&mut session);
            session.updated = crate::session::now();
            let value = session.to_value();
            db.execute(
                "UPDATE sessions SET updated = ?1, data = ?2 WHERE id = ?3",
                params![session.updated, value.to_string(), id],
            )?;
            Ok(Some(value))
        })
        .await
    }

    pub async fn delete(&self, id: &str) -> std::io::Result<bool> {
        let key = id.to_string();
        self.query(move |db| {
            db.execute("DELETE FROM messages WHERE session_id = ?1", params![key])?;
            let removed = db.execute("DELETE FROM sessions WHERE id = ?1", params![key])?;
            Ok(removed > 0)
        })
        .await
    }

    /// Inserts a transcript row exactly as imported, replacing one with the same id.
    pub async fn append_raw(&self, session: &str, id: &str, data: &Value) -> std::io::Result<()> {
        let key = session.to_string();
        let id = id.to_string();
        let created = data["time"]["created"].as_f64().unwrap_or_else(crate::session::now);
        let text = data.to_string();
        self.query(move |db| {
            db.execute(
                "INSERT OR REPLACE INTO messages (session_id, id, created, data) VALUES (?1, ?2, ?3, ?4)",
                params![key, id, created, text],
            )?;
            Ok(())
        })
        .await
    }

    /// Oldest first, as a transcript reads.
    pub async fn messages(&self, session: &str) -> Vec<Value> {
        let key = session.to_string();
        self.query(move |db| {
            let mut statement = db.prepare("SELECT data FROM messages WHERE session_id = ?1 ORDER BY seq")?;
            let rows = statement.query_map(params![key], |row| row.get::<_, String>(0))?;
            Ok(rows.flatten().filter_map(|text| serde_json::from_str::<Value>(&text).ok()).collect())
        })
        .await
        .unwrap_or_default()
    }

    /// One page of a transcript, keyset-paged by row sequence.
    ///
    /// `order` defaults to `desc`, as the client's head read sends; `cursor` is `<direction>:<seq>`, opaque to the
    /// client and produced here. The page carries one row more than asked for, which is how `next` knows whether
    /// another page exists without a second query.
    pub async fn message_page(
        &self,
        session: &str,
        limit: Option<i64>,
        order: Option<&str>,
        cursor: Option<&str>,
        kind: Option<&str>,
    ) -> (Vec<Value>, Option<String>) {
        let limit = limit.unwrap_or(50).clamp(1, 500);
        let requested = order.unwrap_or("desc").to_string();
        let (direction, boundary) = match cursor.and_then(|cursor| cursor.split_once(':')) {
            Some((direction, seq)) => (direction.to_string(), seq.parse::<i64>().ok()),
            None => ("next".to_string(), None),
        };
        let descending = if direction == "previous" { requested == "asc" } else { requested != "asc" };

        let key = session.to_string();
        let kind = kind.map(str::to_string);
        let page = self
            .query(move |db| {
                let mut sql = String::from("SELECT seq, data FROM messages WHERE session_id = ?1");
                let mut values: Vec<Box<dyn rusqlite::ToSql>> = vec![Box::new(key.clone())];
                if let Some(boundary) = boundary {
                    sql.push_str(if descending { " AND seq < ?" } else { " AND seq > ?" });
                    values.push(Box::new(boundary));
                }
                if let Some(kind) = &kind {
                    sql.push_str(" AND json_extract(data, '$.type') = ?");
                    values.push(Box::new(kind.clone()));
                }
                sql.push_str(if descending { " ORDER BY seq DESC" } else { " ORDER BY seq ASC" });
                sql.push_str(&format!(" LIMIT {}", limit + 1));

                let params: Vec<&dyn rusqlite::ToSql> = values.iter().map(|value| value.as_ref()).collect();
                let mut statement = db.prepare(&sql)?;
                let rows = statement
                    .query_map(params.as_slice(), |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))?;
                let mut collected: Vec<(i64, String)> = rows.flatten().collect();
                let more = collected.len() as i64 > limit;
                collected.truncate(limit as usize);

                let mut next = more.then(|| {
                    let seq = collected.last().map(|(seq, _)| *seq).unwrap_or_default();
                    format!("{direction}:{seq}")
                });
                let mut items: Vec<Value> =
                    collected.into_iter().filter_map(|(_, text)| serde_json::from_str(&text).ok()).collect();
                if direction == "previous" {
                    items.reverse();
                    next = next.filter(|_| false);
                }
                Ok((items, next))
            })
            .await;
        page.unwrap_or_default()
    }

    /// The transcript in provider form, for building the next request.
    pub async fn conversation(&self, session: &str) -> Vec<(String, String)> {
        self.messages(session)
            .await
            .iter()
            .filter_map(Message::from_value)
            .filter(|message| matches!(message.role(), "user" | "assistant"))
            .map(|message| (message.role().to_string(), message.text()))
            .collect()
    }

    pub async fn append(&self, session: &str, message: Message) -> std::io::Result<()> {
        let key = session.to_string();
        let id = message.id().to_string();
        let created = crate::session::now();
        let text = message.to_value().to_string();
        self.query(move |db| {
            db.execute(
                "INSERT INTO messages (session_id, id, created, data) VALUES (?1, ?2, ?3, ?4)",
                params![key, id, created, text],
            )?;
            Ok(())
        })
        .await
    }

    /// One stored message, in the wire shape.
    pub async fn message_value(&self, session: &str, id: &str) -> Option<Value> {
        let key = session.to_string();
        let message = id.to_string();
        self.query(move |db| {
            let text: Option<String> = db
                .query_row(
                    "SELECT data FROM messages WHERE session_id = ?1 AND id = ?2",
                    params![key, message],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(text.and_then(|text| serde_json::from_str::<Value>(&text).ok()))
        })
        .await
        .ok()
        .flatten()
    }

    /// Loads one message, applies `edit`, and writes the row back.
    async fn mutate<F>(&self, session: &str, id: &str, edit: F) -> std::io::Result<Option<Value>>
    where
        F: FnOnce(&mut Message) + Send + 'static,
    {
        let key = session.to_string();
        let message = id.to_string();
        self.query(move |db| {
            let text: Option<String> = db
                .query_row(
                    "SELECT data FROM messages WHERE session_id = ?1 AND id = ?2",
                    params![key, message],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(text) = text else { return Ok(None) };
            let Some(mut stored) = serde_json::from_str::<Value>(&text).ok().as_ref().and_then(Message::from_value)
            else {
                return Ok(None);
            };
            edit(&mut stored);
            let value = stored.to_value();
            db.execute(
                "UPDATE messages SET data = ?1 WHERE session_id = ?2 AND id = ?3",
                params![value.to_string(), key, message],
            )?;
            Ok(Some(value))
        })
        .await
    }

    /// Replaces the assistant's text with everything streamed so far.
    pub async fn set_text(&self, session: &str, message: &str, text: &str) {
        let text = text.to_string();
        let _ = self
            .mutate(session, message, move |stored| {
                let Some(parts) = stored.parts_mut() else { return };
                match parts.iter_mut().find(|part| matches!(part, Part::Text(_))) {
                    Some(Part::Text(body)) => *body = text,
                    _ => parts.insert(0, Part::Text(text)),
                }
            })
            .await;
    }

    /// Adds a tool part to an assistant message.
    pub async fn push_tool(&self, session: &str, message: &str, tool: ToolPart) -> std::io::Result<()> {
        self.mutate(session, message, move |stored| {
            if let Some(parts) = stored.parts_mut() {
                parts.push(Part::Tool(tool));
            }
        })
        .await
        .map(|_| ())
    }

    /// Settles a tool part with its output or error.
    pub async fn finish_tool(&self, session: &str, message: &str, tool: &str, result: Result<String, String>) {
        let tool = tool.to_string();
        let _ = self
            .mutate(session, message, move |stored| {
                let Some(parts) = stored.parts_mut() else { return };
                if let Some(Part::Tool(part)) =
                    parts.iter_mut().find(|part| matches!(part, Part::Tool(part) if part.id == tool))
                {
                    match result {
                        Ok(output) => part.output = Some(output),
                        Err(error) => part.error = Some(error),
                    }
                    part.completed = Some(crate::session::now());
                }
            })
            .await;
    }

    /// Finishes a stored shell row: status, exit code, output, and when it completed.
    pub async fn finish_shell(&self, session: &str, id: &str, info: Value, output: Value) {
        let _ = self
            .mutate(session, id, move |stored| {
                let Message::Shell { completed, status, exit, output: held, .. } = stored else { return };
                *status = info["status"].as_str().unwrap_or("exited").to_string();
                *exit = info["exit"].as_f64();
                *completed = info["time"]["completed"].as_f64();
                *held = Some(output);
            })
            .await;
    }

    /// Finishes a stored compaction row with its summary, or its failure.
    pub async fn finish_compaction(&self, session: &str, id: &str, summary: &str, error: Option<&str>) {
        let summary = summary.to_string();
        let error = error.map(str::to_string);
        let _ = self
            .mutate(session, id, move |stored| {
                let Message::Compaction { completed, status, summary: held, error: held_error, .. } = stored else {
                    return;
                };
                *status = if error.is_some() { "failed".to_string() } else { "completed".to_string() };
                *completed = Some(crate::session::now());
                *held = summary;
                *held_error = error;
            })
            .await;
    }

    /// Marks the assistant message finished.
    pub async fn complete(
        &self,
        session: &str,
        message: &str,
        input: i64,
        output: i64,
    ) -> std::io::Result<Option<Value>> {
        self.mutate(session, message, move |stored| {
            if let Message::Assistant { completed, usage, .. } = stored {
                *completed = Some(crate::session::now());
                *usage = Some((input, output));
            }
        })
        .await
    }

    /// Imports `<dir>/sessions.json` and `<dir>/messages.json` when the database is empty, then renames them so a
    /// second open does not read them again.
    fn import_legacy(&self) {
        let Ok(db) = self.db.lock() else { return };
        let empty: bool = db
            .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get::<_, i64>(0))
            .map(|n| n == 0)
            .unwrap_or(false);
        if !empty {
            return;
        }
        let Some(directory) = self.path.parent() else { return };
        let sessions = directory.join("sessions.json");
        let messages = directory.join("messages.json");
        if let Ok(text) = std::fs::read_to_string(&sessions)
            && let Ok(values) = serde_json::from_str::<Vec<Value>>(&text)
        {
            for value in values.iter().filter_map(Session::from_value) {
                let json = value.to_value().to_string();
                let _ = db.execute(
                    "INSERT OR REPLACE INTO sessions (id, updated, data) VALUES (?1, ?2, ?3)",
                    params![value.id, value.updated, json],
                );
            }
            let _ = std::fs::rename(&sessions, directory.join("sessions.json.imported"));
        }
        if let Ok(text) = std::fs::read_to_string(&messages)
            && let Ok(values) = serde_json::from_str::<std::collections::HashMap<String, Vec<Value>>>(&text)
        {
            for (session, items) in values {
                for item in items {
                    let _ = db.execute(
                        "INSERT OR IGNORE INTO messages (session_id, id, created, data) VALUES (?1, ?2, ?3, ?4)",
                        params![
                            session,
                            item["id"].as_str().unwrap_or_default(),
                            item["time"]["created"].as_f64().unwrap_or_default(),
                            item.to_string()
                        ],
                    );
                }
            }
            let _ = std::fs::rename(&messages, directory.join("messages.json.imported"));
        }
    }
    /// Copies a session and its transcript (`session.fork`). `before` keeps only the messages older than it, which
    /// is how a branch starts from an earlier point.
    pub async fn fork(&self, session: &str, before: Option<&str>) -> std::io::Result<Option<Value>> {
        let source = session.to_string();
        let boundary = before.map(str::to_string);
        self.query(move |db| {
            let text: Option<String> = db
                .query_row("SELECT data FROM sessions WHERE id = ?1", params![source], |row| row.get(0))
                .optional()?;
            let Some(text) = text else { return Ok(None) };
            let Some(original) = serde_json::from_str::<Value>(&text).ok().as_ref().and_then(Session::from_value)
            else {
                return Ok(None);
            };
            let boundary_doc = match &boundary {
                Some(before) => serde_json::json!({ "type": "before", "messageID": before }),
                None => {
                    let last_id: Option<String> = db
                        .query_row(
                            "SELECT id FROM messages WHERE session_id = ?1 ORDER BY seq DESC LIMIT 1",
                            params![source],
                            |row| row.get(0),
                        )
                        .optional()?;
                    serde_json::json!({
                        "type": "through",
                        "messageID": last_id.unwrap_or_else(|| crate::session::id("msg")),
                    })
                }
            };
            let created = crate::session::now();
            let fork = Session {
                id: crate::session::id("ses"),
                parent_id: None,
                title: original.title.clone().map(|title| format!("{title} (fork)")),
                created,
                updated: created,
                busy: None,
                idle: None,
                outcome: None,
                archived: None,
                revert: None,
                fork: Some(serde_json::json!({
                    "sessionID": original.id,
                    "boundary": boundary_doc,
                })),
                ..original
            };
            let value = fork.to_value();
            db.execute(
                "INSERT INTO sessions (id, updated, data) VALUES (?1, ?2, ?3)",
                params![fork.id, fork.updated, value.to_string()],
            )?;
            match boundary {
                Some(before) => {
                    db.execute(
                        "INSERT INTO messages (session_id, id, created, data)
                         SELECT ?1, id, created, data FROM messages
                         WHERE session_id = ?2 AND seq < (SELECT seq FROM messages WHERE session_id = ?2 AND id = ?3)
                         ORDER BY seq",
                        params![fork.id, source, before],
                    )?;
                }
                None => {
                    db.execute(
                        "INSERT INTO messages (session_id, id, created, data)
                         SELECT ?1, id, created, data FROM messages WHERE session_id = ?2 ORDER BY seq",
                        params![fork.id, source],
                    )?;
                }
            }
            Ok(Some(value))
        })
        .await
    }

    /// Stages a revert to `message` (or clears it with `None`).
    pub async fn stage_revert(&self, session: &str, message: Option<&str>) -> std::io::Result<Option<Value>> {
        let marker = message.map(|message| serde_json::json!({ "messageID": message }));
        self.update(session, move |session: &mut Session| session.revert = marker).await
    }

    /// Commits a staged revert: the messages from the marker onward are removed and the marker clears.
    pub async fn commit_revert(&self, session: &str) -> std::io::Result<Option<Value>> {
        let marker = self
            .get(session)
            .await
            .and_then(|value| value.get("revert").and_then(|revert| revert["messageID"].as_str()).map(str::to_string));
        let Some(message) = marker else { return Ok(None) };
        let key = session.to_string();
        self.query(move |db| {
            let seq: Option<i64> = db
                .query_row("SELECT seq FROM messages WHERE session_id = ?1 AND id = ?2", params![key, message], |row| {
                    row.get(0)
                })
                .optional()?;
            let Some(seq) = seq else { return Ok(()) };
            db.execute("DELETE FROM messages WHERE session_id = ?1 AND seq >= ?2", params![key, seq])?;
            Ok(())
        })
        .await?;
        self.update(session, |session: &mut Session| session.revert = None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::Message;

    fn store() -> (Store, PathBuf) {
        let path = std::env::temp_dir().join(format!(
            "oc-store-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        (Store::open(path.join("db.sqlite")).unwrap(), path)
    }

    #[tokio::test]
    async fn keeps_sessions_and_transcripts() {
        let (store, _dir) = store();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        store.create(session).await.unwrap();
        assert_eq!(store.list().await.len(), 1);

        let user = Message::user("hello");
        let user_id = user.id().to_string();
        store.append(&id, user).await.unwrap();
        let assistant = Message::assistant(serde_json::json!({"id": "m", "providerID": "p"}));
        let assistant_id = assistant.id().to_string();
        store.append(&id, assistant).await.unwrap();
        store.set_text(&id, &assistant_id, "hi there").await;
        store.complete(&id, &assistant_id, 0, 0).await.unwrap();

        let transcript = store.messages(&id).await;
        assert_eq!(transcript.len(), 2);
        assert_eq!(transcript[0]["text"], "hello");
        assert_eq!(transcript[1]["content"][0]["text"], "hi there");
        assert!(transcript[1]["time"]["completed"].is_number());

        let conversation = store.conversation(&id).await;
        assert_eq!(
            conversation,
            vec![("user".to_string(), "hello".to_string()), ("assistant".to_string(), "hi there".to_string())]
        );
        assert!(store.get(&user_id).await.is_none(), "only sessions are addressable as sessions");
    }

    #[tokio::test]
    async fn a_shell_row_replays_with_its_output() {
        let (store, _dir) = store();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        store.create(session).await.unwrap();

        let started = serde_json::json!({
            "id": "sh_1", "command": "echo hi", "status": "running", "time": { "started": 1.0 }
        });
        store.append(&id, Message::shell("msg_shell".to_string(), &started)).await.unwrap();
        let finished = serde_json::json!({
            "id": "sh_1", "command": "echo hi", "status": "exited", "exit": 0.0,
            "time": { "started": 1.0, "completed": 2.0 }
        });
        let output = serde_json::json!({ "output": "hi\n", "cursor": 3, "size": 3, "truncated": false });
        store.finish_shell(&id, "msg_shell", finished, output).await;

        let rows = store.messages(&id).await;
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row["type"], "shell");
        assert_eq!(row["shellID"], "sh_1");
        assert_eq!(row["status"], "exited");
        assert_eq!(row["output"]["output"], "hi\n");
        assert!(row["time"]["completed"].is_number());

        // The row is not a provider message.
        assert!(store.conversation(&id).await.is_empty());
    }

    #[tokio::test]
    async fn mutates_one_message_without_rewriting_the_rest() {
        let (store, _dir) = store();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        store.create(session).await.unwrap();
        let assistant = Message::assistant(serde_json::json!({}));
        let message_id = assistant.id().to_string();
        store.append(&id, assistant).await.unwrap();

        let tool = ToolPart::running("call_1".into(), "read".into(), serde_json::json!({"path": "a.rs"}));
        store.push_tool(&id, &message_id, tool).await.unwrap();
        store.finish_tool(&id, &message_id, "call_1", Ok("contents".into())).await;

        let value = store.message_value(&id, &message_id).await.unwrap();
        let tools: Vec<&Value> =
            value["content"].as_array().unwrap().iter().filter(|part| part["type"] == "tool").collect();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["state"]["status"], "completed");
        assert_eq!(tools[0]["state"]["content"][0]["text"], "contents");
    }

    #[tokio::test]
    async fn forks_a_transcript_before_a_message() {
        let (store, _dir) = store();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        store.create(session).await.unwrap();
        for index in 0..3 {
            store.append(&id, Message::user(format!("m{index}"))).await.unwrap();
        }
        store
            .update(&id, |session| {
                session.parent_id = Some("ses_parent".into());
                session.idle = Some(20.0);
                session.outcome = Some("succeeded".into());
            })
            .await
            .unwrap()
            .expect("updated source");
        let second = store.messages(&id).await[1]["id"].as_str().unwrap().to_string();

        let fork = store.fork(&id, Some(&second)).await.unwrap().expect("fork");
        let fork_id = fork["id"].as_str().unwrap().to_string();
        assert_eq!(fork["fork"]["sessionID"].as_str(), Some(id.as_str()));
        assert_eq!(fork["fork"]["boundary"]["type"], serde_json::json!("before"));
        assert!(fork.get("parentID").is_none(), "forks are not children in the session tree");
        assert!(fork.get("outcome").is_none(), "fork has not executed a turn");
        assert!(fork["time"].get("idle").is_none(), "fork has no completed turn");
        assert_eq!(store.get(&id).await.unwrap()["outcome"], serde_json::json!("succeeded"));
        assert_eq!(store.get(&id).await.unwrap()["time"]["idle"], serde_json::json!(20.0));
        assert_eq!(store.messages(&fork_id).await.len(), 1, "only the messages older than the cut");
        assert_eq!(store.messages(&id).await.len(), 3, "the source is untouched");

        let whole = store.fork(&id, None).await.unwrap().expect("fork");
        assert_eq!(store.messages(whole["id"].as_str().unwrap()).await.len(), 3);
    }

    #[tokio::test]
    async fn commits_a_staged_revert() {
        let (store, _dir) = store();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        store.create(session).await.unwrap();
        for index in 0..3 {
            store.append(&id, Message::user(format!("m{index}"))).await.unwrap();
        }
        let cut = store.messages(&id).await[1]["id"].as_str().unwrap().to_string();

        let staged = store.stage_revert(&id, Some(&cut)).await.unwrap().expect("session");
        assert_eq!(staged["revert"]["messageID"].as_str(), Some(cut.as_str()));

        store.commit_revert(&id).await.unwrap().expect("committed");
        assert_eq!(store.messages(&id).await.len(), 1, "the marker and everything after it are gone");
        assert!(store.get(&id).await.unwrap().get("revert").is_none(), "the marker clears");

        assert!(store.commit_revert(&id).await.unwrap().is_none(), "nothing staged, nothing to commit");
    }

    /// Throughput of the two operations a turn depends on: appending a message, and reading a page of a long
    /// transcript. Run with `cargo test -p opencode-core --release -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "throughput measurement"]
    async fn pages_a_long_transcript() {
        let (store, _dir) = store();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        store.create(session).await.unwrap();

        let start = std::time::Instant::now();
        for index in 0..10_000 {
            store.append(&id, Message::user(format!("message {index}"))).await.unwrap();
        }
        let appended = start.elapsed();
        println!("10k appends: {appended:?} ({:.0}/s)", 10_000.0 / appended.as_secs_f64());

        let read = std::time::Instant::now();
        let (page, next) = store.message_page(&id, Some(500), None, None, None).await;
        println!("page of 500 from 10k: {:?} ({} rows, next={:?})", read.elapsed(), page.len(), next.is_some());
        assert_eq!(page.len(), 500);

        let walk = std::time::Instant::now();
        let mut cursor = next;
        let mut rows = page.len();
        while let Some(at) = cursor {
            let (page, next) = store.message_page(&id, Some(500), None, Some(&at), None).await;
            rows += page.len();
            cursor = next;
        }
        println!("walked {rows} rows in {:?}", walk.elapsed());
        assert_eq!(rows, 10_000);
    }

    #[tokio::test]
    async fn a_snapshot_restores_the_transcript_it_captured() {
        let dir = std::env::temp_dir().join(format!("oc-snapshot-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(dir.join("db.sqlite")).unwrap();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        store.create(session).await.unwrap();
        store.append(&id, Message::user("first")).await.unwrap();
        let assistant = Message::assistant(serde_json::json!({ "id": "m", "providerID": "p" }));
        let message = assistant.id().to_string();
        store.append(&id, assistant).await.unwrap();

        let snapshot = store.snapshot(&id, &message, 1, store.messages(&id).await).await.unwrap();
        let snapshot_id = snapshot["id"].as_str().unwrap().to_string();
        assert_eq!(snapshot["count"], serde_json::json!(2));

        store.append(&id, Message::user("later")).await.unwrap();
        assert_eq!(store.messages(&id).await.len(), 3);

        let listed = store.snapshots(&id).await;
        assert_eq!(listed.len(), 1);
        assert!(listed[0].get("messages").is_none(), "the list omits the transcript");
        assert_eq!(listed[0]["messageID"], serde_json::json!(message));

        let restored = store.snapshot_restore(&id, &snapshot_id).await.unwrap().expect("a snapshot");
        assert_eq!(restored["count"], serde_json::json!(2));
        let messages = store.messages(&id).await;
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0]["text"], serde_json::json!("first"));
        assert!(store.snapshot_restore(&id, "snp_missing").await.unwrap().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn imports_the_json_store_once() {
        let dir = std::env::temp_dir().join(format!("oc-import-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let session = Session::new("/tmp/project");
        let id = session.id.clone();
        std::fs::write(dir.join("sessions.json"), serde_json::json!([session.to_value()]).to_string()).unwrap();
        std::fs::write(
            dir.join("messages.json"),
            serde_json::json!({ id.clone(): [Message::user("migrated").to_value()] }).to_string(),
        )
        .unwrap();

        let store = Store::open(dir.join("db.sqlite")).unwrap();
        assert_eq!(store.list().await.len(), 1);
        assert_eq!(store.messages(&id).await.len(), 1);
        assert!(dir.join("sessions.json.imported").exists(), "the old file is set aside");
        drop(store);

        let reopened = Store::open(dir.join("db.sqlite")).unwrap();
        assert_eq!(reopened.messages(&id).await.len(), 1, "a second open does not import twice");
    }
}
