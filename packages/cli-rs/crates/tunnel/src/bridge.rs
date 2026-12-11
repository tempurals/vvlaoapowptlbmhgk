use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_tungstenite::tungstenite::Message;

use crate::api::now_ms;
use crate::certificate;
use crate::protocol::{self, ClientControl, ClientInfo, ServerControl, Target};
use crate::{Api, Cancel, Error, Identity, UrlState};

type Config = Arc<RwLock<Arc<rustls::ServerConfig>>>;

pub(crate) async fn run(
    api: &Api,
    identity: Identity,
    routes: &BTreeMap<String, Target>,
    urls: &UrlState,
    cancel: &Cancel,
) -> Result<(), Error> {
    let config = Arc::new(RwLock::new(certificate::config(&identity)?));
    let sessions = async {
        let mut attempt = 0_u32;
        loop {
            let outcome = session(api, &identity, routes, &config, urls, cancel).await;
            match outcome {
                Ok(attached) => {
                    if attached {
                        attempt = 0;
                    }
                }
                Err(error) if error.fatal() || matches!(error, Error::Cancelled) => return Err(error),
                Err(_) => {}
            }
            let base = (250_u64 * (1 << attempt.min(16))).min(30000);
            let delay = Duration::from_millis(rand::random_range(base / 2..=base));
            attempt = attempt.saturating_add(1);
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                () = tokio::time::sleep(delay) => {}
            }
        }
    };
    let renewal = async {
        let mut identity = identity.clone();
        loop {
            if let Ok(Some(renewed)) = api.renewed(&identity).await
                && let Ok(next) = certificate::config(&renewed)
            {
                *config.write().unwrap_or_else(|poison| poison.into_inner()) = next;
                identity = renewed;
            }
            let due = identity.expiry_ms().unwrap_or(0).saturating_sub(now_ms()) < 30 * 86_400_000;
            tokio::time::sleep(Duration::from_secs(if due { 60 } else { 12 * 60 * 60 })).await;
        }
    };
    tokio::select! {
        result = sessions => result,
        () = renewal => Ok(()),
    }
}

struct Outgoing {
    frame: Message,
    // Retained until the frame has actually flushed onto the socket.
    _budget: Option<OwnedSemaphorePermit>,
    active: Option<Arc<AtomicBool>>,
    flushed: Option<oneshot::Sender<()>>,
}

#[derive(Clone)]
struct Writer {
    queue: mpsc::Sender<Outgoing>,
    bytes: Arc<Semaphore>,
    active: Option<Arc<AtomicBool>>,
}

impl Writer {
    async fn control(&self, message: ClientControl) -> Result<(), Error> {
        let text = serde_json::to_string(&message)?;
        tokio::time::timeout(
            Duration::from_secs(1),
            self.queue.send(Outgoing {
                frame: Message::Text(text.into()),
                _budget: None,
                active: self.active.clone(),
                flushed: None,
            }),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Transport)
    }

    async fn reserve(&self, length: usize) -> io::Result<WritePermit> {
        if self.bytes.available_permits() < length + 4 {
            // Match the SDK's hysteresis: once full, wait until queued output falls below 256 KiB.
            while self.bytes.available_permits() < protocol::OUTGOING_BYTES - 256 * 1024 {
                if self.queue.is_closed() {
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "bridge closed"));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let budget = self
            .bytes
            .clone()
            .acquire_many_owned((length + 4) as u32)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "bridge closed"))?;
        let queue = self
            .queue
            .clone()
            .reserve_owned()
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "bridge closed"))?;
        Ok((queue, budget))
    }
}

struct Inbound {
    bytes: Bytes,
    _channel_budget: OwnedSemaphorePermit,
    _session_budget: OwnedSemaphorePermit,
}

struct Channel {
    // Dropping the sender delivers EOF after every queued byte, even when the queue is full.
    inbound: Option<mpsc::Sender<Inbound>>,
    bytes: Arc<Semaphore>,
    task: tokio::task::AbortHandle,
    serial: u64,
    active: Arc<AtomicBool>,
}

impl Channel {
    fn abort(self) {
        self.active.store(false, Ordering::Relaxed);
        self.task.abort();
    }
}

enum Done {
    Writer,
    Channel { conn: u32, serial: u64, code: Option<&'static str> },
}

async fn session(
    api: &Api,
    identity: &Identity,
    routes: &BTreeMap<String, Target>,
    config: &Config,
    urls: &UrlState,
    cancel: &Cancel,
) -> Result<bool, Error> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let url = api.bridge_url(&identity.id)?;
    let socket = tokio::select! {
        () = cancel.cancelled() => return Err(Error::Cancelled),
        socket = tokio::time::timeout_at(deadline, api.proxy().connect(&url)) => {
            match socket { Ok(Ok(socket)) => socket, Ok(Err(error)) => return Err(error), Err(_) => return Ok(false) }
        }
    };
    let (mut sink, mut stream) = socket.split();
    let (queue, mut outgoing) = mpsc::channel::<Outgoing>(256);
    let writer = Writer { queue, bytes: Arc::new(Semaphore::new(protocol::OUTGOING_BYTES)), active: None };
    let incoming_bytes = Arc::new(Semaphore::new(protocol::INCOMING_BYTES));
    // Dropping this set aborts every channel and socket writer, including when an outer ensure/retry is cancelled.
    let mut tasks = JoinSet::new();
    let writer_cancel = cancel.clone();
    tasks.spawn(async move {
        loop {
            let frame = tokio::select! {
                biased;
                () = writer_cancel.cancelled() => break,
                frame = outgoing.recv() => match frame { Some(frame) => frame, None => break },
            };
            let Outgoing { frame, _budget: budget, active, flushed } = frame;
            if active.is_some_and(|active| !active.load(Ordering::Relaxed)) {
                continue;
            }
            let result = tokio::select! {
                biased;
                () = writer_cancel.cancelled() => break,
                result = tokio::time::timeout(Duration::from_secs(10), sink.send(frame)) => result,
            };
            drop(budget);
            if !matches!(result, Ok(Ok(()))) {
                break;
            }
            if let Some(flushed) = flushed {
                let _ = flushed.send(());
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(1), sink.close()).await;
        Done::Writer
    });
    writer
        .control(ClientControl::Attach {
            token: identity.token.clone(),
            transport: "ws",
            routes: routes.keys().cloned().collect(),
            client: ClientInfo { version: "0.1.0", max_conns: protocol::MAX_CONNECTIONS },
        })
        .await?;
    let mut channels: HashMap<u32, Channel> = HashMap::new();
    let mut serial = 0_u64;
    let mut attached = false;
    let mut last_received = Instant::now();
    let mut idle_timeout = Duration::from_secs(45);
    let mut heartbeat = tokio::time::interval_at(Instant::now() + Duration::from_secs(15), Duration::from_secs(15));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                for channel in channels.values() { channel.task.abort(); }
                // Give the writer a bounded chance to send the normal WebSocket close before dropping TCP.
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    while let Some(done) = tasks.join_next().await {
                        if matches!(done, Ok(Done::Writer)) { break; }
                    }
                }).await;
                return Err(Error::Cancelled);
            }
            () = tokio::time::sleep_until(deadline), if !attached => return Ok(false),
            done = tasks.join_next(), if !tasks.is_empty() => {
                match done {
                    Some(Ok(Done::Writer)) => return Ok(attached),
                    Some(Ok(Done::Channel { conn, serial, code })) => {
                        if channels.get(&conn).is_some_and(|channel| channel.serial == serial) {
                            let channel = channels.remove(&conn).expect("current channel");
                            if let Some(code) = code {
                                channel.abort();
                                writer.control(ClientControl::Reset { conn, code }).await?;
                            }
                        }
                    }
                    Some(Err(error)) if !error.is_cancelled() => return Ok(attached),
                    _ => {}
                }
            }
            () = tokio::time::sleep_until(last_received + idle_timeout), if attached => return Ok(true),
            _ = heartbeat.tick(), if attached => {
                if last_received.elapsed() > idle_timeout { return Ok(true); }
                writer.control(ClientControl::Ping { time_sent: now_ms() }).await?;
            }
            message = stream.next() => {
                let Some(Ok(message)) = message else { return Ok(attached) };
                last_received = Instant::now();
                match message {
                    Message::Text(text) => {
                        if text.len() > 16 * 1024 { return Ok(attached); }
                        let Ok(message) = serde_json::from_str::<ServerControl>(&text) else { continue };
                        if !attached {
                            match message {
                                ServerControl::Attached { session, routes: accepted, heartbeat_ms, idle_timeout_ms } => {
                                    drop(session);
                                    if !routes.keys().all(|route| accepted.contains(route)) { return Ok(false); }
                                    attached = true;
                                    let heartbeat_ms = heartbeat_ms.clamp(1000.0, u32::MAX as f64) as u64;
                                    idle_timeout = Duration::from_millis(idle_timeout_ms.clamp(5000.0, u32::MAX as f64) as u64);
                                    heartbeat = tokio::time::interval_at(Instant::now() + Duration::from_millis(heartbeat_ms), Duration::from_millis(heartbeat_ms));
                                    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
                                    let route = routes.keys().next().expect("one service route");
                                    let hostname = if route == "@" { identity.hostname.clone() } else { format!("{route}.{}", identity.hostname) };
                                    *urls.write().unwrap_or_else(|poison| poison.into_inner()) = Some(format!("https://{hostname}"));
                                }
                                ServerControl::AttachError { code } if matches!(code.as_str(), "bad_token" | "cert_not_ready") => return Err(Error::Attach(code)),
                                ServerControl::AttachError { .. } => return Ok(false),
                                _ => {}
                            }
                            continue;
                        }
                        match message {
                            ServerControl::Open { conn, peer, sni, alpn } => {
                                drop((peer, alpn));
                                if let Some(channel) = channels.remove(&conn) {
                                    channel.abort();
                                    writer.control(ClientControl::Reset { conn, code: "upstream_io_error" }).await?;
                                    continue;
                                }
                                let route = protocol::route_for_sni(&sni, &identity.hostname);
                                let target = route.as_ref().and_then(|route| routes.get(route));
                                let Some(target) = target else {
                                    writer.control(ClientControl::Reset { conn, code: "unknown_route" }).await?;
                                    continue;
                                };
                                if channels.len() >= protocol::MAX_CONNECTIONS {
                                    writer.control(ClientControl::Reset { conn, code: "too_many_connections" }).await?;
                                    continue;
                                }
                                let (inbound, receiver) = mpsc::channel(512);
                                let bytes = Arc::new(Semaphore::new(protocol::CHANNEL_BYTES));
                                let active = Arc::new(AtomicBool::new(true));
                                let mut channel_writer = writer.clone();
                                channel_writer.active = Some(active.clone());
                                let raw = Virtual::new(conn, receiver, channel_writer);
                                let config = config.read().unwrap_or_else(|poison| poison.into_inner()).clone();
                                let target = target.clone();
                                serial = serial.wrapping_add(1);
                                let current = serial;
                                let task = tasks.spawn(async move {
                                    let code = channel(raw, config, target, sni).await.err();
                                    Done::Channel { conn, serial: current, code }
                                });
                                channels.insert(conn, Channel { inbound: Some(inbound), bytes, task, serial, active });
                            }
                            ServerControl::End { conn } => {
                                if let Some(channel) = channels.get_mut(&conn) { drop(channel.inbound.take()); }
                            }
                            ServerControl::Reset { conn, code } => {
                                drop(code);
                                if let Some(channel) = channels.remove(&conn) { channel.abort(); }
                            }
                            ServerControl::Ping { time_sent } => writer.control(ClientControl::Pong { time_sent }).await?,
                            ServerControl::Pong { time_sent } => { let _ = time_sent; }
                            ServerControl::Drain { reason } => { drop(reason); return Ok(true); }
                            _ => {}
                        }
                    }
                    Message::Binary(frame) => {
                        if !attached || frame.len() < 4 { continue; }
                        let conn = u32::from_be_bytes(frame[..4].try_into().expect("four bytes"));
                        let stalled = if let Some(channel) = channels.get(&conn) {
                            let length = (frame.len() - 4) as u32;
                            match (channel.inbound.as_ref(), channel.bytes.clone().try_acquire_many_owned(length), incoming_bytes.clone().try_acquire_many_owned(length)) {
                                (Some(inbound), Ok(channel_permit), Ok(session_permit)) => inbound.try_send(Inbound {
                                    bytes: frame.slice(4..), _channel_budget: channel_permit, _session_budget: session_permit,
                                }).is_err(),
                                _ => true,
                            }
                        } else { false };
                        if stalled {
                            if let Some(channel) = channels.remove(&conn) { channel.abort(); }
                            writer.control(ClientControl::Reset { conn, code: "upstream_io_error" }).await?;
                        }
                    }
                    Message::Ping(payload) => {
                        tokio::time::timeout(Duration::from_secs(1), writer.queue.send(Outgoing { frame: Message::Pong(payload), _budget: None, active: None, flushed: None }))
                            .await.map_err(|_| Error::Timeout)?.map_err(|_| Error::Transport)?;
                    }
                    Message::Close(_) => return Ok(attached),
                    _ => {}
                }
            }
        }
    }
}

async fn channel(
    raw: Virtual,
    config: Arc<rustls::ServerConfig>,
    target: Target,
    sni: String,
) -> Result<(), &'static str> {
    let acceptor = tokio_rustls::TlsAcceptor::from(config);
    let mut visitor = tokio::time::timeout(Duration::from_secs(10), acceptor.accept(raw))
        .await
        .map_err(|_| "upstream_io_error")?
        .map_err(|_| "upstream_io_error")?;
    // Authenticate routing against the TLS stream, not just metadata supplied by the relay.
    if !visitor.get_ref().1.server_name().is_some_and(|name| name.eq_ignore_ascii_case(&sni)) {
        return Err("unknown_route");
    }
    let mut upstream = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::TcpStream::connect((target.host.as_str(), target.port)),
    )
    .await
    .map_err(|_| "upstream_connect_failed")?
    .map_err(|_| "upstream_connect_failed")?;
    upstream.set_nodelay(true).map_err(|_| "upstream_io_error")?;
    tokio::io::copy_bidirectional(&mut visitor, &mut upstream).await.map_err(|_| "upstream_io_error")?;
    Ok(())
}

type WriteFuture = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;
type WritePermit = (mpsc::OwnedPermit<Outgoing>, OwnedSemaphorePermit);
type ReserveFuture = Pin<Box<dyn Future<Output = io::Result<WritePermit>> + Send>>;

/// Visitor TLS sees one ordered, half-closeable byte stream; only the session owns WebSocket framing.
struct Virtual {
    conn: u32,
    inbound: mpsc::Receiver<Inbound>,
    current: Option<Inbound>,
    eof: bool,
    writer: Writer,
    pending: Option<WriteFuture>,
    reserve: Option<ReserveFuture>,
    flushed: Option<oneshot::Receiver<()>>,
    pending_len: usize,
    shutdown: bool,
}

impl Virtual {
    fn new(conn: u32, inbound: mpsc::Receiver<Inbound>, writer: Writer) -> Self {
        Self {
            conn,
            inbound,
            current: None,
            eof: false,
            writer,
            pending: None,
            reserve: None,
            flushed: None,
            pending_len: 0,
            shutdown: false,
        }
    }

    fn finish_write(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Some(pending) = self.pending.as_mut() else { return Poll::Ready(Ok(())) };
        match pending.as_mut().poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.pending = None;
                Poll::Ready(result)
            }
        }
    }
}

impl AsyncRead for Virtual {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            if let Some(Inbound { bytes, .. }) = self.current.as_mut() {
                let length = bytes.len().min(buf.remaining());
                buf.put_slice(&bytes.split_to(length));
                if bytes.is_empty() {
                    self.current = None;
                }
                if length > 0 {
                    return Poll::Ready(Ok(()));
                }
            }
            if self.eof {
                return Poll::Ready(Ok(()));
            }
            match self.inbound.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(inbound)) => self.current = Some(inbound),
                Poll::Ready(None) => self.eof = true,
            }
        }
    }
}

impl AsyncWrite for Virtual {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        if self.shutdown {
            return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "channel ended")));
        }
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.reserve.is_none() {
            self.pending_len = data.len().min(protocol::MAX_PAYLOAD);
            let length = self.pending_len;
            let writer = self.writer.clone();
            self.reserve = Some(Box::pin(async move { writer.reserve(length).await }));
        }
        // Pending owns capacity only. A cancelled write must never send its stale input later.
        let result = self.reserve.as_mut().expect("capacity reservation").as_mut().poll(cx);
        match result {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok((queue, mut budget))) => {
                self.reserve = None;
                let length = data.len().min(self.pending_len);
                let used = budget.split(length + 4).expect("reserved frame budget");
                let (flushed, receiver) = oneshot::channel();
                drop(queue.send(Outgoing {
                    frame: Message::Binary(protocol::data_frame(self.conn, &data[..length]).into()),
                    _budget: Some(used),
                    active: self.writer.active.clone(),
                    flushed: Some(flushed),
                }));
                self.flushed = Some(receiver);
                Poll::Ready(Ok(length))
            }
            Poll::Ready(Err(error)) => {
                self.reserve = None;
                Poll::Ready(Err(error))
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.reserve = None;
        if let Some(flushed) = self.flushed.as_mut() {
            match Pin::new(flushed).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) => self.flushed = None,
                Poll::Ready(Err(_)) => {
                    return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "bridge closed")));
                }
            }
        }
        self.finish_write(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.as_mut().poll_flush(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {}
        }
        if self.shutdown {
            return Poll::Ready(Ok(()));
        }
        self.shutdown = true;
        let writer = self.writer.clone();
        let conn = self.conn;
        self.pending = Some(Box::pin(async move {
            writer
                .control(ClientControl::End { conn })
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "bridge closed"))
        }));
        self.finish_write(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::pem::PemObject;
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    struct VisitorFixture {
        socket: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        upstream: std::net::TcpListener,
        client: rustls::ClientConnection,
        client_config: Arc<rustls::ClientConfig>,
        tasks: JoinSet<Result<bool, Error>>,
        cancel: Cancel,
        _root: opencode_util::temp::TempDir,
    }

    impl VisitorFixture {
        #[allow(clippy::result_large_err, reason = "tungstenite requires an unboxed handshake ErrorResponse")]
        async fn open(name: &'static str) -> Self {
            let root = opencode_util::temp::tempdir().unwrap();
            let identity = crate::tests::ready_identity();
            let mut roots = rustls::RootCertStore::empty();
            roots
                .add(rustls::pki_types::CertificateDer::from_pem_slice(identity.certificate.as_bytes()).unwrap())
                .unwrap();
            let client_config = Arc::new(
                rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            );
            let client = rustls::ClientConnection::new(client_config.clone(), name.try_into().unwrap()).unwrap();
            let config = Arc::new(RwLock::new(certificate::config(&identity).unwrap()));
            let upstream = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            upstream.set_nonblocking(true).unwrap();
            let routes = BTreeMap::from([(
                "secret".to_owned(),
                Target::parse(&upstream.local_addr().unwrap().to_string()).unwrap(),
            )]);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = opencode_api::js::parse_url(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
            let api =
                Api::new(base, crate::Storage::new(root.path().join("default")), crate::ProxyConfig::direct()).unwrap();
            let cancel = Cancel::new();
            let stopped = cancel.clone();
            let mut tasks = JoinSet::new();
            tasks.spawn(async move {
                let urls = Arc::new(RwLock::new(None));
                session(&api, &identity, &routes, &config, &urls, &stopped).await
            });
            let (stream, _) = listener.accept().await.unwrap();
            let socket = tokio_tungstenite::accept_hdr_async(stream, |request: &Request, mut response: Response| {
                assert_eq!(request.headers().get("sec-websocket-protocol").unwrap(), "opentunnel");
                response.headers_mut().insert("sec-websocket-protocol", "opentunnel".parse().unwrap());
                Ok(response)
            })
            .await
            .unwrap();
            let mut fixture = Self { socket, upstream, client, client_config, tasks, cancel, _root: root };
            let attach = fixture.control().await;
            assert_eq!(attach["type"], "attach");
            assert_eq!(attach["token"], "synthetic-token");
            assert_eq!(attach["routes"], json!(["secret"]));
            fixture.send_control(json!({"type":"attached", "session":"fixture", "routes":["secret"], "heartbeat_ms":60000, "idle_timeout_ms":120000})).await;
            fixture.open_channel().await;
            fixture
        }

        async fn send_control(&mut self, message: Value) {
            self.socket.send(Message::Text(message.to_string().into())).await.unwrap();
        }

        async fn open_channel(&mut self) {
            self.send_control(
                json!({"type":"open", "conn":7, "peer":"192.0.2.1:4321", "sni":"secret.t0.test", "alpn":""}),
            )
            .await;
        }

        async fn control(&mut self) -> Value {
            loop {
                match self.socket.next().await.unwrap().unwrap() {
                    Message::Text(text) => return serde_json::from_str(&text).unwrap(),
                    Message::Binary(bytes) => {
                        // A completed TLS 1.3 handshake can flush session tickets immediately before its reset.
                        assert!(!self.client.is_handshaking());
                        self.receive_tls(&bytes);
                    }
                    other => panic!("expected JSON control or verified TLS records, got {other:?}"),
                }
            }
        }

        async fn send_client_tls(&mut self) {
            while self.client.wants_write() {
                let mut bytes = Vec::new();
                assert!(self.client.write_tls(&mut bytes).unwrap() > 0);
                self.socket.send(Message::Binary(protocol::data_frame(7, &bytes).into())).await.unwrap();
            }
        }

        async fn receive_server_handshake(&mut self) {
            while self.client.is_handshaking() {
                let Message::Binary(bytes) = self.socket.next().await.unwrap().unwrap() else {
                    panic!("expected server TLS handshake")
                };
                self.receive_tls(&bytes);
            }
            assert_eq!(self.client.protocol_version(), Some(rustls::ProtocolVersion::TLSv1_3));
        }

        fn receive_tls(&mut self, bytes: &[u8]) {
            assert!(bytes.len() > 4);
            assert_eq!(&bytes[..4], &7_u32.to_be_bytes());
            let mut remaining = &bytes[4..];
            while !remaining.is_empty() {
                assert!(self.client.read_tls(&mut remaining).unwrap() > 0);
                self.client.process_new_packets().unwrap();
            }
        }

        fn assert_no_upstream(&self) {
            match self.upstream.accept() {
                Err(error) => assert_eq!(error.kind(), io::ErrorKind::WouldBlock),
                Ok(_) => panic!("visitor rejection must not dial the local upstream"),
            }
        }

        async fn close(mut self) {
            self.cancel.cancel();
            let result =
                tokio::time::timeout(Duration::from_secs(5), self.tasks.join_next()).await.unwrap().unwrap().unwrap();
            assert!(matches!(result, Err(Error::Cancelled)));
        }
    }

    impl Drop for VisitorFixture {
        fn drop(&mut self) {
            self.cancel.cancel();
            self.tasks.abort_all();
        }
    }

    #[tokio::test]
    async fn bridge_rejects_verified_visitor_sni_mismatch_without_dialing_upstream() {
        // Both the declared secret.t0.test and actual other.t0.test are covered by this certificate's wildcard.
        let mut fixture =
            tokio::time::timeout(Duration::from_secs(5), VisitorFixture::open("other.t0.test")).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            fixture.send_client_tls().await;
            fixture.receive_server_handshake().await;
            assert!(
                !fixture.client.is_handshaking(),
                "the visitor must verify the certificate and complete its handshake"
            );
            fixture.send_client_tls().await;
            assert_eq!(fixture.control().await, json!({"type":"reset", "conn":7, "code":"unknown_route"}));
        })
        .await
        .unwrap();
        fixture.assert_no_upstream();
        fixture.close().await;
    }

    #[tokio::test]
    async fn bridge_stalled_visitor_handshake_deadline_resets_and_releases_channel_without_dialing_upstream() {
        let mut fixture =
            tokio::time::timeout(Duration::from_secs(5), VisitorFixture::open("secret.t0.test")).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            fixture.send_client_tls().await;
            fixture.receive_server_handshake().await;
        })
        .await
        .unwrap();
        // The server has replied and is waiting for the client's Finished; keep those verified TLS bytes unsent.
        assert!(fixture.client.wants_write());
        fixture.assert_no_upstream();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(10)).await;
        // Real loopback I/O always runs with the clock resumed; only the registered handshake deadline advances.
        tokio::time::resume();
        let reset = tokio::time::timeout(Duration::from_secs(5), fixture.control()).await.unwrap();
        assert_eq!(reset, json!({"type":"reset", "conn":7, "code":"upstream_io_error"}));
        fixture.assert_no_upstream();
        // Reusing the same connection ID must start a fresh TLS handshake, proving the old channel was removed.
        fixture.client =
            rustls::ClientConnection::new(fixture.client_config.clone(), "secret.t0.test".try_into().unwrap()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            fixture.open_channel().await;
            fixture.send_client_tls().await;
            fixture.receive_server_handshake().await;
        })
        .await
        .unwrap();
        fixture.assert_no_upstream();
        fixture.close().await;
    }

    #[tokio::test]
    async fn virtual_half_close_preserves_queued_data_and_sends_end() {
        let (queue, mut sent) = mpsc::channel(8);
        let writer = Writer { queue, bytes: Arc::new(Semaphore::new(protocol::OUTGOING_BYTES)), active: None };
        let (inbound, receiver) = mpsc::channel(1);
        let budget = Arc::new(Semaphore::new(protocol::CHANNEL_BYTES));
        let permit = budget.clone().acquire_many_owned(5).await.unwrap();
        let global = Arc::new(Semaphore::new(protocol::INCOMING_BYTES));
        let session_permit = global.clone().acquire_many_owned(5).await.unwrap();
        inbound
            .send(Inbound {
                bytes: Bytes::from_static(b"hello"),
                _channel_budget: permit,
                _session_budget: session_permit,
            })
            .await
            .ok()
            .unwrap();
        drop(inbound);
        let mut raw = Virtual::new(3, receiver, writer);
        let mut payload = [0; 5];
        raw.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload, b"hello");
        assert_eq!(raw.read(&mut payload).await.unwrap(), 0);
        assert_eq!(budget.available_permits(), protocol::CHANNEL_BYTES);
        assert_eq!(global.available_permits(), protocol::INCOMING_BYTES);
        raw.shutdown().await.unwrap();
        let message = sent.recv().await.unwrap();
        let Message::Text(text) = message.frame else { panic!("expected end control") };
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&text).unwrap(),
            serde_json::json!({"type":"end", "conn":3})
        );
    }

    #[tokio::test]
    async fn virtual_output_splits_at_32k_and_retains_budget_until_flushed() {
        let (queue, mut sent) = mpsc::channel(8);
        let budget = Arc::new(Semaphore::new(protocol::OUTGOING_BYTES));
        let writer = Writer { queue, bytes: budget.clone(), active: None };
        let (_inbound, receiver) = mpsc::channel(8);
        let mut raw = Virtual::new(0x01020304, receiver, writer);
        raw.write_all(&vec![42; protocol::MAX_PAYLOAD + 1]).await.unwrap();
        assert_eq!(budget.available_permits(), protocol::OUTGOING_BYTES - protocol::MAX_PAYLOAD - 1 - 8);
        let mut first = sent.recv().await.unwrap();
        let mut second = sent.recv().await.unwrap();
        let Message::Binary(bytes) = &first.frame else { panic!("expected data frame") };
        assert_eq!(bytes.len(), protocol::MAX_PAYLOAD + 4);
        assert_eq!(&bytes[..4], &[1, 2, 3, 4]);
        let Message::Binary(bytes) = &second.frame else { panic!("expected data frame") };
        assert_eq!(bytes.len(), 5);
        let _ = first.flushed.take().unwrap().send(());
        second.flushed.take().unwrap().send(()).unwrap();
        raw.flush().await.unwrap();
        drop((first, second));
        assert_eq!(budget.available_permits(), protocol::OUTGOING_BYTES);
    }

    #[tokio::test]
    async fn cancelled_virtual_write_never_sends_stale_input() {
        let (queue, mut sent) = mpsc::channel(1);
        let budget = Arc::new(Semaphore::new(protocol::OUTGOING_BYTES));
        let writer = Writer { queue, bytes: budget.clone(), active: None };
        writer.control(ClientControl::Ping { time_sent: 1 }).await.unwrap();
        let (_inbound, receiver) = mpsc::channel(1);
        let mut raw = Virtual::new(7, receiver, writer);
        std::future::poll_fn(|cx| {
            assert!(Pin::new(&mut raw).poll_write(cx, b"cancelled input").is_pending());
            Poll::Ready(())
        })
        .await;
        drop(sent.recv().await.unwrap());
        raw.write_all(b"new").await.unwrap();
        let mut message = sent.recv().await.unwrap();
        let Message::Binary(bytes) = &message.frame else { panic!("expected data frame") };
        assert_eq!(bytes.as_ref(), protocol::data_frame(7, b"new"));
        assert_eq!(budget.available_permits(), protocol::OUTGOING_BYTES - 7);
        std::future::poll_fn(|cx| {
            assert!(Pin::new(&mut raw).poll_flush(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        message.flushed.take().unwrap().send(()).unwrap();
        raw.flush().await.unwrap();
        drop(message);
        assert_eq!(budget.available_permits(), protocol::OUTGOING_BYTES);
        assert!(sent.try_recv().is_err());
    }
}
