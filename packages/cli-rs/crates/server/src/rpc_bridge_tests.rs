use super::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, task)
}

struct PluginHost {
    write: OwnedWriteHalf,
    lines: tokio::io::Lines<BufReader<OwnedReadHalf>>,
}

impl PluginHost {
    async fn connect(socket: &std::path::Path) -> Self {
        for _ in 0..100 {
            if let Ok(stream) = UnixStream::connect(socket).await {
                let (read, write) = stream.into_split();
                return Self { write, lines: BufReader::new(read).lines() };
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("the plugin host could not connect");
    }

    async fn send(&mut self, value: Value) {
        let mut line = value.to_string();
        line.push('\n');
        self.write.write_all(line.as_bytes()).await.unwrap();
    }

    async fn register(&mut self, id: &str, methods: &[&str]) {
        self.send(json!({ "op": "register", "id": id, "methods": methods })).await;
        let ack: Value = serde_json::from_str(&self.lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(ack["ok"], true);
    }

    async fn call(&mut self) -> Value {
        let line = self.lines.next_line().await.unwrap().expect("call line");
        serde_json::from_str(&line).unwrap()
    }

    async fn reply(&mut self, call: &Value, output: Value) {
        self.send(json!({ "callID": call["callID"], "output": output })).await;
    }
}

async fn post(base: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response =
        opencode_api::transport::fetch(opencode_core::provider::client().post(format!("{base}{path}")).json(&body))
            .await
            .unwrap();
    let status = response.status();
    (status, response.json().await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plugin_host_registers_methods_and_receives_their_calls() {
    let root = std::env::temp_dir().join(opencode_core::session::id("rpc-bridge-test"));
    std::fs::create_dir_all(&root).unwrap();
    let socket = root.join("rpc.sock");
    let bridge = rpc_bridge::Bridge::serve(socket.clone()).await.unwrap();
    let app = crate::fixtures::test_app(&root);
    *app.rpc_bridge.lock().unwrap() = Some(bridge);
    let (base, task) = serve(crate::router(app.clone())).await;

    let (status, body) = post(&base, "/api/rpc/absent/ping", json!({ "input": {} })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["_tag"], "RpcError");
    assert_eq!(body["type"], "rpc.unavailable");
    assert_eq!(body["message"], "RPC is unavailable: absent");

    let mut host = PluginHost::connect(&socket).await;
    host.register("demo", &["echo", "fail", "die"]).await;

    let caller = {
        let base = base.clone();
        tokio::spawn(async move { post(&base, "/api/rpc/demo/echo", json!({ "input": { "n": 1 } })).await })
    };
    let call = host.call().await;
    assert_eq!(call["op"], "call");
    assert_eq!(call["id"], "demo");
    assert_eq!(call["method"], "echo");
    assert_eq!(call["input"], json!({ "n": 1 }));
    host.reply(&call, json!({ "echoed": call["input"] })).await;
    let (status, body) = caller.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({ "output": { "echoed": { "n": 1 } } }));

    let (status, body) = post(&base, "/api/rpc/demo/missing", json!({ "input": null })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["type"], "rpc.method_not_found");
    assert_eq!(body["message"], "Unknown RPC method: demo.missing");

    let caller = {
        let base = base.clone();
        tokio::spawn(async move { post(&base, "/api/rpc/demo/fail", json!({ "input": "x" })).await })
    };
    let call = host.call().await;
    host.send(json!({
        "callID": call["callID"],
        "error": { "type": "demo.failed", "message": "the widget refused", "data": { "field": "x" } },
    }))
    .await;
    let (status, body) = caller.await.unwrap();
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["_tag"], "RpcError");
    assert_eq!(body["type"], "demo.failed");
    assert_eq!(body["message"], "the widget refused");
    assert_eq!(body["data"], json!({ "field": "x" }));

    let caller = {
        let base = base.clone();
        tokio::spawn(async move { post(&base, "/api/rpc/demo/die", json!({ "input": null })).await })
    };
    let call = host.call().await;
    drop(host);
    let (status, body) = caller.await.unwrap();
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, json!({ "_tag": "RpcInternalError", "type": "rpc.internal", "message": "RPC call failed" }));
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let (status, body) = post(&base, "/api/rpc/demo/echo", json!({ "input": {} })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["type"], "rpc.unavailable");
    assert_eq!(body["message"], "RPC is unavailable: demo");
    let _ = call;
    task.abort();
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_newest_registration_for_an_id_wins() {
    let root = std::env::temp_dir().join(opencode_core::session::id("rpc-bridge-latest"));
    std::fs::create_dir_all(&root).unwrap();
    let socket = root.join("rpc.sock");
    let bridge = rpc_bridge::Bridge::serve(socket.clone()).await.unwrap();
    let app = crate::fixtures::test_app(&root);
    *app.rpc_bridge.lock().unwrap() = Some(bridge);
    let (base, task) = serve(crate::router(app.clone())).await;

    let mut first = PluginHost::connect(&socket).await;
    first.register("shared", &["one"]).await;
    let mut second = PluginHost::connect(&socket).await;
    second.register("shared", &["two"]).await;

    let (status, body) = post(&base, "/api/rpc/shared/one", json!({ "input": null })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["type"], "rpc.method_not_found");

    let caller = {
        let base = base.clone();
        tokio::spawn(async move { post(&base, "/api/rpc/shared/two", json!({ "input": 2 })).await })
    };
    let call = second.call().await;
    assert_eq!(call["method"], "two");
    second.reply(&call, json!("from second")).await;
    let (status, body) = caller.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["output"], "from second");

    second.send(json!({ "op": "unregister", "id": "shared" })).await;
    let ack: Value = serde_json::from_str(&second.lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(ack["ok"], true);
    let (status, body) = post(&base, "/api/rpc/shared/two", json!({ "input": null })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["type"], "rpc.method_not_found");

    let caller = {
        let base = base.clone();
        tokio::spawn(async move { post(&base, "/api/rpc/shared/one", json!({ "input": 1 })).await })
    };
    let call = first.call().await;
    assert_eq!(call["method"], "one");
    first.reply(&call, json!("from first")).await;
    let (status, body) = caller.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["output"], "from first");
    task.abort();
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn builtin_rpcs_are_unaffected_by_the_bridge() {
    let root = std::env::temp_dir().join(opencode_core::session::id("rpc-bridge-builtins"));
    std::fs::create_dir_all(&root).unwrap();
    let app = crate::fixtures::test_app(&root);
    let (base, task) = serve(crate::router(app.clone())).await;
    let (status, body) = post(&base, "/api/rpc/server/ping", json!({ "input": { "n": 1 } })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["output"], json!({ "ok": true, "input": { "n": 1 } }));
    task.abort();
    let _ = std::fs::remove_dir_all(root);
}
