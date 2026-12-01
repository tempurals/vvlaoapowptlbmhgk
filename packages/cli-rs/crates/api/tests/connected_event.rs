//! Decodes the exact frames `opencode-server` puts on `/api/event`, through the client's own generated types.
//!
//! The client drops the stream with `MalformedResponse: missing field `version``; whichever frame fails here is the
//! one it is complaining about.

use opencode_api_types::V2Event;

/// What the server sends first on every stream.
const CONNECTED: &str = r#"{"id":"evt_1","created":1796128224087.7,"version":1,"durable":{"aggregateID":"server","seq":0,"version":1},"type":"server.connected","data":{"stream":"main"}}"#;

/// `session.created`, as `event::session_created` builds it.
const SESSION_CREATED: &str = r#"{"id":"evt_2","created":1796128224088.1,"version":1,"type":"session.created","durable":{"aggregateID":"ses_1","seq":1,"version":1},"data":{"sessionID":"ses_1","projectID":"prj_1","location":{"directory":"/tmp"},"slug":"ses_1"}}"#;

/// `session.text.delta`, as the turn loop publishes it.
const TEXT_DELTA: &str = r#"{"id":"evt_3","created":1796128224089.2,"version":1,"type":"session.text.delta","durable":{"aggregateID":"ses_1","seq":2,"version":1},"data":{"sessionID":"ses_1","assistantMessageID":"msg_1","ordinal":0,"delta":"hi"}}"#;

fn decode(name: &str, text: &str) -> V2Event {
    match serde_json::from_str::<V2Event>(text) {
        Ok(event) => event,
        Err(error) => panic!("{name} does not decode: {error}"),
    }
}

#[test]
fn decodes_the_frames_the_server_sends() {
    let connected = decode("server.connected", CONNECTED);
    assert!(matches!(connected, V2Event::ServerConnected(_)));

    let created = decode("session.created", SESSION_CREATED);
    assert!(matches!(created, V2Event::SessionCreated(_)));

    let delta = decode("session.text.delta", TEXT_DELTA);
    assert!(matches!(delta, V2Event::SessionTextDelta(_)));
}

#[test]
fn reports_which_frame_the_client_rejects() {
    // The same frames without the fields this port added while chasing the client's `version` error.
    let without_version = r#"{"id":"evt_1","created":1796128224087.7,"type":"server.connected","data":{"stream":"main"}}"#;
    let plain = serde_json::from_str::<V2Event>(without_version);
    println!("connected without version/durable: {plain:?}");
}
