//! Decodes the frames `opencode-server` puts on `/api/event`, through the client's own generated types.

use opencode_api_types::V2Event;

const CONNECTED: &str = r#"{"id":"evt_1","created":1796128224087.7,"version":1,"durable":{"aggregateID":"server","seq":0,"version":1},"type":"server.connected","data":{"stream":"main"}}"#;
const SESSION_CREATED: &str = r#"{"id":"evt_2","created":1796128224088.1,"version":1,"type":"session.created","durable":{"aggregateID":"ses_1","seq":1,"version":1},"data":{"sessionID":"ses_1","projectID":"prj_1","location":{"directory":"/tmp"},"slug":"ses_1","version":"1"}}"#;
const TEXT_DELTA: &str = r#"{"id":"evt_3","created":1796128224089.2,"version":1,"type":"session.text.delta","durable":{"aggregateID":"ses_1","seq":2,"version":1},"data":{"sessionID":"ses_1","assistantMessageID":"msg_1","ordinal":0,"delta":"hi"}}"#;
const IDLE: &str = r#"{"id":"evt_5","created":1796128224091.4,"version":1,"type":"session.idle","durable":{"aggregateID":"ses_1","seq":4,"version":1},"data":{"sessionID":"ses_1"}}"#;
const STATUS_BUSY: &str = r#"{"id":"evt_6","created":1796128224092.5,"version":1,"type":"session.status","durable":{"aggregateID":"ses_1","seq":5,"version":1},"data":{"sessionID":"ses_1","status":{"type":"busy"}}}"#;

fn decode(name: &str, text: &str) -> V2Event {
    match serde_json::from_str::<V2Event>(text) {
        Ok(event) => event,
        Err(error) => panic!("{name} does not decode: {error}"),
    }
}

#[test]
fn decodes_every_frame_a_turn_publishes() {
    assert!(matches!(decode("server.connected", CONNECTED), V2Event::ServerConnected(_)));
    assert!(matches!(decode("session.created", SESSION_CREATED), V2Event::SessionCreated(_)));
    assert!(matches!(decode("session.text.delta", TEXT_DELTA), V2Event::SessionTextDelta(_)));
    assert!(matches!(decode("session.idle", IDLE), V2Event::SessionIdle(_)));
    assert!(matches!(decode("session.status", STATUS_BUSY), V2Event::SessionStatus(_)));
}

#[test]
fn rejects_a_session_created_frame_without_its_schema_version() {
    // The exact shape that broke the stream before `data.version` was added.
    let without_version = r#"{"id":"evt_2","created":1796128224088.1,"type":"session.created","durable":{"aggregateID":"ses_1","seq":1,"version":1},"data":{"sessionID":"ses_1","projectID":"prj_1","location":{"directory":"/tmp"},"slug":"ses_1"}}"#;
    let outcome = serde_json::from_str::<V2Event>(without_version);
    assert!(outcome.is_err(), "the frame without data.version must be rejected: {outcome:?}");
}

#[test]
fn content_updated_is_not_a_v2_event() {
    // `session.message.content.updated` is a session event, not one of the stream's `V2Event` members; the client
    // therefore learns a settled message from the transcript read, not from this frame.
    let content_updated = r#"{"id":"evt_4","created":1.0,"type":"session.message.content.updated","data":{"sessionID":"ses_1","messageID":"msg_1","content":[]}}"#;
    let event: V2Event = serde_json::from_str(content_updated).expect("decodes as an unknown member");
    assert!(matches!(event, V2Event::Unknown(_)));
}
