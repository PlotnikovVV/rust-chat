use serde::{Deserialize, Serialize};

// ── Shared types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoomInfo {
    pub name: String,
    pub members: usize,
}

// ── Event payloads ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WelcomePayload {
    pub client_id: String,
    pub motd: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NickOkPayload {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NickErrPayload {
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinedPayload {
    pub room: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoomMsgPayload {
    pub room: String,
    pub from: String,
    pub text: String,
    pub ts: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WhisperPayload {
    pub from: String,
    pub text: String,
    pub ts: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WhisperErrPayload {
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UserListPayload {
    pub room: String,
    pub users: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoomListPayload {
    pub rooms: Vec<RoomInfo>,
}

/// A notice broadcast by the server itself (joins, leaves, nick changes, …)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServerNoticePayload {
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorPayload {
    pub reason: String,
}

// ── Top-level event enum ──────────────────────────────────────────────────────

/// An event sent from the server to a client.
///
/// Serialises as `{"type": "<variant>", ...fields}` to stay wire-compatible
/// with the original protocol.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerEvent {
    Welcome(WelcomePayload),
    NickOk(NickOkPayload),
    NickErr(NickErrPayload),
    Joined(JoinedPayload),
    RoomMsg(RoomMsgPayload),
    Whisper(WhisperPayload),
    WhisperErr(WhisperErrPayload),
    UserList(UserListPayload),
    RoomList(RoomListPayload),
    /// A server-generated notice (nick renames, room join/leave announcements)
    ServerMsg(ServerNoticePayload),
    Error(ErrorPayload),
    Bye,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_roundtrip(event: &ServerEvent, expected: &str) {
        let serialized = serde_json::to_string(event).unwrap();
        assert_eq!(serialized, expected);
        let deserialized: ServerEvent = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized, *event);
    }

    #[test]
    fn welcome() {
        assert_roundtrip(
            &ServerEvent::Welcome(WelcomePayload {
                client_id: "abc".into(),
                motd: "hello".into(),
            }),
            r#"{"type":"welcome","client_id":"abc","motd":"hello"}"#,
        );
    }

    #[test]
    fn nick_ok() {
        assert_roundtrip(
            &ServerEvent::NickOk(NickOkPayload { name: "alice".into() }),
            r#"{"type":"nick_ok","name":"alice"}"#,
        );
    }

    #[test]
    fn nick_err() {
        assert_roundtrip(
            &ServerEvent::NickErr(NickErrPayload { reason: "taken".into() }),
            r#"{"type":"nick_err","reason":"taken"}"#,
        );
    }

    #[test]
    fn room_msg() {
        assert_roundtrip(
            &ServerEvent::RoomMsg(RoomMsgPayload {
                room: "general".into(),
                from: "alice".into(),
                text: "hi".into(),
                ts: "12:00:00".into(),
            }),
            r#"{"type":"room_msg","room":"general","from":"alice","text":"hi","ts":"12:00:00"}"#,
        );
    }

    #[test]
    fn bye() {
        assert_roundtrip(&ServerEvent::Bye, r#"{"type":"bye"}"#);
    }
}
