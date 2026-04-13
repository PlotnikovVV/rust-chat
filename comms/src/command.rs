use serde::{Deserialize, Serialize};

/// Payload for setting or changing a nickname
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NickPayload {
    pub name: String,
}

/// Payload for joining (or creating) a room
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinPayload {
    pub room: String,
}

/// Payload for broadcasting a message to the current room
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SayPayload {
    pub text: String,
}

/// Payload for sending a private message to another user
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WhisperPayload {
    pub to: String,
    pub text: String,
}

/// A command sent by the client to the server.
///
/// Serialises as `{"type": "<variant>", ...fields}` to stay wire-compatible
/// with the original protocol.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UserCommand {
    /// Set display name (should be the first thing a client sends)
    Nick(NickPayload),
    /// Join or create a room
    Join(JoinPayload),
    /// Send a message to the current room
    Say(SayPayload),
    /// Send a private message to another connected user
    Whisper(WhisperPayload),
    /// List users currently in the same room
    Who,
    /// List all rooms with their member counts
    Rooms,
    /// Gracefully disconnect
    Quit,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Asserts the command round-trips through JSON and matches `expected`.
    fn assert_roundtrip(cmd: &UserCommand, expected: &str) {
        let serialized = serde_json::to_string(cmd).unwrap();
        assert_eq!(serialized, expected);
        let deserialized: UserCommand = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized, *cmd);
    }

    #[test]
    fn nick() {
        assert_roundtrip(
            &UserCommand::Nick(NickPayload { name: "alice".into() }),
            r#"{"type":"nick","name":"alice"}"#,
        );
    }

    #[test]
    fn join() {
        assert_roundtrip(
            &UserCommand::Join(JoinPayload { room: "general".into() }),
            r#"{"type":"join","room":"general"}"#,
        );
    }

    #[test]
    fn say() {
        assert_roundtrip(
            &UserCommand::Say(SayPayload { text: "hello world".into() }),
            r#"{"type":"say","text":"hello world"}"#,
        );
    }

    #[test]
    fn whisper() {
        assert_roundtrip(
            &UserCommand::Whisper(WhisperPayload {
                to: "bob".into(),
                text: "hey".into(),
            }),
            r#"{"type":"whisper","to":"bob","text":"hey"}"#,
        );
    }

    #[test]
    fn who() {
        assert_roundtrip(&UserCommand::Who, r#"{"type":"who"}"#);
    }

    #[test]
    fn rooms() {
        assert_roundtrip(&UserCommand::Rooms, r#"{"type":"rooms"}"#);
    }

    #[test]
    fn quit() {
        assert_roundtrip(&UserCommand::Quit, r#"{"type":"quit"}"#);
    }
}
