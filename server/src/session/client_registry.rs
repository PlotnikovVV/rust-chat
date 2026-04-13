use dashmap::DashMap;
use tokio::sync::mpsc;

use comms::event::ServerEvent;

pub type OutboundTx = mpsc::UnboundedSender<String>;

fn encode(event: &ServerEvent) -> String {
    serde_json::to_string(event)
        .unwrap_or_else(|_| r#"{"type":"error","reason":"encode fail"}"#.into())
}

/// Global registry of all connected clients.
///
/// Tracks two mappings so that whispers can be delivered by nick name without
/// iterating the entire client set:
///
/// * `nick → client_id`   – uniqueness check and whisper look-up
/// * `client_id → sender` – actual delivery channel
pub struct ClientRegistry {
    nicks: DashMap<String, String>,
    clients: DashMap<String, OutboundTx>,
}

impl ClientRegistry {
    pub fn new() -> Self {
        Self {
            nicks: DashMap::new(),
            clients: DashMap::new(),
        }
    }

    /// Number of connected clients.
    pub fn len(&self) -> usize {
        self.clients.len()
    }

    /// Register a newly-connected client.
    pub fn register(&self, client_id: &str, nick: &str, tx: OutboundTx) {
        self.nicks.insert(nick.to_string(), client_id.to_string());
        self.clients.insert(client_id.to_string(), tx);
    }

    /// Remove a client on disconnect.
    pub fn deregister(&self, client_id: &str, nick: &str) {
        self.nicks.remove(nick);
        self.clients.remove(client_id);
    }

    /// Returns `true` if `nick` is already in use by a *different* client.
    pub fn nick_taken_by_other(&self, nick: &str, client_id: &str) -> bool {
        match self.nicks.get(nick) {
            Some(existing_id) => existing_id.as_str() != client_id,
            None => false,
        }
    }

    /// Atomically swap `old_nick` for `new_nick` for the given `client_id`.
    ///
    /// Returns `false` (leaving the registry unchanged) if `new_nick` is
    /// already claimed by a different client.
    pub fn rename(&self, client_id: &str, old_nick: &str, new_nick: &str) -> bool {
        if self.nick_taken_by_other(new_nick, client_id) {
            return false;
        }
        self.nicks.remove(old_nick);
        self.nicks.insert(new_nick.to_string(), client_id.to_string());
        true
    }

    /// Send `event` directly to the client identified by `nick`.
    ///
    /// Returns `false` if no such client exists.
    pub fn send_to_nick(&self, nick: &str, event: &ServerEvent) -> bool {
        let client_id = match self.nicks.get(nick) {
            Some(id) => id.clone(),
            None => return false,
        };
        let tx = match self.clients.get(client_id.as_str()) {
            Some(tx) => tx.clone(),
            None => return false,
        };
        let _ = tx.send(encode(event));
        true
    }
}
