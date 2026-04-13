use std::collections::HashSet;

use tokio::sync::broadcast;

/// Capacity of the per-room broadcast channel (messages buffered before lagging).
const BROADCAST_CAPACITY: usize = 4096;

/// Per-room state: broadcast channel, scrollback history, and current member set.
pub struct ChatRoom {
    broadcast_tx: broadcast::Sender<String>,
    history: Vec<String>,
    history_cap: usize,
    /// Nick names of users currently in this room.
    members: HashSet<String>,
}

impl ChatRoom {
    pub fn new(history_cap: usize) -> Self {
        let (broadcast_tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            broadcast_tx,
            history: Vec::new(),
            history_cap,
            members: HashSet::new(),
        }
    }

    /// Subscribe to future broadcasts in this room.
    pub fn subscribe(&self) -> broadcast::Receiver<String> {
        self.broadcast_tx.subscribe()
    }

    /// Snapshot of buffered history lines (oldest first).
    pub fn history(&self) -> &[String] {
        &self.history
    }

    /// Sorted list of nicks currently in the room.
    pub fn members(&self) -> Vec<String> {
        let mut v: Vec<String> = self.members.iter().cloned().collect();
        v.sort();
        v
    }

    pub fn member_count(&self) -> usize {
        self.members.len()
    }

    pub fn add_member(&mut self, nick: &str) {
        self.members.insert(nick.to_string());
    }

    pub fn remove_member(&mut self, nick: &str) {
        self.members.remove(nick);
    }

    /// Update the stored nick when a member renames themselves.
    pub fn rename_member(&mut self, old_nick: &str, new_nick: &str) {
        if self.members.remove(old_nick) {
            self.members.insert(new_nick.to_string());
        }
    }

    /// Append a line to the history ring-buffer and fan it out to all subscribers.
    pub fn broadcast(&mut self, line: String) {
        if self.history.len() >= self.history_cap {
            self.history.remove(0);
        }
        self.history.push(line.clone());
        let _ = self.broadcast_tx.send(line);
    }
}
