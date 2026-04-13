use dashmap::DashMap;
use tokio::sync::broadcast;

use comms::event::RoomInfo;

use super::room::ChatRoom;

/// Manages all chat rooms.
///
/// Rooms are created on-demand when the first user joins them.  The "general"
/// room is pre-created so it is always visible.  All operations on individual
/// rooms are performed through [`ChatRoom`] which is stored inside a
/// [`DashMap`] entry, giving fine-grained, lock-free concurrent access.
pub struct RoomManager {
    rooms: DashMap<String, ChatRoom>,
    history_cap: usize,
}

impl RoomManager {
    pub fn new(history_cap: usize) -> Self {
        let rm = Self {
            rooms: DashMap::new(),
            history_cap,
        };
        rm.rooms.insert("general".into(), ChatRoom::new(history_cap));
        rm
    }

    /// Add `nick` to `room` (creating the room if needed).
    ///
    /// Returns a broadcast receiver for the room and a snapshot of the
    /// scrollback history so the caller can replay past messages.
    pub fn join(&self, room: &str, nick: &str) -> (broadcast::Receiver<String>, Vec<String>) {
        let mut entry = self
            .rooms
            .entry(room.to_string())
            .or_insert_with(|| ChatRoom::new(self.history_cap));
        entry.add_member(nick);
        let rx = entry.subscribe();
        let history = entry.history().to_vec();
        (rx, history)
    }

    /// Remove `nick` from `room`.
    pub fn leave(&self, room: &str, nick: &str) {
        if let Some(mut r) = self.rooms.get_mut(room) {
            r.remove_member(nick);
        }
    }

    /// Rename `old_nick` to `new_nick` inside a specific room's member set.
    pub fn rename_member(&self, room: &str, old_nick: &str, new_nick: &str) {
        if let Some(mut r) = self.rooms.get_mut(room) {
            r.rename_member(old_nick, new_nick);
        }
    }

    /// Fan `line` out to all subscribers of `room`, buffering it in history.
    pub fn broadcast(&self, room: &str, line: String) {
        let mut entry = self
            .rooms
            .entry(room.to_string())
            .or_insert_with(|| ChatRoom::new(self.history_cap));
        entry.broadcast(line);
    }

    /// Sorted nicks of users currently in `room`.
    pub fn members(&self, room: &str) -> Vec<String> {
        self.rooms
            .get(room)
            .map(|r| r.members())
            .unwrap_or_default()
    }

    /// Snapshot of all rooms with their current member counts (alphabetical).
    pub fn all_rooms(&self) -> Vec<RoomInfo> {
        let mut rooms: Vec<RoomInfo> = self
            .rooms
            .iter()
            .map(|e| RoomInfo {
                name: e.key().clone(),
                members: e.value().member_count(),
            })
            .collect();
        rooms.sort_by(|a, b| a.name.cmp(&b.name));
        rooms
    }
}
