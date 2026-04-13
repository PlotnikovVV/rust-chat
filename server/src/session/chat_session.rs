use std::{net::SocketAddr, sync::Arc};

use comms::{
    command::UserCommand,
    event::{self, ServerEvent},
};
use futures::{SinkExt, StreamExt};
use tokio::{
    net::TcpStream,
    sync::{broadcast, mpsc},
    task::JoinHandle,
};
use tokio_util::codec::{Framed, LinesCodec};
use tracing::{info, warn};
use uuid::Uuid;

use super::client_registry::OutboundTx;
use crate::AppState;

// ── Helpers ───────────────────────────────────────────────────────────────────

fn encode(event: &ServerEvent) -> String {
    serde_json::to_string(event)
        .unwrap_or_else(|_| r#"{"type":"error","reason":"encode fail"}"#.into())
}

fn now_ts() -> String {
    chrono::Utc::now().format("%H:%M:%S").to_string()
}

// ── Session ───────────────────────────────────────────────────────────────────

/// Per-connection state.  Created once when the TCP connection is accepted and
/// dropped (along with all its tasks) when the connection closes.
pub struct ChatSession {
    client_id: String,
    nick: String,
    room: String,
    state: Arc<AppState>,
    out_tx: OutboundTx,
}

impl ChatSession {
    /// Entry point: runs the full lifecycle of one client connection.
    pub async fn run(stream: TcpStream, addr: SocketAddr, state: Arc<AppState>) {
        if state.client_registry.len() >= state.max_clients {
            let mut framed = Framed::new(stream, LinesCodec::new_with_max_length(4096));
            let _ = framed
                .send(encode(&ServerEvent::Error(event::ErrorPayload {
                    reason: "Server full".into(),
                })))
                .await;
            return;
        }

        let client_id = Uuid::new_v4().to_string();
        let default_nick = format!("anon_{}", &client_id[..6]);
        let default_room = "general".to_string();

        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

        state
            .client_registry
            .register(&client_id, &default_nick, out_tx.clone());

        info!("+ {} connected as {}", addr, default_nick);

        let (room_rx, history) = state.room_manager.join(&default_room, &default_nick);

        let mut session = ChatSession {
            client_id,
            nick: default_nick.clone(),
            room: default_room,
            state: Arc::clone(&state),
            out_tx: out_tx.clone(),
        };

        // Send welcome + replay history before starting the I/O loop
        session.send(ServerEvent::Welcome(event::WelcomePayload {
            client_id: session.client_id.clone(),
            motd: "Welcome to RustChat! Send JSON messages. Type /help for commands.".into(),
        }));
        for line in history {
            let _ = session.out_tx.send(line);
        }

        let codec = LinesCodec::new_with_max_length(8192);
        let (mut sink, mut net_stream) = Framed::new(stream, codec).split();

        // Writer task: drains the outbound channel into the socket.
        let write_task: JoinHandle<()> = tokio::spawn(async move {
            while let Some(line) = out_rx.recv().await {
                if sink.send(line).await.is_err() {
                    break;
                }
            }
        });

        // Relay task: forwards room broadcasts to this client's outbound channel.
        // Replaced whenever the client switches rooms.
        let relay_tx = out_tx.clone();
        let mut relay_task: JoinHandle<()> =
            tokio::spawn(relay_loop(room_rx, relay_tx.clone()));

        // Main read loop
        'read: while let Some(result) = net_stream.next().await {
            let line = match result {
                Ok(l) => l,
                Err(e) => {
                    warn!("Read error from {}: {}", addr, e);
                    break;
                }
            };

            let cmd: UserCommand = match serde_json::from_str(&line) {
                Ok(c) => c,
                Err(_) => {
                    session.send(ServerEvent::Error(event::ErrorPayload {
                        reason: "Invalid JSON. Expected an object with a 'type' field.".into(),
                    }));
                    continue;
                }
            };

            if session.dispatch(cmd, &relay_tx, &mut relay_task) == ControlFlow::Quit {
                break 'read;
            }
        }

        // Cleanup
        relay_task.abort();
        write_task.abort();
        session
            .state
            .room_manager
            .leave(&session.room, &session.nick);
        session
            .state
            .client_registry
            .deregister(&session.client_id, &session.nick);

        session.state.room_manager.broadcast(
            &session.room,
            encode(&ServerEvent::ServerMsg(event::ServerNoticePayload {
                text: format!("{} disconnected", session.nick),
            })),
        );

        info!("- {} ({}) disconnected", addr, session.nick);
    }

    // ── Command dispatch ──────────────────────────────────────────────────────

    fn dispatch(
        &mut self,
        cmd: UserCommand,
        relay_tx: &OutboundTx,
        relay_task: &mut JoinHandle<()>,
    ) -> ControlFlow {
        match cmd {
            UserCommand::Nick(p) => self.handle_nick(p.name),
            UserCommand::Join(p) => self.handle_join(p.room, relay_tx, relay_task),
            UserCommand::Say(p) => self.handle_say(p.text),
            UserCommand::Whisper(p) => self.handle_whisper(p.to, p.text),
            UserCommand::Who => self.handle_who(),
            UserCommand::Rooms => self.handle_rooms(),
            UserCommand::Quit => {
                self.send(ServerEvent::Bye);
                return ControlFlow::Quit;
            }
        }
        ControlFlow::Continue
    }

    // ── Handlers ──────────────────────────────────────────────────────────────

    fn handle_nick(&mut self, name: String) {
        let name = name.trim().to_string();

        if name.is_empty() || name.len() > 24 {
            self.send(ServerEvent::NickErr(event::NickErrPayload {
                reason: "Nick must be 1-24 chars".into(),
            }));
            return;
        }

        if !self
            .state
            .client_registry
            .rename(&self.client_id, &self.nick, &name)
        {
            self.send(ServerEvent::NickErr(event::NickErrPayload {
                reason: format!("'{}' is already taken", name),
            }));
            return;
        }

        self.state
            .room_manager
            .rename_member(&self.room, &self.nick, &name);

        let notice = encode(&ServerEvent::ServerMsg(event::ServerNoticePayload {
            text: format!("{} is now known as {}", self.nick, name),
        }));
        self.state.room_manager.broadcast(&self.room, notice);

        self.nick = name.clone();
        self.send(ServerEvent::NickOk(event::NickOkPayload { name }));
    }

    fn handle_join(
        &mut self,
        room: String,
        relay_tx: &OutboundTx,
        relay_task: &mut JoinHandle<()>,
    ) {
        let room = room.trim().to_string();
        if room.is_empty() || room.len() > 32 {
            self.send(ServerEvent::Error(event::ErrorPayload {
                reason: "Room name must be 1-32 chars".into(),
            }));
            return;
        }

        // Announce departure from the old room
        self.state.room_manager.broadcast(
            &self.room,
            encode(&ServerEvent::ServerMsg(event::ServerNoticePayload {
                text: format!("{} left #{}", self.nick, self.room),
            })),
        );
        self.state.room_manager.leave(&self.room, &self.nick);

        // Subscribe to the new room and swap the relay task
        let (new_room_rx, history) = self.state.room_manager.join(&room, &self.nick);
        relay_task.abort();
        *relay_task = tokio::spawn(relay_loop(new_room_rx, relay_tx.clone()));
        self.room = room.clone();

        self.send(ServerEvent::Joined(event::JoinedPayload {
            room: room.clone(),
        }));
        for line in history {
            let _ = self.out_tx.send(line);
        }

        // Announce arrival in the new room
        self.state.room_manager.broadcast(
            &room,
            encode(&ServerEvent::ServerMsg(event::ServerNoticePayload {
                text: format!("{} joined #{}", self.nick, room),
            })),
        );
    }

    fn handle_say(&self, text: String) {
        let text = text.trim().to_string();
        if text.is_empty() {
            return;
        }
        self.state.room_manager.broadcast(
            &self.room,
            encode(&ServerEvent::RoomMsg(event::RoomMsgPayload {
                room: self.room.clone(),
                from: self.nick.clone(),
                text,
                ts: now_ts(),
            })),
        );
    }

    fn handle_whisper(&self, to: String, text: String) {
        if to == self.nick {
            self.send(ServerEvent::WhisperErr(event::WhisperErrPayload {
                reason: "You cannot whisper to yourself".into(),
            }));
            return;
        }

        let dm = ServerEvent::Whisper(event::WhisperPayload {
            from: self.nick.clone(),
            text: text.clone(),
            ts: now_ts(),
        });

        if self.state.client_registry.send_to_nick(&to, &dm) {
            self.send(ServerEvent::ServerMsg(event::ServerNoticePayload {
                text: format!("→ {}: {}", to, text),
            }));
        } else {
            self.send(ServerEvent::WhisperErr(event::WhisperErrPayload {
                reason: format!("User '{}' not found", to),
            }));
        }
    }

    fn handle_who(&self) {
        let users = self.state.room_manager.members(&self.room);
        self.send(ServerEvent::UserList(event::UserListPayload {
            room: self.room.clone(),
            users,
        }));
    }

    fn handle_rooms(&self) {
        let rooms = self.state.room_manager.all_rooms();
        self.send(ServerEvent::RoomList(event::RoomListPayload { rooms }));
    }

    // ── Utility ───────────────────────────────────────────────────────────────

    fn send(&self, event: ServerEvent) {
        let _ = self.out_tx.send(encode(&event));
    }
}

// ── Control flow marker ───────────────────────────────────────────────────────

#[derive(PartialEq)]
enum ControlFlow {
    Continue,
    Quit,
}

// ── Room relay task ───────────────────────────────────────────────────────────

/// Forwards broadcast messages from one room to a client's outbound channel.
/// Spawned once per room-join and aborted on room-leave or disconnect.
async fn relay_loop(mut rx: broadcast::Receiver<String>, tx: OutboundTx) {
    loop {
        match rx.recv().await {
            Ok(line) => {
                if tx.send(line).is_err() {
                    break;
                }
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                warn!("Client lagged {} messages", n);
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}
