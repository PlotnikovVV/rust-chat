/// chat-server — async Tokio-based chat server supporting 1000+ connections
///
/// Architecture:
///   • One Tokio task per connection  (lightweight green threads, not OS threads)
///   • DashMap<ClientId, Sender>  — lock-free concurrent broadcast registry
///   • Line-framed codec (LinesCodec) for clean message boundaries
///   • JSON wire protocol for structured messages
///   • Rooms / channels supported (join, leave, switch)
///   • Graceful shutdown via Ctrl-C
use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use bytes::Bytes;
use clap::Parser;
use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{broadcast, mpsc},
};
use tokio_util::codec::{Framed, LinesCodec};
use tracing::{error, info, warn};
use uuid::Uuid;

// ── CLI ──────────────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(name = "chat-server", about = "High-concurrency CLI chat server")]
struct Cli {
    /// Address to listen on
    #[arg(short, long, default_value = "0.0.0.0:9000")]
    addr: String,

    /// Max clients (soft cap; OS limits apply)
    #[arg(short, long, default_value_t = 4096)]
    max_clients: usize,

    /// Message history kept per room
    #[arg(long, default_value_t = 50)]
    history: usize,
}

// ── Wire protocol ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientMsg {
    /// Set display name (first thing a client should send)
    Nick { name: String },
    /// Join or create a room
    Join { room: String },
    /// Send a message to current room
    Say { text: String },
    /// Send a private message
    Whisper { to: String, text: String },
    /// List online users
    Who {},
    /// List rooms
    Rooms {},
    /// Graceful disconnect
    Quit {},
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ServerMsg {
    Welcome {
        client_id: String,
        motd: String,
    },
    NickOk {
        name: String,
    },
    NickErr {
        reason: String,
    },
    Joined {
        room: String,
    },
    RoomMsg {
        room: String,
        from: String,
        text: String,
        ts: String,
    },
    Whisper {
        from: String,
        text: String,
        ts: String,
    },
    WhisperErr {
        reason: String,
    },
    UserList {
        room: String,
        users: Vec<String>,
    },
    RoomList {
        rooms: Vec<RoomInfo>,
    },
    ServerMsg {
        text: String,
    },
    Error {
        reason: String,
    },
    Bye,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RoomInfo {
    name: String,
    members: usize,
}

fn encode(msg: &ServerMsg) -> String {
    serde_json::to_string(msg)
        .unwrap_or_else(|_| r#"{"type":"error","reason":"encode fail"}"#.into())
}

fn now_ts() -> String {
    chrono::Utc::now().format("%H:%M:%S").to_string()
}

// ── Shared state ─────────────────────────────────────────────────────────────

type ClientId = String;
type ClientTx = mpsc::UnboundedSender<String>;

#[derive(Clone)]
struct Client {
    id: ClientId,
    nick: String,
    room: String,
    tx: ClientTx,
}

struct RoomState {
    /// broadcast channel for the room (subscribers are per-client receivers)
    tx: broadcast::Sender<String>,
    history: Vec<String>,
}

impl RoomState {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(4096);
        Self {
            tx,
            history: Vec::new(),
        }
    }
}

struct State {
    /// id → client metadata + outbound sender
    clients: DashMap<ClientId, Client>,
    /// nick → id  (for whispers / nick conflict check)
    nicks: DashMap<String, ClientId>,
    /// room name → room state
    rooms: DashMap<String, RoomState>,
    max_clients: usize,
    history_cap: usize,
}

impl State {
    fn new(max_clients: usize, history_cap: usize) -> Arc<Self> {
        let state = Arc::new(Self {
            clients: DashMap::new(),
            nicks: DashMap::new(),
            rooms: DashMap::new(),
            max_clients,
            history_cap,
        });
        // Create a default "general" room
        state.rooms.insert("general".into(), RoomState::new());
        state
    }

    fn room_broadcast(&self, room: &str, line: String) {
        let mut entry = self
            .rooms
            .entry(room.to_string())
            .or_insert_with(RoomState::new);
        // store history
        if entry.history.len() >= self.history_cap {
            entry.history.remove(0);
        }
        entry.history.push(line.clone());
        let _ = entry.tx.send(line);
    }

    fn subscribe_room(&self, room: &str) -> broadcast::Receiver<String> {
        self.rooms
            .entry(room.to_string())
            .or_insert_with(RoomState::new)
            .tx
            .subscribe()
    }

    fn room_history(&self, room: &str) -> Vec<String> {
        self.rooms
            .get(room)
            .map(|r| r.history.clone())
            .unwrap_or_default()
    }

    fn room_members(&self, room: &str) -> Vec<String> {
        self.clients
            .iter()
            .filter(|c| c.room == room)
            .map(|c| c.nick.clone())
            .collect()
    }

    fn all_rooms(&self) -> Vec<RoomInfo> {
        self.rooms
            .iter()
            .map(|e| RoomInfo {
                name: e.key().clone(),
                members: self.room_members(e.key()).len(),
            })
            .collect()
    }

    fn send_to_nick(&self, nick: &str, msg: &ServerMsg) -> bool {
        if let Some(id) = self.nicks.get(nick) {
            if let Some(client) = self.clients.get(id.as_str()) {
                let _ = client.tx.send(encode(msg));
                return true;
            }
        }
        false
    }
}

// ── Connection handler ───────────────────────────────────────────────────────

async fn handle_connection(stream: TcpStream, addr: SocketAddr, state: Arc<State>) {
    if state.clients.len() >= state.max_clients {
        // Too many clients — send error and drop
        let mut framed = Framed::new(stream, LinesCodec::new_with_max_length(4096));
        let _ = framed
            .send(encode(&ServerMsg::Error {
                reason: "Server full".into(),
            }))
            .await;
        return;
    }

    let client_id = Uuid::new_v4().to_string();
    let default_nick = format!("anon_{}", &client_id[..6]);
    let default_room = "general".to_string();

    // Outbound channel: background task drains this into the socket writer
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

    // Register client
    let client = Client {
        id: client_id.clone(),
        nick: default_nick.clone(),
        room: default_room.clone(),
        tx: out_tx.clone(),
    };
    state.clients.insert(client_id.clone(), client);
    state.nicks.insert(default_nick.clone(), client_id.clone());

    info!("+ {} connected as {}", addr, default_nick);

    // Subscribe to the default room
    let mut room_rx = state.subscribe_room(&default_room);

    // Send welcome
    let _ = out_tx.send(encode(&ServerMsg::Welcome {
        client_id: client_id.clone(),
        motd: "Welcome to RustChat! Send JSON messages. Type /help for commands.".into(),
    }));
    // Replay room history
    for line in state.room_history(&default_room) {
        let _ = out_tx.send(line);
    }

    let codec = LinesCodec::new_with_max_length(8192);
    let framed = Framed::new(stream, codec);
    let (mut sink, mut stream) = framed.split();

    // ── Writer task: drains out_rx → socket ──────────────────────────────
    let write_task = tokio::spawn(async move {
        while let Some(line) = out_rx.recv().await {
            if sink.send(line).await.is_err() {
                break;
            }
        }
    });

    // ── Room broadcast relay task ─────────────────────────────────────────
    // Forwards room broadcasts to this client's outbound channel.
    // Replaced whenever the client changes rooms.
    let relay_tx = out_tx.clone();
    let mut relay_task = tokio::spawn(async move {
        loop {
            match room_rx.recv().await {
                Ok(line) => {
                    if relay_tx.send(line).is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!("Client lagged {} messages", n);
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    // ── Main read loop ────────────────────────────────────────────────────
    'read: while let Some(result) = stream.next().await {
        let line = match result {
            Ok(l) => l,
            Err(e) => {
                warn!("Read error from {}: {}", addr, e);
                break;
            }
        };

        let msg: ClientMsg = match serde_json::from_str(&line) {
            Ok(m) => m,
            Err(_) => {
                let _ = out_tx.send(encode(&ServerMsg::Error {
                    reason: "Invalid JSON. Expected a message object with a 'type' field.".into(),
                }));
                continue;
            }
        };

        // Fetch current nick/room for this client
        let (cur_nick, cur_room) = {
            let c = state.clients.get(&client_id).unwrap();
            (c.nick.clone(), c.room.clone())
        };

        match msg {
            ClientMsg::Nick { name } => {
                let name = name.trim().to_string();
                if name.is_empty() || name.len() > 24 {
                    let _ = out_tx.send(encode(&ServerMsg::NickErr {
                        reason: "Nick must be 1-24 chars".into(),
                    }));
                } else if state.nicks.contains_key(&name) && name != cur_nick {
                    let _ = out_tx.send(encode(&ServerMsg::NickErr {
                        reason: format!("'{}' is already taken", name),
                    }));
                } else {
                    state.nicks.remove(&cur_nick);
                    state.nicks.insert(name.clone(), client_id.clone());
                    if let Some(mut c) = state.clients.get_mut(&client_id) {
                        c.nick = name.clone();
                    }
                    let _ = out_tx.send(encode(&ServerMsg::NickOk { name: name.clone() }));
                    let notice = encode(&ServerMsg::ServerMsg {
                        text: format!("{} is now known as {}", cur_nick, name),
                    });
                    state.room_broadcast(&cur_room, notice);
                }
            }

            ClientMsg::Join { room } => {
                let room = room.trim().to_string();
                if room.is_empty() || room.len() > 32 {
                    let _ = out_tx.send(encode(&ServerMsg::Error {
                        reason: "Room name must be 1-32 chars".into(),
                    }));
                    continue;
                }

                // Announce departure from old room
                let leave_notice = encode(&ServerMsg::ServerMsg {
                    text: format!("{} left #{}", cur_nick, cur_room),
                });
                state.room_broadcast(&cur_room, leave_notice);

                // Switch room in client record
                if let Some(mut c) = state.clients.get_mut(&client_id) {
                    c.room = room.clone();
                }

                // Replace relay task with new room subscription
                relay_task.abort();
                let mut new_room_rx = state.subscribe_room(&room);
                let relay_tx2 = out_tx.clone();
                relay_task = tokio::spawn(async move {
                    loop {
                        match new_room_rx.recv().await {
                            Ok(line) => {
                                if relay_tx2.send(line).is_err() {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(n)) => {
                                warn!("Relay lagged {} messages", n);
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                });

                let _ = out_tx.send(encode(&ServerMsg::Joined { room: room.clone() }));

                // Replay history
                for line in state.room_history(&room) {
                    let _ = out_tx.send(line);
                }

                // Announce arrival
                let join_notice = encode(&ServerMsg::ServerMsg {
                    text: format!("{} joined #{}", cur_nick, room),
                });
                state.room_broadcast(&room, join_notice);
            }

            ClientMsg::Say { text } => {
                let text = text.trim().to_string();
                if text.is_empty() {
                    continue;
                }
                let line = encode(&ServerMsg::RoomMsg {
                    room: cur_room.clone(),
                    from: cur_nick.clone(),
                    text,
                    ts: now_ts(),
                });
                state.room_broadcast(&cur_room, line);
            }

            ClientMsg::Whisper { to, text } => {
                if to == cur_nick {
                    let _ = out_tx.send(encode(&ServerMsg::WhisperErr {
                        reason: "You cannot whisper to yourself".into(),
                    }));
                    continue;
                }
                let dm = ServerMsg::Whisper {
                    from: cur_nick.clone(),
                    text: text.clone(),
                    ts: now_ts(),
                };
                if !state.send_to_nick(&to, &dm) {
                    let _ = out_tx.send(encode(&ServerMsg::WhisperErr {
                        reason: format!("User '{}' not found", to),
                    }));
                } else {
                    // Echo confirmation to sender
                    let _ = out_tx.send(encode(&ServerMsg::ServerMsg {
                        text: format!("→ {}: {}", to, text),
                    }));
                }
            }

            ClientMsg::Who {} => {
                let users = state.room_members(&cur_room);
                let _ = out_tx.send(encode(&ServerMsg::UserList {
                    room: cur_room.clone(),
                    users,
                }));
            }

            ClientMsg::Rooms {} => {
                let _ = out_tx.send(encode(&ServerMsg::RoomList {
                    rooms: state.all_rooms(),
                }));
            }

            ClientMsg::Quit {} => {
                let _ = out_tx.send(encode(&ServerMsg::Bye));
                break 'read;
            }
        }
    }

    // ── Cleanup ───────────────────────────────────────────────────────────
    relay_task.abort();
    write_task.abort();

    let (nick, room) = {
        if let Some(c) = state.clients.get(&client_id) {
            (c.nick.clone(), c.room.clone())
        } else {
            (default_nick, default_room)
        }
    };

    state.clients.remove(&client_id);
    state.nicks.remove(&nick);

    let leave_notice = encode(&ServerMsg::ServerMsg {
        text: format!("{} disconnected", nick),
    });
    state.room_broadcast(&room, leave_notice);

    info!("- {} ({}) disconnected", addr, nick);
}

// ── Main ─────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("chat_server=info".parse().unwrap()),
        )
        .init();

    let cli = Cli::parse();
    let state = State::new(cli.max_clients, cli.history);

    let listener = TcpListener::bind(&cli.addr).await?;
    info!(
        "chat-server listening on {} (max {} clients)",
        cli.addr, cli.max_clients
    );

    // Graceful shutdown via Ctrl-C
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        // Each connection gets its own Tokio task (cheap, ~8 KB stack)
                        let state = Arc::clone(&state);
                        tokio::spawn(handle_connection(stream, addr, state));
                    }
                    Err(e) => error!("Accept error: {}", e),
                }
            }
            _ = &mut shutdown => {
                info!("Shutdown signal received — bye!");
                break;
            }
        }
    }

    Ok(())
}
