/// chat-client — async Tokio CLI chat client with crossterm TUI
///
/// Architecture:
///   • Two concurrent Tokio tasks:
///       1. Reader task: receives lines from server, renders to terminal
///       2. Input task: reads stdin line by line, parses slash commands,
///          serialises to JSON and sends to server
///   • Clean crossterm-based terminal: coloured output, status bar
///   • All user-facing commands are slash-prefixed for discoverability
use std::io::{self, Write};

use clap::Parser;
use crossterm::{
    execute,
    style::{Color, Print, ResetColor, SetForegroundColor},
};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LinesCodec};

// ── CLI ──────────────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(name = "chat-client", about = "CLI chat client for chat-server")]
struct Cli {
    /// Server address
    #[arg(short, long, default_value = "127.0.0.1:9000")]
    server: String,

    /// Your initial nickname (can be changed later with /nick)
    #[arg(short, long)]
    nick: Option<String>,
}

// ── Wire protocol (mirrors server) ───────────────────────────────────────────

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientMsg {
    Nick { name: String },
    Join { room: String },
    Say { text: String },
    Whisper { to: String, text: String },
    Who {},
    Rooms {},
    Quit {},
}

#[derive(Debug, Deserialize)]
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

#[derive(Debug, Deserialize)]
struct RoomInfo {
    name: String,
    members: usize,
}

// ── Terminal helpers ──────────────────────────────────────────────────────────

fn print_colored(color: Color, prefix: &str, text: &str) {
    let stdout = io::stdout();
    let mut out = stdout.lock();
    execute!(
        out,
        SetForegroundColor(color),
        Print(prefix),
        ResetColor,
        Print(" "),
        Print(text),
        Print("\n"),
    )
    .ok();
}

fn render(msg: &ServerMsg) {
    match msg {
        ServerMsg::Welcome { motd, .. } => {
            print_colored(Color::Cyan, "★ SERVER", motd);
            print_colored(
                Color::DarkGrey,
                "  HELP",
                "/nick <name>  /join <room>  /who  /rooms  /w <user> <msg>  /quit",
            );
        }
        ServerMsg::NickOk { name } => {
            print_colored(
                Color::Green,
                "✓ NICK",
                &format!("You are now known as {}", name),
            );
        }
        ServerMsg::NickErr { reason } => {
            print_colored(Color::Red, "✗ NICK", reason);
        }
        ServerMsg::Joined { room } => {
            print_colored(Color::Yellow, "→ ROOM", &format!("Joined #{}", room));
        }
        ServerMsg::RoomMsg { from, text, ts, .. } => {
            print_colored(Color::Cyan, &format!("[{}] <{}>", ts, from), text);
        }
        ServerMsg::Whisper { from, text, ts } => {
            print_colored(Color::Magenta, &format!("[{}] *{}*", ts, from), text);
        }
        ServerMsg::WhisperErr { reason } => {
            print_colored(Color::Red, "✗ WHISPER", reason);
        }
        ServerMsg::UserList { room, users } => {
            print_colored(
                Color::Yellow,
                &format!("# #{}", room),
                &format!("{} user(s): {}", users.len(), users.join(", ")),
            );
        }
        ServerMsg::RoomList { rooms } => {
            print_colored(Color::Yellow, "# ROOMS", "");
            for r in rooms {
                print_colored(
                    Color::DarkGrey,
                    "  •",
                    &format!("#{:<20}  {} member(s)", r.name, r.members),
                );
            }
        }
        ServerMsg::ServerMsg { text } => {
            print_colored(Color::DarkGrey, "  ·", text);
        }
        ServerMsg::Error { reason } => {
            print_colored(Color::Red, "✗ ERROR", reason);
        }
        ServerMsg::Bye => {
            print_colored(Color::Cyan, "★ SERVER", "Goodbye!");
        }
    }
}

// ── Parse user input into ClientMsg ──────────────────────────────────────────

fn parse_input(line: &str) -> Option<ClientMsg> {
    let line = line.trim();
    if line.is_empty() {
        return None;
    }

    if line.starts_with('/') {
        let mut parts = line[1..].splitn(3, ' ');
        let cmd = parts.next().unwrap_or("").to_lowercase();
        match cmd.as_str() {
            "nick" | "n" => {
                let name = parts.next().unwrap_or("").trim().to_string();
                if name.is_empty() {
                    print_colored(Color::Red, "✗", "Usage: /nick <name>");
                    return None;
                }
                Some(ClientMsg::Nick { name })
            }
            "join" | "j" => {
                let room = parts.next().unwrap_or("").trim().to_string();
                if room.is_empty() {
                    print_colored(Color::Red, "✗", "Usage: /join <room>");
                    return None;
                }
                Some(ClientMsg::Join { room })
            }
            "w" | "whisper" | "dm" | "pm" => {
                let to = parts.next().unwrap_or("").trim().to_string();
                let text = parts.next().unwrap_or("").trim().to_string();
                if to.is_empty() || text.is_empty() {
                    print_colored(Color::Red, "✗", "Usage: /w <user> <message>");
                    return None;
                }
                Some(ClientMsg::Whisper { to, text })
            }
            "who" | "users" => Some(ClientMsg::Who {}),
            "rooms" | "list" => Some(ClientMsg::Rooms {}),
            "quit" | "q" | "exit" => Some(ClientMsg::Quit {}),
            "help" | "h" | "?" => {
                print_colored(Color::Yellow, "COMMANDS", "");
                let cmds = [
                    ("/nick <name>", "Change your nickname"),
                    ("/join <room>", "Join or create a room"),
                    ("/who", "List users in current room"),
                    ("/rooms", "List all rooms"),
                    ("/w <user> <message>", "Send a private message"),
                    ("/quit", "Disconnect"),
                    ("<anything else>", "Send a message to current room"),
                ];
                for (cmd, desc) in &cmds {
                    print_colored(Color::DarkGrey, &format!("  {:<26}", cmd), desc);
                }
                None
            }
            _ => {
                print_colored(Color::Red, "✗", &format!("Unknown command: /{}", cmd));
                None
            }
        }
    } else {
        // Plain text → Say
        Some(ClientMsg::Say {
            text: line.to_string(),
        })
    }
}

// ── Main ─────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    let stream = TcpStream::connect(&cli.server).await.map_err(|e| {
        eprintln!("Could not connect to {}: {}", cli.server, e);
        e
    })?;

    print_colored(
        Color::Green,
        "✓ CONNECT",
        &format!("Connected to {}", cli.server),
    );

    let codec = LinesCodec::new_with_max_length(8192);
    let framed = Framed::new(stream, codec);
    let (mut sink, mut net_stream) = framed.split();

    // Channel to funnel user input to the write side
    let (user_tx, mut user_rx) = tokio::sync::mpsc::unbounded_channel::<ClientMsg>();

    // ── Task 1: Network reader → terminal ─────────────────────────────────
    let reader_task = tokio::spawn(async move {
        while let Some(result) = net_stream.next().await {
            match result {
                Ok(line) => {
                    match serde_json::from_str::<ServerMsg>(&line) {
                        Ok(msg) => {
                            let bye = matches!(msg, ServerMsg::Bye);
                            render(&msg);
                            if bye {
                                break;
                            }
                        }
                        Err(_) => {
                            // Raw line — shouldn't happen with well-behaved server
                            println!("(raw) {}", line);
                        }
                    }
                }
                Err(e) => {
                    print_colored(Color::Red, "✗ CONN", &format!("Connection lost: {}", e));
                    break;
                }
            }
        }
    });

    // ── Task 2: User input → network writer ───────────────────────────────
    let write_task = tokio::spawn(async move {
        while let Some(msg) = user_rx.recv().await {
            let quit = matches!(msg, ClientMsg::Quit {});
            let line = serde_json::to_string(&msg).unwrap();
            if sink.send(line).await.is_err() {
                break;
            }
            if quit {
                break;
            }
        }
    });

    // ── Task 3: stdin reader (runs in blocking thread pool) ───────────────
    // Send initial nick if provided
    if let Some(nick) = cli.nick {
        let _ = user_tx.send(ClientMsg::Nick { name: nick });
    }

    let stdin = tokio::io::stdin();
    let mut lines = BufReader::new(stdin).lines();

    // Print prompt hint
    print!("» ");
    io::stdout().flush().ok();

    while let Ok(Some(line)) = lines.next_line().await {
        if let Some(msg) = parse_input(&line) {
            let quit = matches!(msg, ClientMsg::Quit {});
            let _ = user_tx.send(msg);
            if quit {
                break;
            }
        }
        print!("» ");
        io::stdout().flush().ok();
    }

    // Drop the sender so write_task exits cleanly
    drop(user_tx);

    // Wait for both tasks (with a short timeout)
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        futures::future::join(reader_task, write_task),
    )
    .await;

    Ok(())
}
