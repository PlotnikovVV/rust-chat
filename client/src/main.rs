use std::io::{self, Write};

use clap::Parser;
use comms::{command::UserCommand, event::ServerEvent};
use crossterm::style::Color;
use futures::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    sync::mpsc,
};
use tokio_util::codec::{Framed, LinesCodec};

mod input;
mod render;

use render::print_colored;

// ── CLI ───────────────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(name = "chat-client", about = "CLI chat client for chat-server")]
struct Cli {
    /// Server address to connect to
    #[arg(short, long, default_value = "127.0.0.1:9000")]
    server: String,

    /// Initial nickname (can be changed later with /nick)
    #[arg(short, long)]
    nick: Option<String>,
}

// ── Entry point ───────────────────────────────────────────────────────────────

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
    let (mut sink, mut net_stream) = Framed::new(stream, codec).split();

    let (user_tx, mut user_rx) = mpsc::unbounded_channel::<UserCommand>();

    // Task 1: network reader → terminal
    let reader_task = tokio::spawn(async move {
        while let Some(result) = net_stream.next().await {
            match result {
                Ok(line) => match serde_json::from_str::<ServerEvent>(&line) {
                    Ok(event) => {
                        let bye = matches!(event, ServerEvent::Bye);
                        render::render(&event);
                        if bye {
                            break;
                        }
                    }
                    Err(_) => println!("(raw) {}", line),
                },
                Err(e) => {
                    print_colored(Color::Red, "✗ CONN", &format!("Connection lost: {}", e));
                    break;
                }
            }
        }
    });

    // Task 2: outbound queue → socket writer
    let write_task = tokio::spawn(async move {
        while let Some(cmd) = user_rx.recv().await {
            let quit = matches!(cmd, UserCommand::Quit);
            let line = serde_json::to_string(&cmd).unwrap();
            if sink.send(line).await.is_err() {
                break;
            }
            if quit {
                break;
            }
        }
    });

    // Send initial nick if provided via CLI flag
    if let Some(nick) = cli.nick {
        let _ = user_tx.send(UserCommand::Nick(comms::command::NickPayload { name: nick }));
    }

    // Main thread: read stdin, parse commands, enqueue
    let stdin = tokio::io::stdin();
    let mut lines = BufReader::new(stdin).lines();

    print!("» ");
    io::stdout().flush().ok();

    while let Ok(Some(line)) = lines.next_line().await {
        if let Some(cmd) = input::parse(&line) {
            let quit = matches!(cmd, UserCommand::Quit);
            let _ = user_tx.send(cmd);
            if quit {
                break;
            }
        }
        print!("» ");
        io::stdout().flush().ok();
    }

    drop(user_tx);

    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        futures::future::join(reader_task, write_task),
    )
    .await;

    Ok(())
}
