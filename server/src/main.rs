use std::sync::Arc;

use clap::Parser;
use tokio::net::TcpListener;
use tracing::{error, info};

mod room_manager;
mod session;

use room_manager::RoomManager;
use session::ClientRegistry;

// ── CLI ───────────────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(name = "chat-server", about = "High-concurrency CLI chat server")]
struct Cli {
    /// Address to listen on
    #[arg(short, long, default_value = "0.0.0.0:9000")]
    addr: String,

    /// Maximum number of concurrent clients (soft cap)
    #[arg(short, long, default_value_t = 4096)]
    max_clients: usize,

    /// Number of messages kept in per-room scrollback history
    #[arg(long, default_value_t = 50)]
    history: usize,
}

// ── Shared application state ──────────────────────────────────────────────────

pub struct AppState {
    pub room_manager: RoomManager,
    pub client_registry: ClientRegistry,
    pub max_clients: usize,
}

impl AppState {
    fn new(max_clients: usize, history_cap: usize) -> Arc<Self> {
        Arc::new(Self {
            room_manager: RoomManager::new(history_cap),
            client_registry: ClientRegistry::new(),
            max_clients,
        })
    }
}

// ── Entry point ───────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("chat_server=info".parse().unwrap()),
        )
        .init();

    let cli = Cli::parse();
    let state = AppState::new(cli.max_clients, cli.history);
    let listener = TcpListener::bind(&cli.addr).await?;

    info!(
        "chat-server listening on {} (max {} clients)",
        cli.addr, cli.max_clients
    );

    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        let state = Arc::clone(&state);
                        tokio::spawn(session::handle_user_session(stream, addr, state));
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
