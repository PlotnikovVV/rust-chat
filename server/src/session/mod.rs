mod chat_session;
mod client_registry;

pub use client_registry::ClientRegistry;

use std::{net::SocketAddr, sync::Arc};

use tokio::net::TcpStream;

use crate::AppState;

/// Runs the full lifecycle of one accepted TCP connection.
pub async fn handle_user_session(stream: TcpStream, addr: SocketAddr, state: Arc<AppState>) {
    chat_session::ChatSession::run(stream, addr, state).await;
}
