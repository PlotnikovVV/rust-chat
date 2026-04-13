/// loadtest — spawns N concurrent bot clients against chat-server
///
/// Each bot:
///   1. Connects and sets a unique nick
///   2. Joins a random room (room-0 … room-9)
///   3. Sends a message every INTERVAL ms
///   4. Disconnects after DURATION seconds
///
/// Statistics are printed at the end.
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use clap::Parser;
use comms::command::{JoinPayload, NickPayload, SayPayload, UserCommand};
use futures::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LinesCodec};

// ── CLI ───────────────────────────────────────────────────────────────────────

#[derive(Parser)]
#[command(
    name = "loadtest",
    about = "Stress-test chat-server with N concurrent bot clients"
)]
struct Cli {
    /// Server address
    #[arg(short, long, default_value = "127.0.0.1:9000")]
    server: String,

    /// Number of concurrent bot clients
    #[arg(short, long, default_value_t = 1000)]
    clients: usize,

    /// Test duration in seconds
    #[arg(short, long, default_value_t = 30)]
    duration: u64,

    /// Message send interval per bot (milliseconds)
    #[arg(short, long, default_value_t = 2000)]
    interval_ms: u64,

    /// Number of rooms to spread bots across
    #[arg(short, long, default_value_t = 10)]
    rooms: usize,
}

// ── Stats ─────────────────────────────────────────────────────────────────────

struct Stats {
    connected: AtomicU64,
    failed: AtomicU64,
    sent: AtomicU64,
    received: AtomicU64,
}

impl Stats {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            connected: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            received: AtomicU64::new(0),
        })
    }
}

// ── Bot ───────────────────────────────────────────────────────────────────────

fn encode(cmd: &UserCommand) -> String {
    serde_json::to_string(cmd).unwrap()
}

async fn run_bot(
    id: usize,
    server: String,
    duration: Duration,
    interval: Duration,
    room: String,
    stats: Arc<Stats>,
) {
    let stream = match TcpStream::connect(&server).await {
        Ok(s) => s,
        Err(_) => {
            stats.failed.fetch_add(1, Ordering::Relaxed);
            return;
        }
    };
    stats.connected.fetch_add(1, Ordering::Relaxed);

    let (mut sink, mut source) = Framed::new(stream, LinesCodec::new_with_max_length(8192)).split();

    // Drain incoming messages in the background
    let stats2 = Arc::clone(&stats);
    let _rx = tokio::spawn(async move {
        while let Some(Ok(_)) = source.next().await {
            stats2.received.fetch_add(1, Ordering::Relaxed);
        }
    });

    let nick = format!("bot_{:05}", id);
    let _ = sink.send(encode(&UserCommand::Nick(NickPayload { name: nick.clone() }))).await;
    let _ = sink.send(encode(&UserCommand::Join(JoinPayload { room }))).await;

    let deadline = Instant::now() + duration;
    let mut ticker = tokio::time::interval(interval);

    loop {
        ticker.tick().await;
        if Instant::now() >= deadline {
            break;
        }
        let msg = encode(&UserCommand::Say(SayPayload {
            text: format!("ping from {}", nick),
        }));
        if sink.send(msg).await.is_err() {
            break;
        }
        stats.sent.fetch_add(1, Ordering::Relaxed);
    }

    let _ = sink.send(encode(&UserCommand::Quit)).await;
}

// ── Entry point ───────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    #[cfg(unix)]
    {
        let limit = libc::rlimit {
            rlim_cur: 65536,
            rlim_max: 65536,
        };
        unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) };
    }

    let stats = Stats::new();
    let duration = Duration::from_secs(cli.duration);
    let interval = Duration::from_millis(cli.interval_ms);

    println!(
        "Starting {} bots → {} for {}s …",
        cli.clients, cli.server, cli.duration
    );
    let start = Instant::now();

    let mut handles = Vec::with_capacity(cli.clients);
    for i in 0..cli.clients {
        let room = format!("room-{}", i % cli.rooms);
        handles.push(tokio::spawn(run_bot(
            i,
            cli.server.clone(),
            duration,
            interval,
            room,
            Arc::clone(&stats),
        )));
        // Stagger connections slightly to avoid thundering-herd
        if i % 100 == 99 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    for h in handles {
        let _ = h.await;
    }

    let elapsed = start.elapsed().as_secs_f64();
    println!("\n═══════════════════════════════════");
    println!("  Load-test results ({:.1}s)", elapsed);
    println!("  Connected : {}", stats.connected.load(Ordering::Relaxed));
    println!("  Failed    : {}", stats.failed.load(Ordering::Relaxed));
    println!("  Msgs sent : {}", stats.sent.load(Ordering::Relaxed));
    println!("  Msgs recv : {}", stats.received.load(Ordering::Relaxed));
    println!(
        "  Throughput: {:.0} msg/s",
        stats.sent.load(Ordering::Relaxed) as f64 / elapsed
    );
    println!("═══════════════════════════════════");

    Ok(())
}
