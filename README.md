# RustChat — High-Concurrency CLI Chat Server

A fully async, multi-room text chat system written in Rust, designed to handle
**1000+ simultaneous connections** efficiently using Tokio's async runtime.

---

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                       chat-server                         │
│                                                           │
│  TcpListener                                              │
│      │  accept()                                          │
│      ▼  tokio::spawn (one task per connection)            │
│  ┌─────────────────────────────────────────────────┐      │
│  │ Connection Task                                  │      │
│  │  ┌──────────┐    ┌──────────┐    ┌───────────┐  │      │
│  │  │ LinesCodec│   │ Relay    │    │ Write     │  │      │
│  │  │ Reader   │    │ Task     │    │ Task      │  │      │
│  │  │ (parse)  │    │(broadcast│    │(drain     │  │      │
│  │  │          │    │ → client)│    │ mpsc→sink)│  │      │
│  │  └────┬─────┘    └────▲─────┘    └─────▲─────┘  │      │
│  └───────┼──────────────╫──────────────── ╫──────┘  │      │
│          │              ║                 ║          │      │
│          ▼         ┌────╨────────────┐    ║          │      │
│     Arc<State>     │broadcast::Sender│    ║          │      │
│  ┌─────────────┐   │  per room       │    ║          │      │
│  │DashMap      │   └─────────────────┘    ║          │      │
│  │clients      │                          ║          │      │
│  │nicks        │   mpsc::unbounded ───────╝          │      │
│  │rooms        │   (outbound queue per client)        │      │
│  └─────────────┘                                      │      │
└──────────────────────────────────────────────────────────┘
```

### Key concurrency choices

| Concern | Solution |
|---|---|
| Per-connection state | One lightweight Tokio task (~8 KB) instead of OS thread |
| Client registry | `DashMap` — shard-locked hash map, no global mutex |
| Room fan-out | `tokio::sync::broadcast` channel per room |
| Outbound buffering | `mpsc::unbounded_channel` per client — writer never blocks readers |
| Framing | `tokio_util::codec::LinesCodec` — newline-delimited JSON |
| Backpressure | Broadcast receiver lag tracking — slow clients warned, not killed |

---

## Wire Protocol

All messages are **newline-terminated JSON** with a `"type"` discriminator.

### Client → Server

```jsonc
{ "type": "nick",    "name": "alice" }
{ "type": "join",    "room": "rust" }
{ "type": "say",     "text": "Hello, world!" }
{ "type": "whisper", "to": "bob", "text": "hey" }
{ "type": "who" }
{ "type": "rooms" }
{ "type": "quit" }
```

### Server → Client

```jsonc
{ "type": "welcome",    "client_id": "...", "motd": "..." }
{ "type": "nick_ok",    "name": "alice" }
{ "type": "nick_err",   "reason": "Already taken" }
{ "type": "joined",     "room": "rust" }
{ "type": "room_msg",   "room": "rust", "from": "alice", "text": "...", "ts": "14:32:01" }
{ "type": "whisper",    "from": "alice", "text": "hey", "ts": "14:32:01" }
{ "type": "user_list",  "room": "rust", "users": ["alice", "bob"] }
{ "type": "room_list",  "rooms": [{"name":"general","members":12}] }
{ "type": "server_msg", "text": "alice joined #rust" }
{ "type": "error",      "reason": "..." }
{ "type": "bye" }
```

---

## Building

Prerequisites: **Rust 1.75+** (`rustup install stable`)

```bash
# Clone / enter the project
cd rust-chat

# Build everything (debug)
cargo build

# Build release (optimised — use this for load testing)
cargo build --release
```

Binaries end up in `target/release/`:
- `chat-server`
- `chat-client`
- `loadtest`

---

## Running

### Server

```bash
# Default: listen on 0.0.0.0:9000, max 4096 clients
./target/release/chat-server

# Custom options
./target/release/chat-server --addr 0.0.0.0:7777 --max-clients 2000 --history 100

# Verbose logging
RUST_LOG=debug ./target/release/chat-server
```

### Client

```bash
# Connect with an initial nick
./target/release/chat-client --nick alice

# Connect to a remote server
./target/release/chat-client --server 10.0.0.1:9000 --nick bob
```

#### In-client commands

| Command | Action |
|---|---|
| `/nick <name>` | Change your nickname |
| `/join <room>` | Join or create a room |
| `/who` | List users in current room |
| `/rooms` | List all active rooms |
| `/w <user> <msg>` | Private message |
| `/quit` | Disconnect |
| *(anything else)* | Send to current room |

### Load test

```bash
# 1000 bots, 30 seconds, message every 2 s, spread across 10 rooms
./target/release/loadtest --clients 1000 --duration 30

# 2000 bots against a remote server
./target/release/loadtest --clients 2000 --server 10.0.0.1:9000 --duration 60
```

---

## Tuning for 1000+ connections

On Linux you may need to raise file-descriptor limits:

```bash
# Temporary (current session)
ulimit -n 65536

# Permanent (/etc/security/limits.conf)
*    soft nofile 65536
*    hard nofile 65536

# For systemd service
[Service]
LimitNOFILE=65536
```

The server itself has no artificial per-connection overhead beyond the Tokio
task and the two channels (~few KB per connection).  10 000 idle connections
consume roughly 100–200 MB of RAM.

---

## Project structure

```
rust-chat/
├── Cargo.toml          # workspace
├── server/
│   ├── Cargo.toml
│   └── src/main.rs     # chat-server
├── client/
│   ├── Cargo.toml
│   └── src/main.rs     # chat-client (TUI)
└── loadtest/
    ├── Cargo.toml
    └── src/main.rs     # load-test bot swarm
```
