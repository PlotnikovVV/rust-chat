use comms::command::{JoinPayload, NickPayload, SayPayload, UserCommand, WhisperPayload};
use crossterm::style::Color;

use crate::render::print_colored;

/// Parse a line of raw user input into a [`UserCommand`].
///
/// Returns `None` for empty lines, the `/help` command (handled locally), and
/// unrecognised slash-commands.
pub fn parse(line: &str) -> Option<UserCommand> {
    let line = line.trim();
    if line.is_empty() {
        return None;
    }

    if !line.starts_with('/') {
        return Some(UserCommand::Say(SayPayload {
            text: line.to_string(),
        }));
    }

    let mut parts = line[1..].splitn(3, ' ');
    let cmd = parts.next().unwrap_or("").to_lowercase();

    match cmd.as_str() {
        "nick" | "n" => {
            let name = parts.next().unwrap_or("").trim().to_string();
            if name.is_empty() {
                print_colored(Color::Red, "✗", "Usage: /nick <name>");
                return None;
            }
            Some(UserCommand::Nick(NickPayload { name }))
        }
        "join" | "j" => {
            let room = parts.next().unwrap_or("").trim().to_string();
            if room.is_empty() {
                print_colored(Color::Red, "✗", "Usage: /join <room>");
                return None;
            }
            Some(UserCommand::Join(JoinPayload { room }))
        }
        "w" | "whisper" | "dm" | "pm" => {
            let to = parts.next().unwrap_or("").trim().to_string();
            let text = parts.next().unwrap_or("").trim().to_string();
            if to.is_empty() || text.is_empty() {
                print_colored(Color::Red, "✗", "Usage: /w <user> <message>");
                return None;
            }
            Some(UserCommand::Whisper(WhisperPayload { to, text }))
        }
        "who" | "users" => Some(UserCommand::Who),
        "rooms" | "list" => Some(UserCommand::Rooms),
        "quit" | "q" | "exit" => Some(UserCommand::Quit),
        "help" | "h" | "?" => {
            print_help();
            None
        }
        _ => {
            print_colored(Color::Red, "✗", &format!("Unknown command: /{}", cmd));
            None
        }
    }
}

fn print_help() {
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
}
