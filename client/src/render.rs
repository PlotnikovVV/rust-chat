use std::io;

use comms::event::ServerEvent;
use crossterm::{
    execute,
    style::{Color, Print, ResetColor, SetForegroundColor},
};

/// Print a coloured `prefix` followed by plain `text` on one line.
pub fn print_colored(color: Color, prefix: &str, text: &str) {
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

/// Render a server event to the terminal.
pub fn render(event: &ServerEvent) {
    match event {
        ServerEvent::Welcome(p) => {
            print_colored(Color::Cyan, "★ SERVER", &p.motd);
            print_colored(
                Color::DarkGrey,
                "  HELP",
                "/nick <name>  /join <room>  /who  /rooms  /w <user> <msg>  /quit",
            );
        }
        ServerEvent::NickOk(p) => {
            print_colored(
                Color::Green,
                "✓ NICK",
                &format!("You are now known as {}", p.name),
            );
        }
        ServerEvent::NickErr(p) => {
            print_colored(Color::Red, "✗ NICK", &p.reason);
        }
        ServerEvent::Joined(p) => {
            print_colored(Color::Yellow, "→ ROOM", &format!("Joined #{}", p.room));
        }
        ServerEvent::RoomMsg(p) => {
            print_colored(Color::Cyan, &format!("[{}] <{}>", p.ts, p.from), &p.text);
        }
        ServerEvent::Whisper(p) => {
            print_colored(
                Color::Magenta,
                &format!("[{}] *{}*", p.ts, p.from),
                &p.text,
            );
        }
        ServerEvent::WhisperErr(p) => {
            print_colored(Color::Red, "✗ WHISPER", &p.reason);
        }
        ServerEvent::UserList(p) => {
            print_colored(
                Color::Yellow,
                &format!("# #{}", p.room),
                &format!("{} user(s): {}", p.users.len(), p.users.join(", ")),
            );
        }
        ServerEvent::RoomList(p) => {
            print_colored(Color::Yellow, "# ROOMS", "");
            for r in &p.rooms {
                print_colored(
                    Color::DarkGrey,
                    "  •",
                    &format!("#{:<20}  {} member(s)", r.name, r.members),
                );
            }
        }
        ServerEvent::ServerMsg(p) => {
            print_colored(Color::DarkGrey, "  ·", &p.text);
        }
        ServerEvent::Error(p) => {
            print_colored(Color::Red, "✗ ERROR", &p.reason);
        }
        ServerEvent::Bye => {
            print_colored(Color::Cyan, "★ SERVER", "Goodbye!");
        }
    }
}
