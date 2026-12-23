use std::io;
use std::time::{Duration, Instant};

use crossterm::{
    cursor::Show,
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{
        Constraint::{Length, Min},
        Layout,
    },
    style::Stylize,
    text::Line,
    widgets::{Block, Paragraph, Wrap},
    Frame, Terminal,
};

struct RestoreTerminal;

impl Drop for RestoreTerminal {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
        let _ = disable_raw_mode();
    }
}

pub fn run(mut fetch: impl FnMut() -> io::Result<String>) -> io::Result<()> {
    enable_raw_mode()?;
    let _restore = RestoreTerminal;
    execute!(io::stdout(), EnterAlternateScreen)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let mut snapshot = String::new();
    let mut paused = false;
    let mut next = Instant::now();
    loop {
        if !paused && Instant::now() >= next {
            next = Instant::now() + Duration::from_secs(1);
            snapshot = fetch()?;
        }
        terminal.draw(|frame| render(frame, &snapshot, paused))?;
        if !paused && !event::poll(next.saturating_duration_since(Instant::now()))? {
            continue;
        }
        if let Event::Key(key) = event::read()? {
            if key.kind != KeyEventKind::Press {
                continue;
            }
            match key.code {
                KeyCode::Char('q' | 'Q') => return Ok(()),
                KeyCode::Char('c' | 'C') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    return Ok(())
                }
                KeyCode::Char(' ' | 'p') => {
                    paused = !paused;
                    next = Instant::now();
                }
                _ => {}
            }
        }
    }
}

fn render(frame: &mut Frame<'_>, snapshot: &str, paused: bool) {
    let area = frame.area();
    if area.width < 24 || area.height < 8 {
        frame.render_widget(Paragraph::new("q quit | Resize window").yellow(), area);
        return;
    }
    let mut lines = snapshot.lines();
    // The build goes to the title. An old server sends no restart_safe.
    let first = lines.next().unwrap_or_default();
    let (build, safe) = first.split_at(first.find("restart_safe=").unwrap_or(first.len()));
    let summary = lines.next().unwrap_or_default();
    let traffic = lines.next().unwrap_or_default();
    let cache: Vec<_> = lines
        .by_ref()
        .take_while(|line| *line != "REQUESTS")
        .map(Line::from)
        .collect();
    let columns = lines.next().unwrap_or_default();
    let overview = Paragraph::new(vec![
        match safe.starts_with("restart_safe=yes") {
            true => Line::from(safe).green(),
            false => Line::from(safe).yellow(),
        },
        Line::from(summary).bold(),
        Line::from(traffic).green(),
    ])
    .wrap(Wrap { trim: true });
    let overview_height = [safe, summary, traffic]
        .iter()
        .map(|s| Line::from(*s).width().div_ceil(area.width as usize).max(1))
        .sum::<usize>()
        .min((area.height - 6) as usize) as u16;
    let available = area.height - overview_height - 6;
    let cache_height = if available >= 3 && !cache.is_empty() {
        (cache.len() + 2).min(available as usize) as u16
    } else {
        0
    };
    let [title, stats, report, requests, help] = Layout::vertical([
        Length(1),
        Length(overview_height),
        Length(cache_height),
        Min(4),
        Length(1),
    ])
    .areas(area);
    let state = if paused {
        " PAUSED ".black().on_yellow()
    } else {
        " LIVE ".black().on_green()
    };
    frame.render_widget(
        Line::from(vec![state.bold(), " ".into(), build.cyan().bold()]),
        title,
    );
    frame.render_widget(overview, stats);
    if cache_height > 0 {
        frame.render_widget(
            Paragraph::new(cache).block(
                Block::bordered()
                    .border_style(ratatui::style::Color::DarkGray)
                    .title(" Cache ".cyan().bold()),
            ),
            report,
        );
    }
    let status = columns
        .split_whitespace()
        .position(|s| s.eq_ignore_ascii_case("status") || s.eq_ignore_ascii_case("code"));
    let mut rows = vec![Line::from(columns).cyan().bold()];
    for row in lines.take((requests.height - 3) as usize) {
        let line = Line::from(row);
        let code = status
            .and_then(|i| row.split_whitespace().nth(i))
            .unwrap_or_default();
        rows.push(if row.split_whitespace().any(|word| word == "LIVE") {
            line.yellow().bold()
        } else if matches!(code.parse::<u16>(), Ok(400..=599)) {
            line.red()
        } else {
            line
        });
    }
    if rows.len() == 1 {
        rows.push(Line::from("Waiting for requests").dark_gray());
    }
    frame.render_widget(
        Paragraph::new(rows).block(
            Block::bordered()
                .border_style(ratatui::style::Color::DarkGray)
                .title(" Requests ".cyan().bold()),
        ),
        requests,
    );
    let action = if paused { " resume" } else { " pause" };
    frame.render_widget(
        Line::from(vec![
            "q".cyan(),
            " quit   ".into(),
            "Space".cyan(),
            action.into(),
        ]),
        help,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;

    #[test]
    fn renders_snapshot_and_small_windows() {
        let snapshot = "delta-proxy 0.2.0 (abc1234)   restart_safe=no reason=hung\nuptime 2s\nsaved 8 B\nhits 1\nmisses 0\nREQUESTS\nSTATUS  PATH\nLIVE    /active\n200     /done";
        for (width, height) in [(80, 20), (24, 8), (12, 3)] {
            let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
            terminal
                .draw(|frame| render(frame, snapshot, true))
                .unwrap();
            let text: String = terminal
                .backend()
                .buffer()
                .content()
                .iter()
                .map(|cell| cell.symbol())
                .collect();
            assert!(text.contains("q quit"));
            if width >= 24 {
                assert!(text.contains("PAUSED"));
                assert!(text.contains("LIVE    /active"));
            }
            if width == 80 {
                assert!(text.contains("PAUSED  delta-proxy 0.2.0 (abc1234)"));
                assert!(text.contains("restart_safe=no reason=hung"));
                assert!(text.contains("misses 0"));
                assert!(text.contains("200     /done"));
            }
        }
    }
}
