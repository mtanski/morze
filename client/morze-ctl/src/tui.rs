//! Interactive terminal UI dashboard for `morze-ctl`.

use std::io::{self, Stdout};
use std::time::{Duration, Instant};

use cnode::ClusterMap;
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use morze_cnode_client::CnodeClient;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table, Tabs};
use ratatui::{Frame, Terminal};

use crate::format::{format_bytes, format_device_state, format_node_state, format_protection};

const REFRESH_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tab {
    Nodes,
    Devices,
    Pools,
}

impl Tab {
    fn index(self) -> usize {
        match self {
            Tab::Nodes => 0,
            Tab::Devices => 1,
            Tab::Pools => 2,
        }
    }

    fn next(self) -> Self {
        match self {
            Tab::Nodes => Tab::Devices,
            Tab::Devices => Tab::Pools,
            Tab::Pools => Tab::Nodes,
        }
    }

    fn titles() -> Vec<&'static str> {
        vec!["Nodes", "Devices", "Pools"]
    }
}

struct AppState {
    tab: Tab,
    leader: String,
    term: u64,
    map_epoch: u64,
    node_count: usize,
    pool_count: usize,
    map: Option<ClusterMap>,
    last_error: Option<String>,
    last_refresh: Instant,
}

impl AppState {
    fn new() -> Self {
        Self {
            tab: Tab::Nodes,
            leader: "-".to_string(),
            term: 0,
            map_epoch: 0,
            node_count: 0,
            pool_count: 0,
            map: None,
            last_error: None,
            last_refresh: Instant::now() - REFRESH_INTERVAL,
        }
    }

    fn refresh(&mut self, client: &mut CnodeClient) {
        self.last_refresh = Instant::now();
        match (client.status(), client.get_map(0)) {
            (Ok(status), Ok(map)) => {
                self.leader = format!("{}", status.leader_id);
                self.term = status.term;
                self.map_epoch = status.map_epoch;
                self.node_count = status.nodes;
                self.pool_count = status.pools;
                self.map = Some(map);
                self.last_error = None;
            }
            (Err(e), _) => {
                self.last_error = Some(format!("status error: {e}"));
            }
            (_, Err(e)) => {
                self.last_error = Some(format!("map error: {e}"));
            }
        }
    }
}

struct TerminalGuard {
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

impl TerminalGuard {
    fn new() -> io::Result<Self> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        if let Err(e) = execute!(stdout, EnterAlternateScreen) {
            let _ = disable_raw_mode();
            return Err(e);
        }
        let backend = CrosstermBackend::new(stdout);
        match Terminal::new(backend) {
            Ok(terminal) => Ok(Self { terminal }),
            Err(e) => {
                let _ = execute!(io::stdout(), LeaveAlternateScreen);
                let _ = disable_raw_mode();
                Err(e)
            }
        }
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

pub(crate) fn run(client: &mut CnodeClient) -> Result<(), String> {
    let mut guard = TerminalGuard::new().map_err(|e| format!("failed to init terminal: {e}"))?;
    let mut state = AppState::new();
    state.refresh(client);

    loop {
        guard
            .terminal
            .draw(|f| render(f, &state))
            .map_err(|e| format!("draw error: {e}"))?;

        let timeout = REFRESH_INTERVAL
            .checked_sub(state.last_refresh.elapsed())
            .unwrap_or(Duration::ZERO);

        if event::poll(timeout).map_err(|e| format!("event poll error: {e}"))? {
            if let Event::Key(key) = event::read().map_err(|e| format!("event read error: {e}"))? {
                if key.kind == KeyEventKind::Press {
                    match key.code {
                        KeyCode::Char('q') => break,
                        KeyCode::Char('r') => state.refresh(client),
                        KeyCode::Tab => state.tab = state.tab.next(),
                        _ => {}
                    }
                }
            }
        }

        if state.last_refresh.elapsed() >= REFRESH_INTERVAL {
            state.refresh(client);
        }
    }

    Ok(())
}

fn render(f: &mut Frame, state: &AppState) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Min(5),
            Constraint::Length(1),
        ])
        .split(f.area());

    render_header(f, chunks[0], state);
    render_tabs(f, chunks[1], state.tab);
    match state.tab {
        Tab::Nodes => render_nodes(f, chunks[2], state),
        Tab::Devices => render_devices(f, chunks[2], state),
        Tab::Pools => render_pools(f, chunks[2], state),
    }
    render_footer(f, chunks[3], state);
}

fn render_header(f: &mut Frame, area: Rect, state: &AppState) {
    let text = Line::from(vec![
        Span::styled(
            "morze-ctl",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("  |  leader: "),
        Span::styled(&state.leader, Style::default().fg(Color::Green)),
        Span::raw(format!(
            "  |  term: {}  |  map_epoch: {}  |  nodes: {}  |  pools: {}",
            state.term, state.map_epoch, state.node_count, state.pool_count
        )),
    ]);
    let header = Paragraph::new(text).block(Block::default().borders(Borders::ALL));
    f.render_widget(header, area);
}

fn render_tabs(f: &mut Frame, area: Rect, active: Tab) {
    let titles: Vec<Line> = Tab::titles()
        .into_iter()
        .map(|t| Line::from(Span::raw(t)))
        .collect();
    let tabs = Tabs::new(titles)
        .block(Block::default().borders(Borders::ALL))
        .select(active.index())
        .highlight_style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );
    f.render_widget(tabs, area);
}

fn render_nodes(f: &mut Frame, area: Rect, state: &AppState) {
    let header = Row::new(vec!["NODE_ID", "ADDR", "STATE", "DEVICES", "DOMAIN"])
        .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD));

    let rows: Vec<Row> = state
        .map
        .as_ref()
        .map(|m| {
            m.nodes
                .values()
                .map(|n| {
                    let dom = n
                        .failure_domain
                        .0
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(",");
                    Row::new(vec![
                        Cell::from(n.node_id.to_string()),
                        Cell::from(n.addr.clone()),
                        Cell::from(format_node_state(n.state)),
                        Cell::from(n.devices.len().to_string()),
                        Cell::from(dom),
                    ])
                })
                .collect()
        })
        .unwrap_or_default();

    let widths = [
        Constraint::Length(10),
        Constraint::Length(22),
        Constraint::Length(10),
        Constraint::Length(9),
        Constraint::Min(16),
    ];
    let table = Table::new(rows, widths)
        .header(header)
        .block(Block::default().borders(Borders::ALL).title(" Nodes "));
    f.render_widget(table, area);
}

fn render_devices(f: &mut Frame, area: Rect, state: &AppState) {
    let header = Row::new(vec![
        "NODE",
        "DEVICE",
        "PORT",
        "CLASS",
        "ALLOC_UNIT",
        "SHARDS",
        "LANES",
        "USAGE",
        "STATE",
    ])
    .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD));

    let rows: Vec<Row> = state
        .map
        .as_ref()
        .map(|m| {
            m.nodes
                .values()
                .flat_map(|n| {
                    n.devices.values().map(move |d| {
                        let pct = if d.capacity_bytes > 0 {
                            (d.used_bytes as f64 / d.capacity_bytes as f64) * 100.0
                        } else {
                            0.0
                        };
                        let usage = format!(
                            "{} / {} ({:.0}%)",
                            format_bytes(d.used_bytes),
                            format_bytes(d.capacity_bytes),
                            pct
                        );
                        Row::new(vec![
                            Cell::from(n.node_id.to_string()),
                            Cell::from(d.device_id.to_string()),
                            Cell::from(d.udp_port.to_string()),
                            Cell::from(format!("{:?}", d.caps.device_class)),
                            Cell::from(format_bytes(d.caps.alloc_unit_bytes)),
                            Cell::from(d.shard_count.to_string()),
                            Cell::from(d.caps.lanes.to_string()),
                            Cell::from(usage),
                            Cell::from(format_device_state(d.state)),
                        ])
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let widths = [
        Constraint::Length(8),
        Constraint::Length(10),
        Constraint::Length(7),
        Constraint::Length(9),
        Constraint::Length(11),
        Constraint::Length(8),
        Constraint::Length(7),
        Constraint::Min(22),
        Constraint::Length(10),
    ];
    let table = Table::new(rows, widths)
        .header(header)
        .block(Block::default().borders(Borders::ALL).title(" Devices "));
    f.render_widget(table, area);
}

fn render_pools(f: &mut Frame, area: Rect, state: &AppState) {
    let header = Row::new(vec!["POOL_ID", "NAME", "PG_COUNT", "DOMAIN", "PROTECTION"])
        .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD));

    let rows: Vec<Row> = state
        .map
        .as_ref()
        .map(|m| {
            m.pools
                .values()
                .map(|p| {
                    Row::new(vec![
                        Cell::from(p.pool_id.to_string()),
                        Cell::from(p.name.clone()),
                        Cell::from(p.pg_count.to_string()),
                        Cell::from(p.policy.failure_domain_level.clone()),
                        Cell::from(format_protection(&p.policy.default_protection)),
                    ])
                })
                .collect()
        })
        .unwrap_or_default();

    let widths = [
        Constraint::Length(9),
        Constraint::Length(20),
        Constraint::Length(10),
        Constraint::Length(12),
        Constraint::Min(18),
    ];
    let table = Table::new(rows, widths)
        .header(header)
        .block(Block::default().borders(Borders::ALL).title(" Pools "));
    f.render_widget(table, area);
}

fn render_footer(f: &mut Frame, area: Rect, state: &AppState) {
    let content = if let Some(ref err) = state.last_error {
        Line::from(Span::styled(
            format!(" {err}  |  q: quit  r: refresh  Tab: switch tab"),
            Style::default().fg(Color::Red),
        ))
    } else {
        Line::from(Span::styled(
            " q: quit  |  r: refresh  |  Tab: switch tab  |  auto-refresh: 2s",
            Style::default().fg(Color::Gray),
        ))
    };
    f.render_widget(Paragraph::new(content), area);
}
