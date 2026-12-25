use std::time::{Duration, Instant};
use tokio::sync::mpsc::{UnboundedReceiver, error::TryRecvError};

use color_eyre::Result;
use crossterm::event::{self, KeyCode};
use ratatui::backend::Backend;
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Cell, LineGauge, Padding, Paragraph, Row, Table};
use ratatui::{Frame, Terminal};
use tokio::sync::oneshot;

use super::event_log::EventLog;
use super::stats::{Throughput, format_bytes, format_duration, format_rate};
use super::summary::{ExitReason, Summary};
use super::{EVENT_LOG_CAPACITY, PeerPhase, PeerRow, ProgressEvent};

const RATE_WINDOW: Duration = Duration::from_secs(5);
const FRAME_INTERVAL: Duration = Duration::from_millis(200);
const MIN_ADDRESS_WIDTH: u16 = 23;
const STATE_WIDTH: u16 = 13;
const IN_FLIGHT_WIDTH: u16 = 10;
const RECEIVED_WIDTH: u16 = 11;
const HAS_MIN_WIDTH: u16 = 5;
const COLUMN_SPACING: u16 = 1;
const COLUMN_SPACINGS: u16 = 4 * COLUMN_SPACING;
const BLOCK_PADDING: u16 = 1;

pub struct App {
    metadata: Option<(usize, usize)>,
    total_pieces: usize,
    piece_length: u64,
    output_path: String,
    downloaded: usize,
    peers: Vec<PeerRow>,
    events: EventLog,
    throughput: Throughput,
    receives_block_updates: bool,
    started_at: Instant,
    exit_reason: Option<ExitReason>,
    attached: bool,
    stop_tx: Option<oneshot::Sender<()>>,
    progress_rx: UnboundedReceiver<ProgressEvent>,
}

impl App {
    pub fn new(progress_rx: UnboundedReceiver<ProgressEvent>, started_at: Instant) -> Self {
        Self {
            progress_rx,
            started_at,
            total_pieces: 0,
            metadata: None,
            piece_length: 0,
            output_path: String::new(),
            downloaded: 0,
            peers: Vec::new(),
            events: EventLog::new(EVENT_LOG_CAPACITY),
            throughput: Throughput::new(RATE_WINDOW, started_at),
            receives_block_updates: false,
            exit_reason: None,
            attached: false,
            stop_tx: None,
        }
    }

    pub fn new_attached(
        progress_rx: UnboundedReceiver<ProgressEvent>,
        started_at: Instant,
        stop_tx: oneshot::Sender<()>,
    ) -> Self {
        Self {
            attached: true,
            stop_tx: Some(stop_tx),
            ..Self::new(progress_rx, started_at)
        }
    }

    pub fn apply_pending_events(&mut self, now: Instant) {
        loop {
            let event = match self.progress_rx.try_recv() {
                Ok(event) => event,
                Err(TryRecvError::Disconnected) if self.attached => {
                    self.exit_reason.get_or_insert(ExitReason::Disconnected);
                    break;
                }
                Err(_) => break,
            };
            if let Some(line) = event.log_line() {
                self.events.push(line);
            }
            match event {
                ProgressEvent::MetadataProgress { received, total } => {
                    self.metadata = Some((received, total));
                }
                ProgressEvent::Started {
                    total_pieces,
                    piece_length,
                    output_path,
                    already_have,
                } => {
                    self.metadata = None;
                    self.total_pieces = total_pieces;
                    self.downloaded = already_have;
                    self.piece_length = piece_length;
                    self.output_path = output_path;
                    self.events = EventLog::new(EVENT_LOG_CAPACITY);
                }
                ProgressEvent::BytesReceived(bytes) => {
                    self.receives_block_updates = true;
                    self.throughput.record(now, bytes);
                }
                ProgressEvent::PieceDownloaded => {
                    self.downloaded += 1;
                    if !self.receives_block_updates {
                        self.throughput.record(now, self.piece_length);
                    }
                }
                ProgressEvent::Peers(peers) => self.peers = peers,
                ProgressEvent::Stopped => self.exit_reason = Some(ExitReason::Stopped),
                ProgressEvent::Completed => self.exit_reason = Some(ExitReason::Completed),
                ProgressEvent::Failed { reason } => {
                    self.exit_reason = Some(ExitReason::Failed(reason))
                }
                _ => {}
            }
        }
    }

    fn remaining_bytes(&self) -> u64 {
        self.total_pieces.saturating_sub(self.downloaded) as u64 * self.piece_length
    }

    fn handle_key(&mut self, key: event::KeyEvent) {
        match key.code {
            KeyCode::Esc if !self.attached || self.stop_tx.is_some() => self.quit(),
            KeyCode::Char('s' | 'S') if (key.modifiers - event::KeyModifiers::SHIFT).is_empty() => {
                if let Some(stop) = self.stop_tx.take() {
                    let _ = stop.send(());
                }
            }
            _ => {}
        }
    }

    pub fn quit(&mut self) {
        self.exit_reason = Some(if self.attached {
            ExitReason::Detached
        } else {
            ExitReason::Quit
        });
    }

    pub fn summary(&self, now: Instant) -> Summary {
        Summary {
            reason: self.exit_reason.clone().unwrap_or(ExitReason::Quit),
            downloaded_pieces: self.downloaded,
            total_pieces: self.total_pieces,
            bytes: self.throughput.total_bytes(),
            elapsed: now.saturating_duration_since(self.started_at),
            output_path: self.output_path.clone(),
        }
    }

    pub fn run<B: Backend>(&mut self, terminal: &mut Terminal<B>) -> Result<Summary>
    where
        B::Error: Send + Sync + 'static,
    {
        while self.exit_reason.is_none() {
            let now = Instant::now();

            terminal.draw(|frame| render(frame, self, now))?;

            if event::poll(FRAME_INTERVAL)?
                && let event::Event::Key(key) = event::read()?
                && key.is_press()
            {
                self.handle_key(key);
            }

            self.apply_pending_events(Instant::now());
        }

        Ok(self.summary(Instant::now()))
    }
}

pub fn render(frame: &mut Frame, app: &App, now: Instant) {
    let outer = Block::bordered()
        .border_style(Style::default().fg(Color::DarkGray))
        .title(Line::from(format!(" 🦀 {} ", crate::cli::APP_NAME).bold()).centered())
        .title_bottom(
            Line::from(
                if app.stop_tx.is_some() {
                    " S to stop · Esc to detach "
                } else if app.attached {
                    " Stopping… "
                } else {
                    " Esc to quit "
                }
                .dim(),
            )
            .centered(),
        );
    let inner = outer.inner(frame.area());

    frame.render_widget(outer, frame.area());

    let [gauge_area, stats_area, peers_area, events_area] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(3),
        Constraint::Max(10),
    ])
    .spacing(1)
    .areas(inner);

    if app.total_pieces == 0 {
        frame.render_widget(Paragraph::new("Resolving metadata"), gauge_area);
        if let Some((received, total)) = app.metadata {
            let received = format_bytes(received as u64);
            let total = format_bytes(total as u64);
            frame.render_widget(
                Paragraph::new(format!("Metadata received {received} / {total}")),
                stats_area,
            );
        }
    } else {
        frame.render_widget(piece_gauge(app), gauge_area);
        frame.render_widget(transfer_stats(app, now), stats_area);
    }
    frame.render_widget(peer_table(app, peers_area.width), peers_area);
    frame.render_widget(event_log(app), events_area);
}

fn piece_gauge(app: &App) -> LineGauge<'_> {
    let ratio = if app.total_pieces > 0 {
        app.downloaded as f64 / app.total_pieces as f64
    } else {
        0.0
    };

    LineGauge::default()
        .filled_style(Style::default().fg(Color::Green))
        .unfilled_style(Style::default().fg(Color::DarkGray))
        .label(format!("{}/{}", app.downloaded, app.total_pieces))
        .ratio(ratio.clamp(0.0, 1.0))
}

fn transfer_stats(app: &App, now: Instant) -> Paragraph<'_> {
    let live_peers = app.peers.iter().filter(|peer| peer.phase.is_live()).count();
    let unchoked = app
        .peers
        .iter()
        .filter(|peer| peer.phase.is_live() && peer.phase != PeerPhase::Choked)
        .count();

    Paragraph::new(Line::from(vec![
        Span::styled(
            format_rate(app.throughput.bytes_per_sec(now)),
            Style::default().fg(Color::Cyan),
        ),
        Span::raw("   ETA "),
        Span::styled(
            format_duration(app.throughput.eta(now, app.remaining_bytes())),
            Style::default().fg(Color::Cyan),
        ),
        Span::raw("   "),
        Span::styled(
            format!("{live_peers} peers"),
            Style::default().fg(Color::Cyan),
        ),
        Span::styled(format!(" ({unchoked} unchoked)"), Style::default().dim()),
        Span::raw("   "),
        Span::styled(
            format_bytes(app.throughput.total_bytes()),
            Style::default().dim(),
        ),
    ]))
}

fn phase_style(phase: PeerPhase) -> Style {
    match phase {
        PeerPhase::Downloading => Style::default().fg(Color::Green),
        PeerPhase::Idle => Style::default().fg(Color::DarkGray),
        PeerPhase::Choked => Style::default().fg(Color::Red),
        PeerPhase::Handshaking => Style::default().fg(Color::Yellow),
        PeerPhase::Connecting => Style::default().fg(Color::Blue),
        PeerPhase::Failed => Style::default().dim(),
    }
}

fn address_column_width<'a>(addresses: impl Iterator<Item = &'a str>, table_width: u16) -> u16 {
    let longest = addresses
        .map(|address| address.chars().count())
        .max()
        .unwrap_or_default();
    let other_columns: u16 = STATE_WIDTH + IN_FLIGHT_WIDTH + RECEIVED_WIDTH + HAS_MIN_WIDTH;
    let limit = table_width
        .saturating_sub(BLOCK_PADDING + COLUMN_SPACINGS + other_columns)
        .max(MIN_ADDRESS_WIDTH);

    u16::try_from(longest)
        .unwrap_or(u16::MAX)
        .clamp(MIN_ADDRESS_WIDTH, limit)
}

fn elide_middle(address: &str, width: usize) -> String {
    let length = address.chars().count();
    if length <= width {
        return address.to_string();
    }

    let kept = width.saturating_sub(1);
    let tail = kept / 2;
    let head = address.chars().take(kept - tail);

    head.chain(['…'])
        .chain(address.chars().skip(length - tail))
        .collect()
}

fn peer_table(app: &App, width: u16) -> Table<'_> {
    let address_width = address_column_width(app.peers.iter().map(|peer| peer.ip.as_str()), width);
    let rows = app.peers.iter().map(move |peer| {
        let dash = || "-".to_string();

        Row::new(vec![
            Cell::from(elide_middle(&peer.ip, usize::from(address_width))),
            Cell::from(peer.phase.label()).style(phase_style(peer.phase)),
            Cell::from(peer.in_flight.map_or_else(dash, |index| index.to_string())),
            Cell::from(peer.in_flight_bytes.map_or_else(dash, format_bytes)),
            Cell::from(match peer.phase.is_live() {
                true => peer.available_pieces.to_string(),
                false => dash(),
            }),
        ])
    });

    Table::new(
        rows,
        [
            Constraint::Length(address_width),
            Constraint::Length(STATE_WIDTH),
            Constraint::Length(IN_FLIGHT_WIDTH),
            Constraint::Length(RECEIVED_WIDTH),
            Constraint::Min(HAS_MIN_WIDTH),
        ],
    )
    .column_spacing(COLUMN_SPACING)
    .header(
        Row::new(vec!["PEER", "STATE", "IN FLIGHT", "RECEIVED", "HAS"]).style(
            Style::default()
                .fg(Color::DarkGray)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(
        Block::default()
            .title(Line::from(vec![
                format!("Connections ({})", app.peers.len()).bold(),
                Span::styled(connection_tally(app), Style::default().dim()),
            ]))
            .padding(Padding::left(BLOCK_PADDING)),
    )
}

fn connection_tally(app: &App) -> String {
    let count = |predicate: fn(&PeerPhase) -> bool| {
        app.peers
            .iter()
            .filter(|peer| predicate(&peer.phase))
            .count()
    };

    format!(
        "   {} live · {} pending · {} failed",
        count(PeerPhase::is_live),
        count(PeerPhase::is_pending),
        count(|phase| *phase == PeerPhase::Failed),
    )
}

fn event_log(app: &App) -> Paragraph<'_> {
    let lines = app
        .events
        .entries()
        .rev()
        .map(|entry| Line::from(Span::styled(entry, Style::default().fg(Color::Yellow))))
        .collect::<Vec<_>>();

    Paragraph::new(lines).block(
        Block::default()
            .title(Line::from("Events".bold()))
            .padding(Padding::left(1)),
    )
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

    use super::*;

    #[test]
    fn started_with_prior_pieces_shows_them_as_downloaded() {
        let (mut app, _, start) = app_with_events(vec![ProgressEvent::Started {
            total_pieces: 10,
            piece_length: 4,
            output_path: "x".into(),
            already_have: 4,
        }]);
        app.apply_pending_events(start);
        assert_eq!(app.summary(start).downloaded_pieces, 4);
        assert_eq!(app.summary(start).bytes, 0);
    }

    const PIECE_LENGTH: u64 = 262_144;

    fn app_with_events(
        events: Vec<ProgressEvent>,
    ) -> (App, UnboundedSender<ProgressEvent>, Instant) {
        let (tx, rx) = unbounded_channel();
        let start = Instant::now();

        for event in events {
            tx.send(event).unwrap();
        }

        (App::new(rx, start), tx, start)
    }

    #[test]
    fn a_closed_stream_without_completion_reads_as_disconnected() {
        let (tx, rx) = unbounded_channel();
        let mut app = App::new_attached(rx, Instant::now(), oneshot::channel().0);
        tx.send(started()).unwrap();
        drop(tx);
        app.apply_pending_events(Instant::now());
        let summary = app.summary(Instant::now());
        assert_eq!(summary.reason, ExitReason::Disconnected);
        assert!(
            summary
                .lines()
                .iter()
                .any(|line| line.contains("no longer running"))
        );
    }

    #[test]
    fn a_closed_stream_keeps_the_completion_reason() {
        let (tx, rx) = unbounded_channel();
        let mut app = App::new_attached(rx, Instant::now(), oneshot::channel().0);
        tx.send(started()).unwrap();
        tx.send(ProgressEvent::Completed).unwrap();
        drop(tx);
        app.apply_pending_events(Instant::now());
        assert_eq!(app.summary(Instant::now()).reason, ExitReason::Completed);
    }

    #[test]
    fn attached_stop_waits_for_confirmation() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let (stop, mut request) = oneshot::channel();
        let mut app = App::new_attached(rx, Instant::now(), stop);
        app.handle_key(KeyCode::Char('s').into());
        request.try_recv().unwrap();
        assert!(app.exit_reason.is_none());
        tx.send(ProgressEvent::Stopped).unwrap();
        app.apply_pending_events(Instant::now());
        assert_eq!(app.exit_reason, Some(ExitReason::Stopped));
    }

    #[test]
    fn quitting_an_attached_app_detaches() {
        let (_tx, rx) = unbounded_channel();
        let mut app = App::new_attached(rx, Instant::now(), oneshot::channel().0);
        app.quit();
        assert_eq!(app.summary(Instant::now()).reason, ExitReason::Detached);
    }

    fn started() -> ProgressEvent {
        ProgressEvent::Started {
            total_pieces: 100,
            already_have: 0,
            piece_length: PIECE_LENGTH,
            output_path: "debian.iso".to_string(),
        }
    }

    #[test]
    fn drains_every_queued_event_in_a_single_pass() {
        let (mut app, _tx, start) = app_with_events(vec![
            started(),
            ProgressEvent::PieceDownloaded,
            ProgressEvent::PieceDownloaded,
            ProgressEvent::PieceDownloaded,
        ]);

        app.apply_pending_events(start);

        assert_eq!(app.downloaded, 3);
        assert_eq!(app.total_pieces, 100);
    }

    #[test]
    fn incoming_blocks_update_speed_before_verification_without_double_counting() {
        let (mut app, tx, start) = app_with_events(vec![started()]);
        tx.send(ProgressEvent::BytesReceived(16384)).unwrap();
        app.apply_pending_events(start);
        let now = start + Duration::from_secs(1);
        assert_eq!(app.summary(now).downloaded_pieces, 0);
        assert_eq!(app.summary(now).bytes, 16384);
        assert!(rendered_text(&app, now, 100, 30).contains("16.0 KiB/s"));
        tx.send(ProgressEvent::BytesReceived(13)).unwrap();
        tx.send(ProgressEvent::PieceDownloaded).unwrap();
        app.apply_pending_events(now);
        assert_eq!(app.summary(now).downloaded_pieces, 1);
        assert_eq!(app.summary(now).bytes, 16397);
    }

    #[test]
    fn shows_the_data_received_for_each_piece_in_flight() {
        let row = PeerRow {
            in_flight: Some(23),
            in_flight_bytes: Some(131072),
            ..peer("127.0.0.1", PeerPhase::Downloading)
        };
        let (app, now) = app_showing(vec![row]);
        let text = rendered_text(&app, now, 100, 30);
        let row = text
            .lines()
            .find(|line| line.contains("127.0.0.1"))
            .unwrap();
        assert!(row.contains("23") && row.contains("128.0 KiB"), "{row}");
    }

    #[test]
    fn older_downloads_without_block_updates_still_report_a_rate() {
        let (mut app, _tx, start) =
            app_with_events(vec![started(), ProgressEvent::PieceDownloaded]);

        app.apply_pending_events(start);

        let rate = app
            .throughput
            .bytes_per_sec(start + Duration::from_secs(1))
            .unwrap();

        assert!((rate - PIECE_LENGTH as f64).abs() < 1.0, "got {rate}");
    }

    #[test]
    fn surfaces_hash_mismatches_in_the_event_log() {
        let (mut app, _tx, start) =
            app_with_events(vec![started(), ProgressEvent::HashMismatch { index: 42 }]);

        app.apply_pending_events(start);

        let log = app.events.entries().collect::<Vec<_>>().join("\n");

        assert!(log.contains("42"), "{log}");
        assert!(log.to_lowercase().contains("hash"), "{log}");
    }

    #[test]
    fn surfaces_end_game_entry_in_the_event_log() {
        let (mut app, _tx, start) = app_with_events(vec![started(), ProgressEvent::EndGame]);

        app.apply_pending_events(start);

        let log = app.events.entries().collect::<Vec<_>>().join("\n");

        assert!(log.to_lowercase().contains("end game"), "{log}");
    }

    #[test]
    fn replaces_the_peer_table_with_the_latest_snapshot() {
        let peer = PeerRow {
            ip: "10.0.0.1".to_string(),
            phase: PeerPhase::Downloading,
            available_pieces: 12,
            in_flight: Some(7),
            in_flight_bytes: None,
        };
        let (mut app, _tx, start) =
            app_with_events(vec![started(), ProgressEvent::Peers(vec![peer.clone()])]);

        app.apply_pending_events(start);

        assert_eq!(app.peers, vec![peer]);
    }

    #[test]
    fn a_completed_download_exits_for_a_different_reason_than_a_quit() {
        let (mut app, _tx, start) = app_with_events(vec![started(), ProgressEvent::Completed]);

        app.apply_pending_events(start);

        assert_eq!(app.exit_reason, Some(ExitReason::Completed));
    }

    #[test]
    fn quitting_mid_download_does_not_report_completion() {
        let (mut app, _tx, start) = app_with_events(vec![started()]);

        app.apply_pending_events(start);
        app.quit();

        assert_eq!(app.exit_reason, Some(ExitReason::Quit));
    }

    #[test]
    fn a_failed_event_ends_the_app_with_the_reason() {
        let (tx, rx) = unbounded_channel();
        let mut app = App::new(rx, Instant::now());
        tx.send(ProgressEvent::Failed {
            reason: "tracker refused".into(),
        })
        .unwrap();

        app.apply_pending_events(Instant::now());

        assert_eq!(
            app.exit_reason,
            Some(ExitReason::Failed("tracker refused".to_string()))
        );
        assert!(
            app.summary(Instant::now())
                .lines()
                .iter()
                .any(|line| line.contains("tracker refused"))
        );
    }

    fn rendered_text(app: &App, now: Instant, width: u16, height: u16) -> String {
        use ratatui::Terminal;
        use ratatui::backend::TestBackend;

        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal.draw(|frame| render(frame, app, now)).unwrap();

        let buffer = terminal.backend().buffer();

        (0..buffer.area.height)
            .map(|y| {
                (0..buffer.area.width)
                    .filter_map(|x| buffer.cell((x, y)).map(ratatui::buffer::Cell::symbol))
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn populated_app() -> (App, Instant) {
        let peers = vec![
            PeerRow {
                ip: "10.0.0.1".to_string(),
                phase: PeerPhase::Downloading,
                available_pieces: 12,
                in_flight: Some(7),
                in_flight_bytes: None,
            },
            PeerRow {
                ip: "10.0.0.2".to_string(),
                phase: PeerPhase::Choked,
                available_pieces: 90,
                in_flight: None,
                in_flight_bytes: None,
            },
        ];
        let (mut app, _tx, start) = app_with_events(vec![
            started(),
            ProgressEvent::PieceDownloaded,
            ProgressEvent::Peers(peers),
            ProgressEvent::HashMismatch { index: 42 },
            ProgressEvent::EndGame,
        ]);

        app.apply_pending_events(start);

        (app, start + Duration::from_secs(1))
    }

    #[test]
    fn draws_piece_progress_and_transfer_rate() {
        let (app, now) = populated_app();

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("1/100"), "{text}");
        assert!(text.contains("256.0 KiB/s"), "{text}");
    }

    #[test]
    fn draws_a_row_for_every_connected_peer() {
        let (app, now) = populated_app();

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("10.0.0.1"), "{text}");
        assert!(text.contains("10.0.0.2"), "{text}");
    }

    fn row_containing(ip: &str) -> String {
        let (app, now) = app_showing(vec![peer(ip, PeerPhase::Handshaking)]);
        let text = rendered_text(&app, now, 80, 30);
        let tail = &ip[ip.len() - 6..];

        assert!(text.contains("HAS"), "{text}");
        text.lines()
            .find(|line| line.contains(tail))
            .unwrap_or_else(|| panic!("{text}"))
            .to_string()
    }

    #[test]
    fn a_long_ipv6_address_keeps_its_port_and_state_visible() {
        let row = row_containing("[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413");

        assert!(row.contains("[2001:db8:85"), "{row}");
        assert!(row.contains("]:51413"), "{row}");
        assert!(row.contains(PeerPhase::Handshaking.label()), "{row}");
    }

    #[test]
    fn an_ipv4_row_at_eighty_columns_keeps_its_layout() {
        assert_eq!(
            row_containing("203.180.113.254:51413"),
            "│ 203.180.113.254:51413   handshaking   -          -           -               │"
        );
    }

    #[test]
    fn a_long_address_loses_its_middle_and_keeps_its_port() {
        let address = "[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413";

        assert_eq!(elide_middle(address, 24), "[2001:db8:85…7348]:51413");
        assert_eq!(elide_middle(address, 23).chars().count(), 23);
        assert!(elide_middle(address, 23).ends_with("]:51413"));
        assert_eq!(elide_middle(address, address.len()), address);
    }

    #[test]
    fn the_address_column_grows_only_as_far_as_the_table_allows() {
        let long = "[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413";
        let width = |address, table| address_column_width([address].into_iter(), table);

        assert_eq!(width("10.0.0.1:6881", 78), 23);
        assert_eq!(width(long, 78), 34);
        assert_eq!(width(long, 120), 44);
        assert_eq!(width(long, 10), 23);
    }

    #[test]
    fn draws_the_event_log() {
        let (app, now) = populated_app();

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("42"), "{text}");
        assert!(text.to_lowercase().contains("end game"), "{text}");
    }

    #[test]
    fn draws_the_connected_peer_count() {
        let (app, now) = populated_app();

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("2"), "{text}");
        assert!(text.to_lowercase().contains("peer"), "{text}");
    }

    #[test]
    fn names_the_peer_count_on_the_connections_block_so_it_survives_clipping() {
        let (app, now) = populated_app();

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("Connections (2)"), "{text}");
    }

    fn peer(ip: &str, phase: PeerPhase) -> PeerRow {
        PeerRow {
            ip: ip.to_string(),
            phase,
            available_pieces: 0,
            in_flight: None,
            in_flight_bytes: None,
        }
    }

    fn app_showing(peers: Vec<PeerRow>) -> (App, Instant) {
        let (mut app, _tx, start) = app_with_events(vec![started(), ProgressEvent::Peers(peers)]);

        app.apply_pending_events(start);

        (app, start)
    }

    #[test]
    fn draws_peers_that_have_not_finished_connecting_yet() {
        let (app, now) = app_showing(vec![
            peer("10.0.0.1", PeerPhase::Connecting),
            peer("10.0.0.2", PeerPhase::Handshaking),
        ]);

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("10.0.0.1"), "{text}");
        assert!(text.contains("connecting"), "{text}");
        assert!(text.contains("handshaking"), "{text}");
    }

    #[test]
    fn draws_peers_that_failed_to_connect() {
        let (app, now) = app_showing(vec![peer("10.0.0.9", PeerPhase::Failed)]);

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("10.0.0.9"), "{text}");
        assert!(text.contains("failed"), "{text}");
    }

    #[test]
    fn tallies_live_pending_and_failed_peers_separately() {
        let (app, now) = app_showing(vec![
            peer("10.0.0.1", PeerPhase::Downloading),
            peer("10.0.0.2", PeerPhase::Idle),
            peer("10.0.0.3", PeerPhase::Connecting),
            peer("10.0.0.4", PeerPhase::Handshaking),
            peer("10.0.0.5", PeerPhase::Connecting),
            peer("10.0.0.6", PeerPhase::Failed),
        ]);

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("2 live"), "{text}");
        assert!(text.contains("3 pending"), "{text}");
        assert!(text.contains("1 failed"), "{text}");
    }

    #[test]
    fn counts_only_live_peers_in_the_transfer_line() {
        let (app, now) = app_showing(vec![
            peer("10.0.0.1", PeerPhase::Downloading),
            peer("10.0.0.2", PeerPhase::Choked),
            peer("10.0.0.3", PeerPhase::Connecting),
            peer("10.0.0.4", PeerPhase::Failed),
        ]);

        let text = rendered_text(&app, now, 100, 30);

        assert!(text.contains("2 peers"), "{text}");
        assert!(text.contains("(1 unchoked)"), "{text}");
    }

    #[test]
    fn a_pending_peer_shows_no_piece_count() {
        let (app, now) = app_showing(vec![PeerRow {
            ip: "10.0.0.1".to_string(),
            phase: PeerPhase::Connecting,
            available_pieces: 0,
            in_flight: None,
            in_flight_bytes: None,
        }]);

        let text = rendered_text(&app, now, 100, 30);
        let row = text
            .lines()
            .find(|line| line.contains("10.0.0.1"))
            .expect("peer row");

        assert!(row.contains('-'), "{row}");
    }

    #[test]
    fn logs_the_tracker_handshake_before_any_peer_is_known() {
        let (mut app, _tx, start) = app_with_events(vec![
            started(),
            ProgressEvent::TrackerQuery,
            ProgressEvent::TrackerPeers { count: 47 },
        ]);

        app.apply_pending_events(start);

        let log = app.events.entries().collect::<Vec<_>>().join("\n");

        assert!(log.contains("tracker"), "{log}");
        assert!(log.contains("47 peers"), "{log}");
    }

    #[test]
    fn survives_a_terminal_too_small_to_hold_the_layout() {
        let (app, now) = populated_app();

        rendered_text(&app, now, 20, 4);
    }

    #[test]
    fn draws_before_the_torrent_metadata_arrives() {
        let (tx, rx) = unbounded_channel();
        let start = Instant::now();
        drop(tx);

        rendered_text(&App::new(rx, start), start, 80, 24);
    }

    #[test]
    fn summarises_the_run_from_the_events_it_received() {
        let (mut app, _tx, start) = app_with_events(vec![
            started(),
            ProgressEvent::PieceDownloaded,
            ProgressEvent::PieceDownloaded,
        ]);

        app.apply_pending_events(start);
        app.quit();

        let summary = app.summary(start + Duration::from_secs(4));

        assert_eq!(summary.reason, ExitReason::Quit);
        assert_eq!(summary.downloaded_pieces, 2);
        assert_eq!(summary.total_pieces, 100);
        assert_eq!(summary.bytes, 2 * PIECE_LENGTH);
        assert_eq!(summary.elapsed.as_secs(), 4);
        assert_eq!(summary.output_path, "debian.iso");
    }
}
