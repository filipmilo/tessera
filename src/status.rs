use std::cmp::Ordering;
use std::collections::HashMap;
use std::fs;
use std::iter;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::display::visible_text;
use crate::protocol::bitfield::Bitfield;
use crate::protocol::state::{self, STATE_VERSION, StatePaths, Status, TorrentState};
use crate::tui::stats::format_rate;

const STALE_AFTER: Duration = Duration::from_secs(15);
const HEADERS: [&str; 5] = ["NAME", "PROGRESS", "RATE", "PEERS", "STATUS"];
const RATE_WIDTH: usize = 12;
const PEERS_WIDTH: usize = 5;
const COLUMN_GAP: &str = "  ";
const NOT_APPLICABLE: &str = "-";
const UNKNOWN_PROGRESS: &str = "?";

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Shown {
    Resolving,
    Downloading,
    Interrupted,
    Stopped,
    Seeding,
    Completed,
    Failed,
}

impl Shown {
    pub fn is_active(self) -> bool {
        matches!(self, Self::Resolving | Self::Downloading | Self::Seeding)
    }

    fn label(self) -> &'static str {
        match self {
            Shown::Resolving => "resolving metadata",
            Shown::Downloading => "downloading",
            Shown::Interrupted => "interrupted",
            Shown::Stopped => "stopped",
            Shown::Seeding => "seeding",
            Shown::Completed => "completed",
            Shown::Failed => "failed",
        }
    }
}

pub fn load_all(state_dir: &Path) -> Vec<TorrentState> {
    let mut by_hash = HashMap::<_, StatusFiles>::new();
    for candidate in fs::read_dir(state_dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter_map(|path| {
            let is_resolution = match path.extension()?.to_str()? {
                "resolve" => true,
                "json" => false,
                _ => return None,
            };
            load_or_warn(path, is_resolution)
        })
    {
        by_hash
            .entry(candidate.state.info_hash.clone())
            .or_default()
            .insert(candidate);
    }
    let now = SystemTime::now();
    let mut states = by_hash
        .into_values()
        .filter_map(|files| files.latest(now))
        .collect::<Vec<_>>();
    states.sort_by(|left, right| {
        left.name
            .cmp(&right.name)
            .then_with(|| left.info_hash.cmp(&right.info_hash))
    });
    states
}

pub fn load_latest(paths: &StatePaths) -> Result<Option<TorrentState>, String> {
    let load = |path, is_resolution| {
        StatusFile::load(path, is_resolution)
            .map(|file| file.filter(|file| file.state.version == STATE_VERSION))
    };
    let resolution = load(&paths.resolution, true)?;
    let checkpoint = load(&paths.json, false);
    let checkpoint = match &resolution {
        Some(resolution) => checkpoint
            .ok()
            .flatten()
            .filter(|file| file.state.info_hash == resolution.state.info_hash),
        None => checkpoint?,
    };
    Ok(StatusFiles {
        checkpoint,
        resolution,
    }
    .latest(SystemTime::now()))
}

#[derive(Default)]
struct StatusFiles {
    checkpoint: Option<StatusFile>,
    resolution: Option<StatusFile>,
}

impl StatusFiles {
    fn insert(&mut self, candidate: StatusFile) {
        let slot = if candidate.is_resolution {
            &mut self.resolution
        } else {
            &mut self.checkpoint
        };
        if slot
            .as_ref()
            .is_none_or(|previous| candidate.supersedes(previous))
        {
            *slot = Some(candidate);
        }
    }

    fn latest(self, now: SystemTime) -> Option<TorrentState> {
        match (self.checkpoint, self.resolution) {
            (Some(checkpoint), Some(resolution)) if checkpoint.supersedes(&resolution) => {
                Some(checkpoint.state)
            }
            (Some(checkpoint), Some(resolution)) if !shown(&resolution.state, now).is_active() => {
                let status = if checkpoint.state.status == Status::Completed
                    && !checkpoint.pending_recheck
                {
                    Status::Completed
                } else {
                    resolution.state.status
                };
                Some(TorrentState {
                    status,
                    updated_at: resolution.state.updated_at,
                    pid: resolution.state.pid,
                    download_rate: None,
                    peers_live: None,
                    upload_rate: None,
                    seeding: false,
                    verified_at: checkpoint
                        .state
                        .verified_at
                        .clone()
                        .filter(|_| status == Status::Completed),
                    error: resolution.state.error,
                    ..checkpoint.state
                })
            }
            (_, Some(resolution)) => Some(resolution.state),
            (checkpoint, None) => checkpoint.map(|file| file.state),
        }
    }
}

struct StatusFile {
    state: TorrentState,
    modified: Option<SystemTime>,
    is_resolution: bool,
    pending_recheck: bool,
}

impl StatusFile {
    fn load(path: &Path, is_resolution: bool) -> Result<Option<Self>, String> {
        state::load_with_modified(path).map(|file| {
            file.map(|(state, modified)| Self {
                state,
                modified,
                is_resolution,
                pending_recheck: !is_resolution && path.with_extension("recheck").exists(),
            })
        })
    }

    fn supersedes(&self, other: &Self) -> bool {
        let updated = humantime::parse_rfc3339(&self.state.updated_at)
            .ok()
            .zip(humantime::parse_rfc3339(&other.state.updated_at).ok())
            .map(|(left, right)| left.cmp(&right));
        updated
            .filter(|ordering| !ordering.is_eq())
            .or_else(|| {
                self.modified
                    .zip(other.modified)
                    .map(|(left, right)| left.cmp(&right))
            })
            .unwrap_or(Ordering::Equal)
            .then_with(|| self.is_resolution.cmp(&other.is_resolution))
            .is_gt()
    }
}

fn load_or_warn(path: PathBuf, is_resolution: bool) -> Option<StatusFile> {
    StatusFile::load(&path, is_resolution)
        .and_then(|loaded| match loaded {
            Some(file) if file.state.version != STATE_VERSION => Err(format!(
                "unsupported state version {} in {}",
                file.state.version,
                path.display()
            )),
            _ => Ok(loaded),
        })
        .map_err(|message| eprintln!("warning: skipping {message}"))
        .ok()
        .flatten()
}

pub fn matches(state: &TorrentState, query: &str) -> bool {
    let lowered = query.to_lowercase();
    state.name.to_lowercase().contains(&lowered) || state.info_hash.starts_with(&lowered)
}

pub fn shown(state: &TorrentState, now: SystemTime) -> Shown {
    match state.status {
        Status::Resolving if is_fresh(&state.updated_at, now) => Shown::Resolving,
        Status::Downloading if is_fresh(&state.updated_at, now) => Shown::Downloading,
        Status::Resolving | Status::Downloading => Shown::Interrupted,
        Status::Stopped => Shown::Stopped,
        Status::Completed if state.seeding && is_fresh(&state.updated_at, now) => Shown::Seeding,
        Status::Completed => Shown::Completed,
        Status::Failed => Shown::Failed,
    }
}

fn is_fresh(updated_at: &str, now: SystemTime) -> bool {
    humantime::parse_rfc3339(updated_at).is_ok_and(|updated| {
        now.duration_since(updated)
            .map(|age| age <= STALE_AFTER)
            .unwrap_or(true)
    })
}

pub fn render_table(states: &[TorrentState], now: SystemTime) -> String {
    let header = HEADERS.map(String::from);
    let rows: Vec<[String; 5]> = states.iter().map(|state| row_cells(state, now)).collect();
    let widths = [
        column_width(&header, &rows, 0),
        column_width(&header, &rows, 1),
        RATE_WIDTH,
        PEERS_WIDTH,
    ];
    iter::once(&header)
        .chain(&rows)
        .map(|cells| format_row(cells, &widths))
        .collect()
}

fn column_width(header: &[String; 5], rows: &[[String; 5]], column: usize) -> usize {
    iter::once(header)
        .chain(rows)
        .map(|cells| cells[column].chars().count())
        .max()
        .unwrap_or_default()
}

fn format_row(cells: &[String; 5], widths: &[usize; 4]) -> String {
    let padded = cells
        .iter()
        .zip(widths)
        .map(|(cell, width)| format!("{cell:<width$}"));
    let line = padded
        .chain(iter::once(cells[4].clone()))
        .collect::<Vec<_>>()
        .join(COLUMN_GAP);
    format!("{line}\n")
}

fn row_cells(state: &TorrentState, now: SystemTime) -> [String; 5] {
    let shown = shown(state, now);
    let is_live = matches!(shown, Shown::Downloading | Shown::Seeding);
    let rate = if shown == Shown::Seeding {
        state.upload_rate
    } else {
        state.download_rate
    };
    [
        visible_text(&state.name),
        progress_cell(state),
        live_cell(is_live, || format_rate(rate.map(|rate| rate as f64))),
        live_cell(is_live, || {
            state
                .peers_live
                .map_or_else(|| NOT_APPLICABLE.to_string(), |peers| peers.to_string())
        }),
        state.error.as_ref().map_or_else(
            || shown.label().to_string(),
            |error| format!("{} — {}", shown.label(), visible_text(error)),
        ),
    ]
}

fn live_cell(is_live: bool, render: impl FnOnce() -> String) -> String {
    if is_live {
        render()
    } else {
        NOT_APPLICABLE.to_string()
    }
}

fn progress_cell(state: &TorrentState) -> String {
    if state.piece_count == 0 {
        return UNKNOWN_PROGRESS.into();
    }
    let have = Bitfield::from_hex(&state.have, state.piece_count)
        .map(|bitfield| bitfield.count())
        .ok();
    let percentage = have.map_or_else(
        || UNKNOWN_PROGRESS.to_string(),
        |have| format!("{:.1}%", percentage(have, state.piece_count)),
    );
    let count = have.map_or_else(|| UNKNOWN_PROGRESS.to_string(), |have| have.to_string());
    format!("{percentage}  {count}/{}", state.piece_count)
}

fn percentage(have: usize, total: usize) -> f64 {
    if total == 0 {
        0.0
    } else {
        have as f64 * 100.0 / total as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::bitfield::Bitfield;
    use crate::protocol::state::{STATE_VERSION, StatePaths, save_atomic};
    use std::fs::{File, FileTimes};
    use std::path::PathBuf;
    use std::time::UNIX_EPOCH;

    fn now() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_800_000_000)
    }

    fn state_named(name: &str, hash: &str) -> TorrentState {
        TorrentState {
            version: STATE_VERSION,
            info_hash: hash.to_string(),
            name: name.to_string(),
            destination: PathBuf::from("/tmp/downloads"),
            total_length: 1_000_000,
            piece_length: 262_144,
            piece_count: 4,
            have: Bitfield::new(4).to_hex(),
            status: Status::Downloading,
            updated_at: humantime::format_rfc3339_seconds(now()).to_string(),
            download_rate: None,
            peers_live: None,
            upload_rate: None,
            seeding: false,
            pid: None,
            output_id: None,
            error: None,
            verified_at: None,
        }
    }

    fn state_updated_secs_ago(secs: u64) -> TorrentState {
        TorrentState {
            updated_at: humantime::format_rfc3339_seconds(now() - Duration::from_secs(secs))
                .to_string(),
            ..state_named("debian.iso", "ab01")
        }
    }

    fn state_with_pieces(have: usize, total: usize) -> TorrentState {
        let mut bitfield = Bitfield::new(total);
        (0..have).for_each(|index| bitfield.set_downloaded(index));
        TorrentState {
            piece_count: total,
            have: bitfield.to_hex(),
            ..state_named("debian.iso", "ab01")
        }
    }

    fn cells_of_first_data_row(table: &str) -> Vec<&str> {
        table.lines().nth(1).unwrap().split_whitespace().collect()
    }

    fn set_modified(path: &Path, modified: SystemTime) {
        File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_times(FileTimes::new().set_modified(modified))
            .unwrap();
    }

    fn assert_latest(dir: &Path, paths: &StatePaths, expected: &TorrentState) {
        assert_eq!(load_all(dir), std::slice::from_ref(expected));
        assert_eq!(load_latest(paths).unwrap().as_ref(), Some(expected));
    }

    #[test]
    fn a_fresh_downloading_state_is_downloading() {
        assert_eq!(shown(&state_updated_secs_ago(3), now()), Shown::Downloading);
    }

    fn seeder_updated_secs_ago(secs: u64) -> TorrentState {
        TorrentState {
            status: Status::Completed,
            seeding: true,
            upload_rate: Some(3 * 1024),
            download_rate: Some(1),
            peers_live: Some(4),
            ..state_updated_secs_ago(secs)
        }
    }

    #[test]
    fn a_fresh_seeder_is_active_and_a_stale_one_is_completed() {
        assert_eq!(shown(&seeder_updated_secs_ago(3), now()), Shown::Seeding);
        assert!(shown(&seeder_updated_secs_ago(3), now()).is_active());
        assert_eq!(shown(&seeder_updated_secs_ago(16), now()), Shown::Completed);
    }

    #[test]
    fn the_table_shows_the_upload_rate_and_peers_of_a_seeder() {
        let table = render_table(&[seeder_updated_secs_ago(1)], now());
        let stale = render_table(&[seeder_updated_secs_ago(16)], now());

        assert!(
            table.contains("3.0 KiB/s") && table.contains("seeding"),
            "{table}"
        );
        assert!(table.contains(" 4 "), "{table}");
        assert!(
            !stale.contains("KiB/s") && stale.contains("completed"),
            "{stale}"
        );
    }

    #[test]
    fn a_dead_seeder_does_not_come_back_through_a_newer_resolution() {
        let dir = tempfile::tempdir().unwrap();
        let observed_at = SystemTime::now();
        let checkpoint = TorrentState {
            status: Status::Completed,
            seeding: true,
            upload_rate: Some(1),
            updated_at: humantime::format_rfc3339_nanos(observed_at).to_string(),
            ..state_named("verified.iso", "ab01")
        };
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        save_atomic(&checkpoint, &paths).unwrap();
        paths
            .record_resolution(&TorrentState {
                status: Status::Stopped,
                seeding: false,
                upload_rate: None,
                updated_at: humantime::format_rfc3339_nanos(observed_at + Duration::from_secs(1))
                    .to_string(),
                ..checkpoint
            })
            .unwrap();

        let latest = load_latest(&paths).unwrap().unwrap();

        assert_eq!(latest.status, Status::Completed);
        assert!(!latest.seeding);
        assert_eq!(latest.upload_rate, None);
    }

    #[test]
    fn a_stale_downloading_state_is_interrupted() {
        assert_eq!(
            shown(&state_updated_secs_ago(16), now()),
            Shown::Interrupted
        );
    }

    #[test]
    fn newer_resolution_status_precedes_the_checkpoint_and_has_unknown_progress() {
        let dir = tempfile::tempdir().unwrap();
        let observed_at = SystemTime::now();
        let checkpoint = TorrentState {
            updated_at: humantime::format_rfc3339_nanos(observed_at).to_string(),
            ..state_named("verified.iso", "ab01")
        };
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        save_atomic(&checkpoint, &paths).unwrap();
        let resolution = TorrentState {
            name: "Pending".into(),
            status: Status::Resolving,
            piece_count: 0,
            piece_length: 0,
            total_length: 0,
            have: String::new(),
            ..checkpoint.clone()
        };
        paths.record_resolution(&resolution).unwrap();
        set_modified(&paths.json, now() - Duration::from_secs(1));
        set_modified(&paths.resolution, now());

        assert_latest(dir.path(), &paths, &resolution);
        assert_eq!(shown(&resolution, observed_at), Shown::Resolving);
        assert_eq!(
            shown(&resolution, observed_at + STALE_AFTER * 2),
            Shown::Interrupted
        );
        assert_eq!(
            cells_of_first_data_row(&render_table(
                std::slice::from_ref(&resolution),
                observed_at
            )),
            ["Pending", "?", "-", "-", "resolving", "metadata"]
        );
        let json = serde_json::to_value(resolution).unwrap();
        assert!(json.get("piece_count").is_none());
        assert!(json.get("total_length").is_none());
        assert_eq!(state::load(&paths.json).unwrap(), Some(checkpoint));
    }

    #[test]
    fn a_newer_checkpoint_takes_precedence_after_an_interrupted_handoff() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = state_named("verified.iso", "ab01");
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        let resolution = TorrentState {
            name: "Pending".into(),
            status: Status::Resolving,
            ..checkpoint.clone()
        };
        paths.record_resolution(&resolution).unwrap();
        save_atomic(&checkpoint, &paths).unwrap();
        set_modified(&paths.resolution, now() - Duration::from_secs(1));
        set_modified(&paths.json, now());

        assert_latest(dir.path(), &paths, &checkpoint);
    }

    #[test]
    fn precise_timestamps_order_checkpoint_and_resolution_with_identical_file_times() {
        let dir = tempfile::tempdir().unwrap();
        let observed_at = SystemTime::now();
        let timestamp = |millis| {
            humantime::format_rfc3339_nanos(observed_at + Duration::from_millis(millis)).to_string()
        };
        let checkpoint = TorrentState {
            status: Status::Completed,
            updated_at: timestamp(200),
            name: "verified.iso".into(),
            ..state_with_pieces(4, 4)
        };
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        let mut resolution = TorrentState {
            name: "Pending".into(),
            status: Status::Resolving,
            updated_at: timestamp(100),
            piece_count: 0,
            piece_length: 0,
            total_length: 0,
            have: String::new(),
            ..checkpoint.clone()
        };
        save_atomic(&checkpoint, &paths).unwrap();
        set_modified(&paths.json, now());

        for status in [Status::Resolving, Status::Stopped, Status::Failed] {
            resolution.status = status;
            resolution.error = (status == Status::Failed).then(|| "metadata unavailable".into());
            resolution.updated_at = timestamp(100);
            paths.record_resolution(&resolution).unwrap();
            set_modified(&paths.resolution, now());
            assert_latest(dir.path(), &paths, &checkpoint);

            resolution.updated_at = timestamp(300);
            paths.record_resolution(&resolution).unwrap();
            set_modified(&paths.resolution, now());
            let expected = if status == Status::Resolving {
                resolution.clone()
            } else {
                TorrentState {
                    updated_at: resolution.updated_at.clone(),
                    error: resolution.error.clone(),
                    ..checkpoint.clone()
                }
            };
            assert_latest(dir.path(), &paths, &expected);
        }
    }

    #[test]
    fn a_checkpoint_without_resolution_is_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = state_with_pieces(2, 4);
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        save_atomic(&checkpoint, &paths).unwrap();

        assert_latest(dir.path(), &paths, &checkpoint);
    }

    #[test]
    fn terminal_resolutions_preserve_checkpoint_progress_and_report_the_latest_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let mut checkpoint = TorrentState {
            destination: PathBuf::from("/tmp/verified-download"),
            download_rate: Some(4096),
            peers_live: Some(3),
            pid: Some(100),
            output_id: Some("saved-output".into()),
            ..state_with_pieces(2, 4)
        };
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        for checkpoint_status in [Status::Downloading, Status::Completed] {
            checkpoint.status = checkpoint_status;
            if checkpoint_status == Status::Completed {
                checkpoint.have = state_with_pieces(4, 4).have;
            }
            save_atomic(&checkpoint, &paths).unwrap();

            for status in [Status::Failed, Status::Stopped] {
                let resolution = TorrentState {
                    name: "Pending".into(),
                    destination: PathBuf::from("/tmp/failed-attempt"),
                    updated_at: humantime::format_rfc3339_nanos(now() + Duration::from_secs(1))
                        .to_string(),
                    piece_count: 0,
                    piece_length: 0,
                    total_length: 0,
                    have: String::new(),
                    status,
                    download_rate: None,
                    peers_live: None,
                    upload_rate: None,
                    seeding: false,
                    pid: Some(200),
                    output_id: None,
                    error: (status == Status::Failed).then(|| "metadata unavailable".into()),
                    ..checkpoint.clone()
                };
                paths.record_resolution(&resolution).unwrap();
                let expected = TorrentState {
                    status: if checkpoint_status == Status::Completed {
                        Status::Completed
                    } else {
                        status
                    },
                    updated_at: resolution.updated_at.clone(),
                    pid: resolution.pid,
                    download_rate: None,
                    peers_live: None,
                    error: resolution.error.clone(),
                    ..checkpoint.clone()
                };

                assert_latest(dir.path(), &paths, &expected);
                assert!(!shown(&expected, now()).is_active());
                assert!(matches(&expected, "debian"));
                let json = serde_json::to_value(&load_all(dir.path())[0]).unwrap();
                assert_eq!(json["piece_count"], 4);
                assert_eq!(json["have"], checkpoint.have);
                assert_eq!(json["destination"], "/tmp/verified-download");
                assert_eq!(json["name"], "debian.iso");
                let table = render_table(&load_all(dir.path()), now());
                assert!(table.contains(if checkpoint_status == Status::Completed {
                    "100.0%  4/4"
                } else {
                    "50.0%  2/4"
                }));
                if status == Status::Failed {
                    assert_eq!(json["error"], "metadata unavailable");
                    assert!(table.contains("metadata unavailable"));
                }
                assert_eq!(state::load(&paths.json).unwrap(), Some(checkpoint.clone()));
                assert_eq!(state::load(&paths.resolution).unwrap(), Some(resolution));
            }
        }
    }

    #[test]
    fn newer_interrupted_resolution_keeps_saved_progress_without_showing_live_activity() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = TorrentState {
            updated_at: humantime::format_rfc3339_seconds(UNIX_EPOCH).to_string(),
            download_rate: Some(4096),
            peers_live: Some(3),
            ..state_with_pieces(2, 4)
        };
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        save_atomic(&checkpoint, &paths).unwrap();
        let resolution = TorrentState {
            name: "Pending".into(),
            status: Status::Resolving,
            updated_at: humantime::format_rfc3339_seconds(UNIX_EPOCH + Duration::from_secs(1))
                .to_string(),
            piece_count: 0,
            have: String::new(),
            ..checkpoint.clone()
        };
        paths.record_resolution(&resolution).unwrap();
        let expected = TorrentState {
            status: Status::Resolving,
            updated_at: resolution.updated_at.clone(),
            download_rate: None,
            peers_live: None,
            ..checkpoint
        };

        assert_latest(dir.path(), &paths, &expected);
        let table = render_table(&load_all(dir.path()), now());
        assert!(table.contains("50.0%  2/4"));
        assert!(table.contains("interrupted"));
    }

    #[test]
    fn stopped_recheck_does_not_report_completion_from_the_unverified_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = TorrentState {
            status: Status::Completed,
            ..state_with_pieces(4, 4)
        };
        let paths = StatePaths::new(dir.path(), &checkpoint.info_hash);
        save_atomic(&checkpoint, &paths).unwrap();
        fs::write(paths.json.with_extension("recheck"), "").unwrap();
        let resolution = TorrentState {
            name: "Pending".into(),
            status: Status::Stopped,
            updated_at: humantime::format_rfc3339_nanos(now() + Duration::from_secs(1)).to_string(),
            piece_count: 0,
            have: String::new(),
            ..checkpoint.clone()
        };
        paths.record_resolution(&resolution).unwrap();
        let expected = TorrentState {
            status: Status::Stopped,
            updated_at: resolution.updated_at.clone(),
            ..checkpoint.clone()
        };

        assert_latest(dir.path(), &paths, &expected);
        assert_eq!(state::load(&paths.json).unwrap(), Some(checkpoint));
    }

    #[test]
    fn terminal_resolution_without_checkpoint_is_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        for status in [Status::Stopped, Status::Failed] {
            let resolution = TorrentState {
                status,
                piece_count: 0,
                total_length: 0,
                piece_length: 0,
                have: String::new(),
                error: (status == Status::Failed).then(|| "metadata unavailable".into()),
                ..state_named("Pending", "ab01")
            };
            paths.record_resolution(&resolution).unwrap();
            assert_latest(dir.path(), &paths, &resolution);
        }
    }

    #[test]
    fn a_newer_unsupported_checkpoint_does_not_supersede_resolution() {
        let dir = tempfile::tempdir().unwrap();
        let resolution = TorrentState {
            status: Status::Resolving,
            ..state_named("Pending", "ab01")
        };
        let paths = StatePaths::new(dir.path(), &resolution.info_hash);
        let checkpoint = TorrentState {
            version: STATE_VERSION + 1,
            ..state_updated_secs_ago(0)
        };
        paths.record_resolution(&resolution).unwrap();
        save_atomic(&checkpoint, &paths).unwrap();
        set_modified(&paths.resolution, now() - Duration::from_secs(1));
        set_modified(&paths.json, now());

        assert_latest(dir.path(), &paths, &resolution);
    }

    #[test]
    fn an_old_completed_state_stays_completed() {
        let mut s = state_updated_secs_ago(9999);
        s.status = Status::Completed;
        assert_eq!(shown(&s, now()), Shown::Completed);
    }

    #[test]
    fn a_future_updated_at_counts_as_fresh() {
        let mut s = state_updated_secs_ago(0);
        s.updated_at =
            humantime::format_rfc3339_seconds(now() + Duration::from_secs(600)).to_string();
        assert_eq!(shown(&s, now()), Shown::Downloading);
    }

    #[test]
    fn an_unparsable_updated_at_on_a_downloading_state_is_interrupted() {
        let mut s = state_updated_secs_ago(0);
        s.updated_at = "yesterday-ish".to_string();
        assert_eq!(shown(&s, now()), Shown::Interrupted);
    }

    #[test]
    fn query_matches_name_case_insensitively_or_hash_prefix() {
        let s = state_named("Debian-13.iso", "8a19ff");
        assert!(matches(&s, "debian"));
        assert!(matches(&s, "8a1"));
        assert!(matches(&s, "8A1"));
        assert!(!matches(&s, "ubuntu"));
    }

    #[test]
    fn table_shows_percentage_and_piece_counts() {
        let table = render_table(&[state_with_pieces(1920, 3136)], now());
        assert!(table.contains("61.2%"));
        assert!(table.contains("1920/3136"));
    }

    #[test]
    fn table_preserves_names_and_errors_with_literal_punctuation() {
        let state = TorrentState {
            status: Status::Failed,
            error: Some(r#"Can't open "a\b"."#.into()),
            ..state_named("Bob's file.bin", "ab01")
        };
        let table = render_table(std::slice::from_ref(&state), now());
        assert!(
            table
                .lines()
                .nth(1)
                .unwrap()
                .starts_with("Bob's file.bin  ")
        );
        assert!(table.ends_with("failed — Can't open \"a\\b\".\n"));
        assert!(matches(&state, "Bob's file.bin"));
        assert_eq!(
            serde_json::to_value(&state).unwrap()["name"],
            "Bob's file.bin"
        );
    }

    #[test]
    fn table_neutralizes_controls_in_names_and_errors() {
        let state = TorrentState {
            status: Status::Failed,
            error: Some("bad\r\n\u{2066}path\u{2069}\x07".into()),
            ..state_named("Bob's \"file\"\\.bin\n\x1b\u{202e}", "ab01")
        };
        let table = render_table(std::slice::from_ref(&state), now());
        assert_eq!(table.lines().count(), 2);
        assert!(
            table
                .lines()
                .nth(1)
                .unwrap()
                .starts_with("Bob's \"file\"\\.bin   ")
        );
        assert!(table.ends_with("failed — bad  path\n"));
    }

    #[test]
    fn table_has_the_header_and_one_newline_terminated_row_per_state() {
        let table = render_table(&[state_named("a", "01"), state_named("b", "02")], now());
        assert_eq!(table.lines().count(), 3);
        assert!(table.ends_with('\n'));
        assert_eq!(
            table
                .lines()
                .next()
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["NAME", "PROGRESS", "RATE", "PEERS", "STATUS"]
        );
    }

    #[test]
    fn a_stopped_row_shows_dashes_for_rate_and_peers() {
        let stopped = TorrentState {
            status: Status::Stopped,
            download_rate: Some(4_096),
            peers_live: Some(9),
            ..state_with_pieces(2, 4)
        };
        let table = render_table(&[stopped], now());
        assert_eq!(
            cells_of_first_data_row(&table),
            ["debian.iso", "50.0%", "2/4", "-", "-", "stopped"]
        );
    }

    #[test]
    fn a_downloading_row_shows_rate_and_peers() {
        let live = TorrentState {
            download_rate: Some(1_572_864),
            peers_live: Some(23),
            ..state_with_pieces(2, 4)
        };
        let table = render_table(&[live], now());
        assert_eq!(
            cells_of_first_data_row(&table),
            [
                "debian.iso",
                "50.0%",
                "2/4",
                "1.5",
                "MiB/s",
                "23",
                "downloading"
            ]
        );
    }

    #[test]
    fn a_downloading_row_without_live_values_shows_unknown_rate_and_no_peers() {
        let table = render_table(&[state_with_pieces(2, 4)], now());
        assert_eq!(
            cells_of_first_data_row(&table),
            ["debian.iso", "50.0%", "2/4", "--", "-", "downloading"]
        );
    }

    #[test]
    fn an_invalid_have_renders_a_question_mark_instead_of_panicking() {
        let broken = TorrentState {
            piece_count: 3136,
            have: "zz".to_string(),
            ..state_named("debian.iso", "ab01")
        };
        let table = render_table(&[broken], now());
        assert!(table.contains("?  ?/3136"));
    }

    #[test]
    fn name_column_widens_to_the_longest_name() {
        let table = render_table(&[state_named("a-much-longer-name.iso", "01")], now());
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(lines[0].find("PROGRESS"), lines[1].find("0.0%"));
    }

    #[test]
    fn load_all_skips_files_that_do_not_parse() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("bad.json"), "nope").unwrap();
        save_atomic(
            &state_named("ok", "ab01"),
            &StatePaths::new(dir.path(), "ab01"),
        )
        .unwrap();
        assert_eq!(load_all(dir.path()).len(), 1);
    }

    #[test]
    fn load_all_skips_unsupported_state_versions() {
        let dir = tempfile::tempdir().unwrap();
        let foreign = TorrentState {
            version: STATE_VERSION + 1,
            ..state_named("foreign", "ab01")
        };
        save_atomic(&foreign, &StatePaths::new(dir.path(), "ab01")).unwrap();
        assert!(load_all(dir.path()).is_empty());
    }

    #[test]
    fn load_all_ignores_temp_and_unrelated_files_and_sorts_by_name() {
        let dir = tempfile::tempdir().unwrap();
        ["zeta", "alpha"]
            .iter()
            .enumerate()
            .for_each(|(index, name)| {
                let hash = format!("ab0{index}");
                save_atomic(
                    &state_named(name, &hash),
                    &StatePaths::new(dir.path(), &hash),
                )
                .unwrap();
            });
        std::fs::write(dir.path().join("ab09.json.tmp"), "{}").unwrap();
        std::fs::write(dir.path().join("notes.txt"), "hello").unwrap();
        let names: Vec<String> = load_all(dir.path()).into_iter().map(|s| s.name).collect();
        assert_eq!(names, ["alpha", "zeta"]);
    }

    #[test]
    fn load_all_on_a_missing_dir_is_empty() {
        assert!(load_all(std::path::Path::new("/definitely/not/a/dir")).is_empty());
    }
}
