use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};

use super::bitfield::Bitfield;

pub const STATE_WRITE_INTERVAL: Duration = Duration::from_secs(5);
pub const STATE_VERSION: u32 = 1;

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Resolving,
    Downloading,
    Stopped,
    Completed,
    Failed,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TorrentState {
    pub version: u32,
    pub info_hash: String,
    pub name: String,
    pub destination: PathBuf,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub total_length: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub piece_length: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub piece_count: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub have: String,
    pub status: Status,
    pub updated_at: String,
    #[serde(default)]
    pub download_rate: Option<u64>,
    #[serde(default)]
    pub peers_live: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_rate: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub seeding: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_at: Option<String>,
    #[serde(default)]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn is_zero<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

#[derive(Debug, Clone)]
pub struct StatePaths {
    pub json: PathBuf,
    pub tmp: PathBuf,
    pub torrent: PathBuf,
    pub lock: PathBuf,
    pub sock: PathBuf,
    pub resolution: PathBuf,
    resolution_tmp: PathBuf,
}

impl StatePaths {
    pub fn new(state_dir: &Path, info_hash: &str) -> Self {
        let named = |suffix: &str| state_dir.join(format!("{info_hash}.{suffix}"));
        Self {
            json: named("json"),
            tmp: named("json.tmp"),
            torrent: named("torrent"),
            lock: named("lock"),
            sock: named("sock"),
            resolution: named("resolve"),
            resolution_tmp: named("resolve.tmp"),
        }
    }

    pub fn recheck_marker(&self) -> PathBuf {
        self.json.with_extension("recheck")
    }

    pub fn record_resolution(&self, state: &TorrentState) -> Result<(), String> {
        write_atomic(state, &self.resolution, &self.resolution_tmp).map_err(|error| {
            format!(
                "cannot save metadata status {}: {error}",
                self.resolution.display()
            )
        })
    }

    pub fn clear_resolution(&self) -> Result<(), String> {
        match fs::remove_file(&self.resolution) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!(
                "cannot remove metadata status {}: {error}",
                self.resolution.display()
            )),
        }
    }
}

pub fn save_atomic(state: &TorrentState, paths: &StatePaths) -> io::Result<()> {
    write_atomic(state, &paths.json, &paths.tmp)
}

fn write_atomic(state: &TorrentState, path: &Path, tmp: &Path) -> io::Result<()> {
    let serialised = serde_json::to_vec_pretty(state).map_err(io::Error::other)?;
    let mut file = File::create(tmp)?;
    file.write_all(&serialised)?;
    file.sync_all()?;
    fs::rename(tmp, path)
}

pub fn load(path: &Path) -> Result<Option<TorrentState>, String> {
    load_file(path, |state, _| state)
}

pub fn load_with_modified(
    path: &Path,
) -> Result<Option<(TorrentState, Option<SystemTime>)>, String> {
    load_file(path, |state, file| {
        let modified = file
            .metadata()
            .and_then(|metadata| metadata.modified())
            .ok();
        (state, modified)
    })
}

fn load_file<T>(
    path: &Path,
    loaded: impl FnOnce(TorrentState, File) -> T,
) -> Result<Option<T>, String> {
    let opened = File::open(path).and_then(|mut file| {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok((file, bytes))
    });
    match opened {
        Ok((file, bytes)) => serde_json::from_slice(&bytes)
            .map(|state| Some(loaded(state, file)))
            .map_err(|error| format!("invalid state file {}: {error}", path.display())),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!(
            "cannot read state file {}: {error}",
            path.display()
        )),
    }
}

pub fn acquire_lock(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(path)
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("cannot open lock file {}: {error}", path.display()),
            )
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            ErrorKind::WouldBlock,
            format!(
                "this torrent is already running (lock held on {})",
                path.display()
            ),
        )),
        Err(TryLockError::Error(error)) => Err(io::Error::new(
            error.kind(),
            format!("cannot lock {}: {error}", path.display()),
        )),
    }
}

pub fn now_rfc3339() -> String {
    rfc3339(SystemTime::now())
}

pub fn rfc3339(time: SystemTime) -> String {
    humantime::format_rfc3339_nanos(time).to_string()
}

#[derive(Default)]
pub struct Live {
    pub download_rate: Option<u64>,
    pub peers_live: usize,
    pub upload_rate: Option<u64>,
    pub seeding: bool,
}

#[derive(Debug)]
pub struct Checkpoint {
    state: TorrentState,
    paths: StatePaths,
}

impl Checkpoint {
    pub fn save(self) {
        if let Err(error) = save_atomic(&self.state, &self.paths) {
            tracing::warn!(%error, path = %self.paths.json.display(), "Cannot save torrent progress");
        }
    }
}

#[derive(Debug)]
pub struct StateRecorder {
    state: TorrentState,
    paths: StatePaths,
    interval: Duration,
    last_write: Option<Instant>,
}

impl StateRecorder {
    pub fn new(state: TorrentState, paths: StatePaths, interval: Duration) -> Self {
        Self {
            state,
            paths,
            interval,
            last_write: None,
        }
    }

    pub fn require_recheck(&self) {
        let marker = self.paths.recheck_marker();
        if let Err(error) = File::create(&marker) {
            tracing::warn!(%error, path = %marker.display(), "Cannot request a recheck");
        }
    }

    pub fn explain_failure(&mut self, reason: &str) {
        self.state.error = Some(reason.to_string());
    }

    pub fn state(&self) -> &TorrentState {
        &self.state
    }

    pub fn next_write(&self) -> Instant {
        self.last_write
            .map_or_else(Instant::now, |last| last + self.interval)
    }

    pub fn record(
        &mut self,
        have: &Bitfield,
        status: Status,
        live: Live,
        now: Instant,
    ) -> Result<(), String> {
        if status == Status::Downloading {
            if let Some(checkpoint) = self.checkpoint(have, status, live, now) {
                checkpoint.save();
            }
            return Ok(());
        }

        self.write(have, status, live, now).map_err(|error| {
            format!(
                "cannot save terminal state {}: {error}",
                self.paths.json.display()
            )
        })
    }

    pub fn checkpoint(
        &mut self,
        have: &Bitfield,
        status: Status,
        live: Live,
        now: Instant,
    ) -> Option<Checkpoint> {
        let due = self
            .last_write
            .is_none_or(|last| now.duration_since(last) >= self.interval);
        due.then(|| {
            self.snapshot(have, status, live, now);
            Checkpoint {
                state: self.state.clone(),
                paths: self.paths.clone(),
            }
        })
    }

    pub fn record_startup(
        &mut self,
        have: &Bitfield,
        status: Status,
        live: Live,
    ) -> Result<(), String> {
        self.write(have, status, live, Instant::now())
            .map_err(|error| {
                format!(
                    "cannot save initial state {}: {error}",
                    self.paths.json.display()
                )
            })
    }

    fn write(
        &mut self,
        have: &Bitfield,
        status: Status,
        live: Live,
        now: Instant,
    ) -> io::Result<()> {
        self.snapshot(have, status, live, now);
        save_atomic(&self.state, &self.paths)
    }

    fn snapshot(&mut self, have: &Bitfield, status: Status, live: Live, now: Instant) {
        self.last_write = Some(now);
        self.state.have = have.to_hex();
        self.state.status = status;
        self.state.updated_at = now_rfc3339();
        self.state.verified_at = (status == Status::Completed).then(|| {
            self.state
                .verified_at
                .take()
                .unwrap_or_else(|| self.state.updated_at.clone())
        });
        self.state.download_rate = live.download_rate;
        self.state.peers_live = Some(live.peers_live);
        self.state.upload_rate = live.upload_rate;
        self.state.seeding = live.seeding;
        self.state.pid = Some(std::process::id());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorder_throttles_downloading_writes_but_never_terminal_ones() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ab01.json");
        let mut recorder = StateRecorder::new(
            sample(),
            StatePaths::new(dir.path(), "ab01"),
            Duration::from_secs(5),
        );
        let start = Instant::now();
        let mut have = Bitfield::new(12);
        recorder
            .record(&have, Status::Downloading, Live::default(), start)
            .unwrap();
        fs::remove_file(&path).unwrap();
        have.set_downloaded(0);
        recorder
            .record(
                &have,
                Status::Downloading,
                Live::default(),
                start + Duration::from_secs(1),
            )
            .unwrap();
        assert!(!path.exists());
        recorder
            .record(
                &have,
                Status::Stopped,
                Live {
                    download_rate: Some(4096),
                    peers_live: 2,
                    ..Live::default()
                },
                start + Duration::from_secs(2),
            )
            .unwrap();
        let state = load(&path).unwrap().unwrap();
        assert_eq!(state.status, Status::Stopped);
        assert_eq!(state.have, "8000");
        assert_eq!(state.pid, Some(std::process::id()));
        assert_eq!(state.download_rate, Some(4096));
        assert_eq!(state.peers_live, Some(2));
    }

    #[test]
    fn the_verification_time_is_set_once_and_dropped_with_completion() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        let path = paths.json.clone();
        let mut recorder = StateRecorder::new(sample(), paths, STATE_WRITE_INTERVAL);
        let have = Bitfield::new(12);
        let mut saved = |status| {
            recorder
                .record(&have, status, Live::default(), Instant::now())
                .unwrap();
            fs::read_to_string(&path).unwrap()
        };
        let verified_at = |json: &str| {
            serde_json::from_str::<TorrentState>(json)
                .unwrap()
                .verified_at
        };

        let first = verified_at(&saved(Status::Completed));
        std::thread::sleep(Duration::from_millis(2));
        let again = verified_at(&saved(Status::Completed));
        let failed = saved(Status::Failed);

        assert!(first.is_some());
        assert_eq!(again, first);
        assert!(!failed.contains("verified_at"), "{failed}");
    }

    #[test]
    fn failed_downloading_checkpoint_is_nonfatal_and_throttles_retries() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        fs::create_dir(&paths.tmp).unwrap();
        let tmp = paths.tmp.clone();
        let json = paths.json.clone();
        let mut recorder = StateRecorder::new(sample(), paths, STATE_WRITE_INTERVAL);
        let have = Bitfield::new(12);
        let start = Instant::now();

        recorder
            .record(&have, Status::Downloading, Live::default(), start)
            .unwrap();
        fs::remove_dir(tmp).unwrap();

        recorder
            .record(
                &have,
                Status::Downloading,
                Live::default(),
                start + Duration::from_secs(1),
            )
            .unwrap();
        assert!(!json.exists());

        recorder
            .record(
                &have,
                Status::Downloading,
                Live::default(),
                start + STATE_WRITE_INTERVAL,
            )
            .unwrap();
        assert_eq!(load(&json).unwrap().unwrap().status, Status::Downloading);
    }

    #[test]
    fn a_checkpoint_snapshots_progress_and_throttles_the_next_one() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        let json = paths.json.clone();
        let mut recorder = StateRecorder::new(sample(), paths, STATE_WRITE_INTERVAL);
        let mut have = Bitfield::new(12);
        let start = Instant::now();

        let checkpoint = recorder
            .checkpoint(&have, Status::Downloading, Live::default(), start)
            .unwrap();
        have.set_downloaded(1);
        assert!(!json.exists());
        assert!(
            recorder
                .checkpoint(
                    &have,
                    Status::Downloading,
                    Live::default(),
                    start + Duration::from_secs(1)
                )
                .is_none()
        );

        checkpoint.save();
        assert_eq!(load(&json).unwrap().unwrap().have, "0000");
    }

    fn sample() -> TorrentState {
        TorrentState {
            version: STATE_VERSION,
            info_hash: "ab01".to_string(),
            name: "debian.iso".to_string(),
            destination: PathBuf::from("/tmp/downloads"),
            total_length: 1_000_000,
            piece_length: 262_144,
            piece_count: 12,
            have: "8000".to_string(),
            status: Status::Downloading,
            updated_at: "2026-01-01T00:00:00Z".to_string(),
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

    #[test]
    fn state_round_trips_through_json() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        save_atomic(&sample(), &paths).unwrap();
        assert_eq!(load(&paths.json).unwrap(), Some(sample()));
    }

    #[test]
    fn a_part_three_state_file_still_loads() {
        let json = r#"{"version":1,"info_hash":"ab01","name":"n","destination":"/d","total_length":8,"piece_length":4,"piece_count":2,"have":"80","status":"stopped","updated_at":"2026-12-12T00:00:00Z"}"#;
        assert_eq!(
            serde_json::from_str::<TorrentState>(json).unwrap().pid,
            None
        );
    }

    #[test]
    fn live_values_round_trip_through_json() {
        let live = TorrentState {
            download_rate: Some(2_048),
            peers_live: Some(7),
            pid: Some(4_242),
            ..sample()
        };
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        save_atomic(&live, &paths).unwrap();
        assert_eq!(load(&paths.json).unwrap(), Some(live));
    }

    #[test]
    fn seeding_fields_are_written_only_while_seeding() {
        let quiet = serde_json::to_string(&sample()).unwrap();
        let seeding = serde_json::to_string(&TorrentState {
            seeding: true,
            upload_rate: Some(7),
            ..sample()
        })
        .unwrap();

        assert!(!quiet.contains("seeding") && !quiet.contains("upload_rate"));
        assert!(seeding.contains(r#""upload_rate":7,"seeding":true"#));
    }

    #[test]
    fn a_heartbeat_keeps_the_status_it_is_given() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        let json = paths.json.clone();
        let mut recorder = StateRecorder::new(sample(), paths, STATE_WRITE_INTERVAL);
        let live = Live {
            seeding: true,
            upload_rate: Some(9),
            ..Live::default()
        };

        recorder
            .checkpoint(&Bitfield::new(12), Status::Completed, live, Instant::now())
            .unwrap()
            .save();

        let state = load(&json).unwrap().unwrap();
        assert_eq!(state.status, Status::Completed);
        assert!(state.seeding);
        assert_eq!(state.upload_rate, Some(9));
    }

    #[test]
    fn status_serialises_lowercase() {
        assert!(
            serde_json::to_string(&sample())
                .unwrap()
                .contains("\"status\":\"downloading\"")
        );
    }

    #[test]
    fn a_missing_state_file_is_none() {
        assert_eq!(load(Path::new("/nope/x.json")).unwrap(), None);
    }

    #[test]
    fn an_atomic_save_leaves_no_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        save_atomic(&sample(), &paths).unwrap();
        assert!(!paths.tmp.exists());
    }

    #[test]
    fn a_leftover_temp_file_does_not_affect_load() {
        let dir = tempfile::tempdir().unwrap();
        let paths = StatePaths::new(dir.path(), "ab01");
        save_atomic(&sample(), &paths).unwrap();
        std::fs::write(&paths.tmp, b"{ half a fi").unwrap();
        assert_eq!(load(&paths.json).unwrap(), Some(sample()));
    }

    #[test]
    fn garbage_json_is_an_error_not_a_panic() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.json");
        std::fs::write(&path, b"not json").unwrap();
        assert!(load(&path).is_err());
    }

    #[test]
    fn a_second_lock_on_the_same_torrent_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ab01.lock");
        let _held = acquire_lock(&path).unwrap();
        assert!(
            acquire_lock(&path)
                .unwrap_err()
                .to_string()
                .contains("already running")
        );
    }

    #[test]
    fn the_lock_is_released_when_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ab01.lock");
        drop(acquire_lock(&path).unwrap());
        assert!(acquire_lock(&path).is_ok());
    }
}
