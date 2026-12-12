# Part 3 — Persistent progress and resume (spec Phase 3) — Implementation Plan

> **For agentic workers:** Read `00-overview.md` first: it holds the execution procedure, the Global Constraints and
> the Review Focus, which apply to every task here. Then read the spec section named below. REQUIRED SUB-SKILL:
> superpowers:subagent-driven-development (Opus orchestrator, Sonnet implementers and reviewers).
>
> **Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`, Phase 3
> **Branch:** `phase-3-resume` · **PR title:** `feat: persistent progress and resume` · **Depends on:** `phase-2-multi-file` merged

### Task 3.1: Bitfield module with hex encoding

**Files:**
- Create: `src/protocol/bitfield.rs` (move `Bitfield` out of `connection_manager.rs` unchanged, then extend)
- Modify: `src/protocol/utils.rs`, `src/protocol/connection_manager.rs`, `src/protocol/piece_selection.rs` (imports)

**Interfaces:**
- Produces:
  - `impl Bitfield { pub fn to_hex(&self) -> String; pub fn from_hex(hex: &str, piece_count: usize) -> Result<Self, String>; pub fn count(&self) -> usize }`
  - `from_hex` rejects odd length, non-hex chars, and a byte length ≠ `piece_count.div_ceil(8)`
  - `pub fn hex(bytes: &[u8]) -> String` in `utils.rs` (lowercase, no `%`)

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn hex_round_trips() {
    let mut field = Bitfield::new(12);
    [0, 5, 11].iter().for_each(|&i| field.set_downloaded(i));
    let back = Bitfield::from_hex(&field.to_hex(), 12).unwrap();
    assert_eq!(back.get_available_pieces(), vec![0, 5, 11]);
    assert_eq!(back.count(), 3);
}

#[test]
fn hex_of_the_wrong_length_is_rejected() {
    assert!(Bitfield::from_hex("ff", 12).is_err());
    assert!(Bitfield::from_hex("fff", 12).is_err());
    assert!(Bitfield::from_hex("zz00", 12).is_err());
}

#[test]
fn info_hash_hex_is_plain_lowercase() { assert_eq!(hex(&[0xAB, 0x01]), "ab01"); }
```

- [ ] **Step 2: Run `cargo test bitfield::tests` — expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run `cargo test` — expect PASS.**
- [ ] **Step 5: Commit** `refactor: move Bitfield to its own module and add hex encoding`

### Task 3.2: State file

**Files:**
- Create: `src/protocol/state.rs`
- Modify: `Cargo.toml` (`serde`, `serde_json`, `humantime`)

**Interfaces:**
- Produces:
  - `#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)] #[serde(rename_all = "lowercase")] pub enum Status { Downloading, Stopped, Completed, Failed }`
  - `#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)] pub struct TorrentState { pub version: u32, pub info_hash: String, pub name: String, pub destination: PathBuf, pub total_length: u64, pub piece_length: u64, pub piece_count: usize, pub have: String, pub status: Status, pub updated_at: String }`
  - `pub const STATE_VERSION: u32 = 1;`
  - `pub struct StatePaths { pub json: PathBuf, pub tmp: PathBuf, pub torrent: PathBuf, pub lock: PathBuf, pub sock: PathBuf }` with `impl StatePaths { pub fn new(state_dir: &Path, info_hash: &str) -> Self }`
  - `pub fn save_atomic(state: &TorrentState, paths: &StatePaths) -> std::io::Result<()>` (write `tmp`, `sync_all`, rename onto `json`)
  - `pub fn load(path: &Path) -> Result<Option<TorrentState>, String>` (`Ok(None)` when absent, `Err` when unreadable or invalid)
  - `pub fn now_rfc3339() -> String` (`humantime::format_rfc3339_seconds(SystemTime::now())`)

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn state_round_trips_through_json() {
    let dir = tempfile::tempdir().unwrap();
    let paths = StatePaths::new(dir.path(), "ab01");
    save_atomic(&sample(), &paths).unwrap();
    assert_eq!(load(&paths.json).unwrap(), Some(sample()));
}

#[test]
fn status_serialises_lowercase() {
    assert!(serde_json::to_string(&sample()).unwrap().contains("\"status\":\"downloading\""));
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
```

`sample()` builds a `TorrentState` with `version: STATE_VERSION`, `piece_count: 12`, `have: "8000"` (hex for 12 pieces is 4 chars), `status: Status::Downloading`.

- [ ] **Step 2: Run `cargo test state::tests` — expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run `cargo test state::tests` — expect PASS.**
- [ ] **Step 5: Commit** `feat: per-torrent JSON state file with atomic writes`

### Task 3.3: Resume decision and recheck

**Files:**
- Create: `src/protocol/resume.rs`

**Interfaces:**
- Consumes: `TorrentState`, `STATE_VERSION` (3.2); `Bitfield::from_hex` (3.1); `Storage::read_piece` (2.3); `utils::sha1`
- Produces:
  - `#[derive(Debug, PartialEq)] pub enum ResumePlan { Fresh, Trust(Vec<u32>), Recheck }`
  - `pub struct Expected<'a> { pub info_hash: &'a str, pub destination: &'a Path, pub piece_count: usize }`
  - `pub fn plan_resume(saved: Result<Option<TorrentState>, String>, expected: &Expected, files_match: bool, force_recheck: bool) -> ResumePlan`
  - `pub fn recheck(storage: &mut Storage, piece_hashes: &[String]) -> Bitfield` (hashes compared the same way `ConnectionManager` does today)

Rules, in order: `force_recheck` → `Recheck`; `Ok(None)` → `Fresh`; `Err(_)` → `Recheck` (log a warning); `version`/`info_hash`/`destination`/`piece_count` mismatch → `Recheck`; `!files_match` → `Recheck`; `have` fails `from_hex` → `Recheck`; else `Trust(indices)`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn no_state_means_fresh() { assert_eq!(plan_resume(Ok(None), &expected(), true, false), ResumePlan::Fresh); }

#[test]
fn matching_state_and_files_are_trusted() {
    assert_eq!(plan_resume(Ok(Some(saved_with_have("8010"))), &expected(), true, false), ResumePlan::Trust(vec![0, 11]));
}

#[test]
fn force_recheck_wins() { assert_eq!(plan_resume(Ok(Some(saved_with_have("8010"))), &expected(), true, true), ResumePlan::Recheck); }

#[test]
fn truncated_files_force_a_recheck() { assert_eq!(plan_resume(Ok(Some(saved_with_have("8010"))), &expected(), false, false), ResumePlan::Recheck); }

#[test]
fn a_corrupt_state_file_forces_a_recheck() { assert_eq!(plan_resume(Err("bad json".into()), &expected(), true, false), ResumePlan::Recheck); }

#[test]
fn a_foreign_version_or_piece_count_forces_a_recheck() {
    let mut future = saved_with_have("8010"); future.version = 99;
    let mut wrong = saved_with_have("8010"); wrong.piece_count = 13;
    assert_eq!(plan_resume(Ok(Some(future)), &expected(), true, false), ResumePlan::Recheck);
    assert_eq!(plan_resume(Ok(Some(wrong)), &expected(), true, false), ResumePlan::Recheck);
}

#[test]
fn a_different_destination_forces_a_recheck() {
    let mut moved = saved_with_have("8010"); moved.destination = "/elsewhere".into();
    assert_eq!(plan_resume(Ok(Some(moved)), &expected(), true, false), ResumePlan::Recheck);
}

#[test]
fn recheck_keeps_only_pieces_whose_hash_matches() {
    // multi_info() from Part 2 with pieces = sha1("abcd") ++ sha1("zzzz"); write "abcdefgh"
    let (dir, mut storage, hashes) = written_multi_storage();
    assert_eq!(recheck(&mut storage, &hashes).get_available_pieces(), vec![0]);
    drop(dir);
}
```

- [ ] **Step 2: Run `cargo test resume::tests` — expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run `cargo test resume::tests` — expect PASS.**
- [ ] **Step 5: Commit** `feat: decide between fresh, trusted and rechecked resume`

### Task 3.4: Single-instance lock

**Files:**
- Modify: `src/protocol/state.rs`

**Interfaces:**
- Produces: `pub fn acquire_lock(path: &Path) -> Result<std::fs::File, String>` — opens/creates the file, `try_lock()`; on `TryLockError::WouldBlock` returns `Err("already running")`. The returned `File` must be held for the life of the download.

- [ ] **Step 1: Write the failing test**

```rust
#[test]
fn a_second_lock_on_the_same_torrent_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ab01.lock");
    let _held = acquire_lock(&path).unwrap();
    assert!(acquire_lock(&path).unwrap_err().contains("already running"));
}

#[test]
fn the_lock_is_released_when_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ab01.lock");
    drop(acquire_lock(&path).unwrap());
    assert!(acquire_lock(&path).is_ok());
}
```

- [ ] **Step 2: Run — expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run — expect PASS.**
- [ ] **Step 5: Commit** `feat: refuse to run the same torrent twice`

### Task 3.5: Resume wired through the download

**Files:**
- Modify: `src/cli.rs` (`--recheck`), `src/main.rs`, `src/protocol/download_task.rs`, `src/protocol/connection_manager.rs`, `src/protocol/piece_selection.rs`, `src/tui/mod.rs`, `src/tui/app.rs`

**Interfaces:**
- Consumes: everything from 3.1–3.4
- Produces:
  - `DownloadArgs.recheck: bool` (`#[arg(long)]`)
  - `DownloadTask::prepare(args: &DownloadArgs, state_dir: &Path) -> Result<PreparedDownload, String>` (replaces the two-path signature; update the Task 1.3 and 2.4 tests to the new call): acquires the lock, copies the metainfo to `paths.torrent`, runs `plan_resume`, performs `recheck` if needed, yields the starting `Bitfield`
  - `ConnectionManager::new(..., have: Bitfield, state: StateRecorder, shutdown: tokio::sync::watch::Receiver<bool>, ...)`
  - `PieceSelection::with_downloaded(piece_number: usize, downloaded: usize) -> Self`
  - `pub struct StateRecorder { state: TorrentState, paths: StatePaths, interval: Duration, last_write: Option<Instant> }` in `state.rs` with `pub fn record(&mut self, have: &Bitfield, status: Status, now: Instant)` (writes when `status != Downloading` or `interval` elapsed) and `pub const STATE_WRITE_INTERVAL: Duration = Duration::from_secs(5);`
  - `ProgressEvent::Started { total_pieces, piece_length, output_path, already_have: usize }`; `App` initialises `downloaded` from it; throughput still counts only this run
  - `PreparedDownload::run(self, progress_tx, shutdown: watch::Receiver<bool>)`; `main` keeps the `watch::Sender`, sends `true` when the TUI exits by `Esc`, then awaits the download task so the manager writes `Status::Stopped` before the process ends

The manager's loop becomes a `tokio::select!` over `rx.recv()` and `shutdown.changed()`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn recorder_throttles_downloading_writes_but_never_terminal_ones() {
    let dir = tempfile::tempdir().unwrap();
    let mut rec = StateRecorder::new(sample(), StatePaths::new(dir.path(), "ab01"), Duration::from_secs(5));
    let t0 = Instant::now();
    rec.record(&Bitfield::new(12), Status::Downloading, t0);
    std::fs::remove_file(dir.path().join("ab01.json")).unwrap();
    rec.record(&Bitfield::new(12), Status::Downloading, t0 + Duration::from_secs(1));
    assert!(!dir.path().join("ab01.json").exists());
    rec.record(&Bitfield::new(12), Status::Stopped, t0 + Duration::from_secs(2));
    assert_eq!(load(&dir.path().join("ab01.json")).unwrap().unwrap().status, Status::Stopped);
}

#[test]
fn started_with_prior_pieces_shows_them_as_downloaded() {
    let (tx, rx) = std::sync::mpsc::channel();
    let mut app = App::new(rx, Instant::now());
    tx.send(ProgressEvent::Started { total_pieces: 10, piece_length: 4, output_path: "x".into(), already_have: 4 }).unwrap();
    app.apply_pending_events(Instant::now());
    assert_eq!(app.summary(Instant::now()).downloaded_pieces, 4);
    assert_eq!(app.summary(Instant::now()).bytes, 0);
}

#[test]
fn selection_seeded_with_downloads_counts_them() {
    assert_eq!(PieceSelection::with_downloaded(10, 4), { let mut s = PieceSelection::from(10); (0..4).for_each(|_| s.increment_download_count()); s });
}
```

(Derive `PartialEq, Debug` on `PieceSelection` if not already.)

- [ ] **Step 2: Run `cargo test` — expect FAIL.**
- [ ] **Step 3: Implement the wiring.** `missing_pieces`/selection already skip pieces set in `self.bitfield`, so seeding it is enough for selection. Record on every verified piece, on completion (`Completed`), and on shutdown (`Stopped`).
- [ ] **Step 4: Run `cargo test` — expect PASS. Manual: start the Debian torrent, `Esc` at ~30 %, inspect `<state-dir>/<hash>.json` (`status: stopped`), rerun the same command, progress resumes at ~30 %. Repeat but `kill -9` mid-download: resume loses at most 5 s. Truncate the ISO with `truncate -s 100M`, rerun: a recheck runs. When complete, `sha256sum` matches the official checksum.**
- [ ] **Step 5: Commit** `feat: resume downloads from the state file`

## Verification

Run after the last task, from a clean build. Every check must pass before shipping.

1. `cargo fmt --check` exits 0.
2. `cargo test` exits 0 with no failed or ignored-by-accident tests (only `rehash_downloaded_torrent` is `#[ignore]`d).
3. `cargo clippy --all-targets` reports no warnings in files this PR touched (`git diff --name-only origin/main`).
4. `cargo build --release` exits 0.
5. Crash resume: start the Debian download under `script` into `/tmp/p3-dest` with `--state-dir /tmp/p3-state`;
   after ~25 % (watch `have` in the JSON), `kill -9` it. `jq .status /tmp/p3-state/*.json` is `"downloading"`.
   Rerun the same command: the first TUI frame (or the log) shows the prior piece count, not 0, and the download
   completes. `cmp` against the reference ISO exits 0.
6. Clean quit: start again into `/tmp/p3b-dest`, send `Esc` after ~60 s; `jq .status` is `"stopped"`; rerun resumes.
7. Truncated data: `truncate -s 100M /tmp/p3b-dest/debian-13.2.0-amd64-netinst.iso`; rerun; the log shows a recheck;
   the download completes and `cmp` passes.
8. Corrupt state: `echo garbage > /tmp/p3b-state/<hash>.json`; rerun; a warning is logged, a recheck runs, no panic.
9. `--recheck` on a completed download finishes immediately with all pieces present and changes no file bytes
   (`cmp` still passes).
10. Second instance: with a download running, start the same command again in another shell: it prints
    `already running`, exits 1, and the first download is unaffected.
11. `VERIFY_TORRENT=... VERIFY_DEST=/tmp/p3-dest cargo test rehash_downloaded_torrent -- --ignored` passes.

## Definition of Done

- [ ] Tasks 3.1–3.5 are complete, each its own commit.
- [ ] Every Verification check passed; output in the PR body.
- [ ] The state file matches the spec's version-1 shape exactly (paste one into the PR body).
- [ ] Review Focus #3 and #4 are covered by `a_second_lock_on_the_same_torrent_is_refused` and
      `a_corrupt_state_file_forces_a_recheck` / `a_foreign_version_or_piece_count_forces_a_recheck`.
- [ ] A `kill -9` loses at most 5 seconds of progress (step 5 evidence).

## Ship

- [ ] Push `phase-3-resume`, open the PR titled `feat: persistent progress and resume` with the Definition of Done checklist and the verification output
  in the body.
- [ ] Merge with `gh pr merge --squash --delete-branch` once every box above is ticked.
- [ ] Report the PR link and merge commit to the parent session.
