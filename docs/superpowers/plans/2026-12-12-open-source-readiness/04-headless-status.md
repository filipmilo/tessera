# Part 4 — Headless mode and `status` (spec Phase 4a) — Implementation Plan

> **For agentic workers:** Read `00-overview.md` first: it holds the execution procedure, the Global Constraints and
> the Review Focus, which apply to every task here. Then read the spec section named below. REQUIRED SUB-SKILL:
> superpowers:subagent-driven-development (Opus orchestrator, Sonnet implementers and reviewers).
>
> **Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`, Phase 4a
> **Branch:** `phase-4a-headless-status` · **PR title:** `feat: headless mode and status command` · **Depends on:** `phase-3-resume` merged

### Task 4.1: Run mode and shared event descriptions

**Files:**
- Modify: `src/cli.rs`, `src/tui/mod.rs`, `src/tui/app.rs`

**Interfaces:**
- Produces:
  - `DownloadArgs { ..., #[arg(long, conflicts_with = "detach")] pub headless: bool, #[arg(long)] pub detach: bool }`
  - `#[derive(Debug, PartialEq)] pub enum RunMode { Tui, Headless, Detach }`; `pub fn run_mode(headless: bool, detach: bool, stdout_is_terminal: bool) -> RunMode`
  - `impl ProgressEvent { pub fn log_line(&self) -> Option<String> }` — the strings `App` pushes to its event log today, moved here; `App` calls it instead of formatting inline

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn run_mode_follows_flags_then_terminal() {
    assert_eq!(run_mode(false, false, true), RunMode::Tui);
    assert_eq!(run_mode(false, false, false), RunMode::Headless);
    assert_eq!(run_mode(true, false, true), RunMode::Headless);
    assert_eq!(run_mode(false, true, true), RunMode::Detach);
}

#[test]
fn headless_and_detach_conflict() {
    assert!(Cli::try_parse_from([APP_NAME, "download", "a.torrent", "--headless", "--detach"]).is_err());
}

#[test]
fn log_lines_match_the_event_log_wording() {
    assert_eq!(ProgressEvent::TrackerPeers { count: 7 }.log_line().as_deref(), Some("Tracker returned 7 peers"));
    assert_eq!(ProgressEvent::PieceDownloaded.log_line(), None);
}
```

- [ ] **Step 2: Run — expect FAIL.** **Step 3: Implement.** **Step 4: Run `cargo test` — expect PASS.**
- [ ] **Step 5: Commit** `feat: choose TUI, headless or detached run mode`

### Task 4.2: Headless runner, signals and exit codes

**Files:**
- Create: `src/headless.rs`
- Modify: `src/main.rs`, `src/protocol/download_task.rs`

**Interfaces:**
- Consumes: `RunMode`, `log_line` (4.1); `PreparedDownload::run`, shutdown `watch` (3.5)
- Produces:
  - `#[derive(Debug, PartialEq)] pub enum Outcome { Completed, Stopped, Failed(String) }`; `PreparedDownload::run` returns `Outcome`
  - `pub fn exit_code(outcome: &Outcome) -> std::process::ExitCode` — `SUCCESS` for `Completed` and `Stopped`, `FAILURE` for `Failed`
  - `pub async fn run_headless(prepared: PreparedDownload) -> Outcome` — tracing to stdout unless `--log-file`; a task drains `ProgressEvent`s and logs each `log_line()` plus a progress line every 10 pieces; SIGINT (`tokio::signal::ctrl_c`) and SIGTERM (`tokio::signal::unix::signal(SignalKind::terminate())`) send `true` on the shutdown `watch`
  - `main` switches on `run_mode(.., std::io::stdout().is_terminal())`

- [ ] **Step 1: Write the failing test**

```rust
#[test]
fn only_failure_exits_non_zero() {
    assert_eq!(exit_code(&Outcome::Completed), ExitCode::SUCCESS);
    assert_eq!(exit_code(&Outcome::Stopped), ExitCode::SUCCESS);
    assert_eq!(exit_code(&Outcome::Failed("x".into())), ExitCode::FAILURE);
}
```

- [ ] **Step 2: Run — expect FAIL.** **Step 3: Implement.** **Step 4: Run `cargo test` — expect PASS.**
- [ ] **Step 5: Manual:** `cargo run -- download <debian> -d /tmp/out --headless` logs to stdout; `kill -TERM <pid>` exits 0 within a second and the state says `stopped`; `cargo run -- download <debian> -d /tmp/out | cat` runs headless automatically.
- [ ] **Step 6: Commit** `feat: headless mode with graceful SIGINT/SIGTERM shutdown`

### Task 4.3: Live fields and tracker events

**Files:**
- Modify: `src/protocol/state.rs`, `src/protocol/connection_manager.rs`, `src/protocol/tracker.rs`, `src/protocol/download_task.rs`

**Interfaces:**
- Produces:
  - `TorrentState` gains `#[serde(default)] pub download_rate: Option<u64>, #[serde(default)] pub peers_live: Option<usize>, #[serde(default)] pub pid: Option<u32>` (state files from Part 3 still load)
  - `StateRecorder::record(&mut self, have: &Bitfield, status: Status, live: Live, now: Instant)` with `pub struct Live { pub download_rate: Option<u64>, pub peers_live: usize }`; the manager keeps a `tui::stats::Throughput` for the rate
  - `TrackerRequest::with_event(&self, event: Event) -> Self` (derive `Clone`; make `Event` `pub`); the first announce sends `started`; completion and shutdown each send one announce with `completed` / `stopped`, bounded by `tokio::time::timeout(Duration::from_secs(2), ..)` and ignoring failures

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn a_part_three_state_file_still_loads() {
    let json = r#"{"version":1,"info_hash":"ab01","name":"n","destination":"/d","total_length":8,"piece_length":4,"piece_count":2,"have":"80","status":"stopped","updated_at":"2026-12-12T00:00:00Z"}"#;
    assert_eq!(serde_json::from_str::<TorrentState>(json).unwrap().pid, None);
}

#[test]
fn an_event_is_appended_to_the_announce_url() {
    let req = TrackerRequest::from("http://t/announce".into(), "%ab".into(), "id".into(), 6881, 8);
    assert!(req.with_event(Event::Stopped).announce_url().ends_with("&event=stopped"));
}
```

(Extract the URL building in `fetch_peer_info` into `pub fn announce_url(&self) -> String` to make it testable.)

- [ ] **Step 2: Run — expect FAIL.** **Step 3: Implement.** **Step 4: Run `cargo test` — expect PASS.**
- [ ] **Step 5: Commit** `feat: record rate, peers and pid; send tracker lifecycle events`

### Task 4.4: Detach

**Files:**
- Create: `src/detach.rs`
- Modify: `src/main.rs`

**Interfaces:**
- Produces:
  - `pub fn detached_argv(args: &DownloadArgs, state_dir: &Path, cwd: &Path) -> Vec<OsString>` — `["download", <abs torrent>, "--dest", <abs dest>, "--state-dir", <abs state_dir>, "--log-file", <abs log>, "--headless"]` plus `"--recheck"` when set; relative paths are joined onto `cwd`; the log is `--log-file` if given, else `<state_dir>/<APP_NAME>.log`
  - `pub fn spawn_detached(argv: Vec<OsString>) -> std::io::Result<u32>` — `Command::new(std::env::current_exe()?)`, stdin/stdout/stderr null, `.process_group(0)`, returns the child pid
  - `main` in `RunMode::Detach` prints `started <name> (pid <pid>); check with: <APP_NAME> status` and exits 0. `prepare` is **not** called in the parent (the child takes the lock); the parent only checks the torrent parses so typos fail in the foreground.

- [ ] **Step 1: Write the failing test**

```rust
#[test]
fn detached_argv_is_absolute_and_headless() {
    let args = DownloadArgs { torrent: "t.torrent".into(), dest: ".".into(), state_dir: None, log_file: None, recheck: true, headless: false, detach: true };
    let argv = detached_argv(&args, Path::new("/state"), Path::new("/work"));
    assert_eq!(argv, ["download", "/work/t.torrent", "--dest", "/work/.", "--state-dir", "/state", "--log-file",
        &format!("/state/{APP_NAME}.log"), "--headless", "--recheck"].map(OsString::from).to_vec());
}
```

- [ ] **Step 2: Run — expect FAIL.** **Step 3: Implement.** **Step 4: Run `cargo test` — expect PASS.**
- [ ] **Step 5: Manual:** `--detach` returns immediately; close the terminal; from a new terminal `pgrep -f <APP_NAME>` still shows it; the state file keeps updating.
- [ ] **Step 6: Commit** `feat: detach downloads into the background`

### Task 4.5: `status` command

**Files:**
- Create: `src/status.rs`
- Modify: `src/cli.rs`, `src/main.rs`

**Interfaces:**
- Consumes: `TorrentState`, `Status`, `load` (Part 3/4.3); `tui::stats::{format_rate}`
- Produces:
  - `Command::Status(StatusArgs)` with `StatusArgs { pub query: Option<String>, #[arg(long)] pub json: bool, #[arg(long)] pub state_dir: Option<PathBuf> }`
  - `pub fn load_all(state_dir: &Path) -> Vec<TorrentState>` (every `*.json` that loads; others skipped with a warning on stderr)
  - `pub fn matches(state: &TorrentState, query: &str) -> bool` (case-insensitive name substring, or info-hash prefix)
  - `#[derive(Debug, PartialEq)] pub enum Shown { Downloading, Interrupted, Stopped, Completed, Failed }`; `pub fn shown(state: &TorrentState, now: SystemTime) -> Shown` (`Interrupted` when `Downloading` and `updated_at` older than 15 s, or unparsable)
  - `pub fn render_table(states: &[TorrentState], now: SystemTime) -> String` — columns `NAME  PROGRESS  RATE  PEERS  STATUS` as in the spec; progress is `xx.x%  have/total`; rate and peers are `-` unless `Shown::Downloading`
  - `--json` prints `serde_json::to_string_pretty(&filtered)`; no matches prints `no downloads found in <dir>` and exits 0

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn a_fresh_downloading_state_is_downloading() { assert_eq!(shown(&state_updated_secs_ago(3), now()), Shown::Downloading); }

#[test]
fn a_stale_downloading_state_is_interrupted() { assert_eq!(shown(&state_updated_secs_ago(16), now()), Shown::Interrupted); }

#[test]
fn an_old_completed_state_stays_completed() {
    let mut s = state_updated_secs_ago(9999); s.status = Status::Completed;
    assert_eq!(shown(&s, now()), Shown::Completed);
}

#[test]
fn query_matches_name_case_insensitively_or_hash_prefix() {
    let s = state_named("Debian-13.iso", "8a19ff");
    assert!(matches(&s, "debian"));
    assert!(matches(&s, "8a1"));
    assert!(!matches(&s, "ubuntu"));
}

#[test]
fn table_shows_percentage_and_piece_counts() {
    let table = render_table(&[state_with_pieces(1920, 3136)], now());
    assert!(table.contains("61.2%"));
    assert!(table.contains("1920/3136"));
}

#[test]
fn load_all_skips_files_that_do_not_parse() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("bad.json"), "nope").unwrap();
    save_atomic(&state_named("ok", "ab01"), &StatePaths::new(dir.path(), "ab01")).unwrap();
    assert_eq!(load_all(dir.path()).len(), 1);
}
```

- [ ] **Step 2: Run — expect FAIL.** **Step 3: Implement.** **Step 4: Run `cargo test` — expect PASS.**
- [ ] **Step 5: Manual (spec "done when"):** detach a download, `status` shows it progressing; `kill -TERM` it, `status` shows `stopped`; `kill -9` another, after 15 s `status` shows `interrupted`; `status --json | jq length` works.
- [ ] **Step 6: Commit** `feat: status command reading per-torrent state files`

## Verification

Run after the last task, from a clean build. Every check must pass before shipping.

1. `cargo fmt --check` exits 0.
2. `cargo test` exits 0 with no failed or ignored-by-accident tests (only `rehash_downloaded_torrent` is `#[ignore]`d).
3. `cargo clippy --all-targets` reports no warnings in files this PR touched (`git diff --name-only origin/main`).
4. `cargo build --release` exits 0.
5. Headless: `target/release/<bin> download <debian> -d /tmp/p4-dest --state-dir /tmp/p4-state --headless` logs
   progress to stdout, no escape sequences in the output.
6. Auto-headless: the same command without `--headless`, piped through `| cat`, behaves identically.
7. SIGTERM: send `kill -TERM` to a headless download; it exits 0 within 2 s; `jq .status` is `"stopped"`; the log
   shows a `stopped` announce attempt. Rerun resumes.
8. Detach: `target/release/<bin> download <debian> -d /tmp/p4d-dest --state-dir /tmp/p4-state --detach` returns
   within 1 s printing the pid; the agent's shell exits; from a new shell, `kill -0 <pid>` succeeds and `updated_at`
   keeps advancing.
9. Status: `target/release/<bin> status --state-dir /tmp/p4-state` prints the table with the running download as
   `downloading` with a rate and peer count; `status debian` filters; `status --json | jq length` prints a number.
10. Interrupted: `kill -9` the detached pid, wait 16 s; `status` shows it as `interrupted`.
11. Empty state dir: `status --state-dir /tmp/p4-empty` prints `no downloads found in /tmp/p4-empty`, exits 0.
12. Completion: a headless download that finishes exits 0 and `status` shows `completed`; `cmp` passes.
13. A Plan 03 state file (without `pid`, `download_rate`, `peers_live`) still loads (unit test plus a real
    `/tmp/p3-state` file shown by `status`).

## Definition of Done

- [ ] Tasks 4.1–4.5 are complete, each its own commit.
- [ ] Every Verification check passed; output in the PR body.
- [ ] Exit codes: 0 for completed and stopped, 1 for failure, 2 for usage errors (evidence from steps 7, 12, and a
      failing case such as an unreachable tracker URL in a hand-made torrent).
- [ ] The TUI path is unchanged in behaviour (one TUI run under `script` in the PR evidence).

## Ship

- [ ] Push `phase-4a-headless-status`, open the PR titled `feat: headless mode and status command` with the Definition of Done checklist and the verification output
  in the body.
- [ ] Merge with `gh pr merge --squash --delete-branch` once every box above is ticked.
- [ ] Report the PR link and merge commit to the parent session.
