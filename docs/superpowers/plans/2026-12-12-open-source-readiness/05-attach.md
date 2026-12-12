# Part 5 — Attach the TUI (spec Phase 4b) — Implementation Plan

> **For agentic workers:** Read `00-overview.md` first: it holds the execution procedure, the Global Constraints and
> the Review Focus, which apply to every task here. Then read the spec section named below. REQUIRED SUB-SKILL:
> superpowers:subagent-driven-development (Opus orchestrator, Sonnet implementers and reviewers).
>
> **Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`, Phase 4b
> **Branch:** `phase-4b-attach` · **PR title:** `feat: attach the TUI to a running download` · **Depends on:** `phase-4a-headless-status` merged

### Task 5.1: Events on the wire

**Files:**
- Modify: `src/tui/mod.rs`
- Create: `src/protocol/control.rs` (register in `protocol/mod.rs`)

**Interfaces:**
- Produces:
  - `#[derive(Serialize, Deserialize)]` on `ProgressEvent`, `PeerRow`, `PeerPhase` (keep existing derives; add `Clone` to `ProgressEvent`)
  - `pub fn encode_line(event: &ProgressEvent) -> String` (JSON + `\n`); `pub fn decode_line(line: &str) -> Result<ProgressEvent, String>`

- [ ] **Step 1: Write the failing test**

```rust
#[test]
fn every_event_kind_round_trips() {
    let events = vec![
        ProgressEvent::Started { total_pieces: 3, piece_length: 4, output_path: "x".into(), already_have: 1 },
        ProgressEvent::Peers(vec![PeerRow { ip: "1.2.3.4".into(), phase: PeerPhase::Choked, available_pieces: 2, in_flight: Some(1) }]),
        ProgressEvent::HashMismatch { index: 9 },
        ProgressEvent::Failed { reason: "r".into() },
        ProgressEvent::Completed,
    ];
    events.iter().for_each(|e| {
        let line = encode_line(e);
        assert!(line.ends_with('\n') && !line.trim_end().contains('\n'));
        assert_eq!(format!("{:?}", decode_line(&line).unwrap()), format!("{e:?}"));
    });
}
```

- [ ] **Step 2–4:** run (FAIL) → implement → run (PASS).
- [ ] **Step 5: Commit** `feat: serialise progress events as JSON lines`

### Task 5.2: Event hub with snapshot

**Files:**
- Create: `src/protocol/hub.rs`
- Modify: `src/protocol/connection_manager.rs`, `src/protocol/download_task.rs`, `src/tui/app.rs`, `src/main.rs`, `src/headless.rs`

**Interfaces:**
- Produces:
  - All producers switch from `std::sync::mpsc::Sender<ProgressEvent>` to `tokio::sync::mpsc::UnboundedSender<ProgressEvent>` (same sync `send`); `App::new` takes `tokio::sync::mpsc::UnboundedReceiver<ProgressEvent>` (`try_recv` is unchanged in shape)
  - `pub struct Snapshot { started: Option<ProgressEvent>, downloaded: usize, peers: Option<ProgressEvent>, recent: VecDeque<ProgressEvent> }` with `pub fn apply(&mut self, event: &ProgressEvent)` and `pub fn replay(&self) -> Vec<ProgressEvent>`
  - `replay()` = `[Started { already_have: <started.already_have + downloaded>, .. }] ++ recent (events with a log_line, last EVENT_LOG_CAPACITY) ++ [latest Peers]`
  - `pub struct Hub { snapshot: Arc<Mutex<Snapshot>>, tx: tokio::sync::broadcast::Sender<ProgressEvent> }` with `pub fn spawn(rx: UnboundedReceiver<ProgressEvent>) -> Hub` (a task applies each event to the snapshot, then broadcasts) and `pub fn subscribe(&self) -> (Vec<ProgressEvent>, broadcast::Receiver<ProgressEvent>)` (taken under the same lock, so nothing falls between snapshot and stream). Broadcast capacity 1024.
  - The local TUI subscribes like any client, through a forwarder into an `UnboundedSender` feeding `App`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn replay_rebuilds_progress_and_keeps_only_the_latest_peers() {
    let mut s = Snapshot::default();
    s.apply(&started(10, 2));
    (0..3).for_each(|_| s.apply(&ProgressEvent::PieceDownloaded));
    s.apply(&ProgressEvent::Peers(vec![]));
    s.apply(&ProgressEvent::EndGame);
    s.apply(&ProgressEvent::Peers(vec![peer("1.1.1.1")]));
    let replay = s.replay();
    assert!(matches!(replay[0], ProgressEvent::Started { already_have: 5, .. }));
    assert!(replay.iter().any(|e| matches!(e, ProgressEvent::EndGame)));
    assert_eq!(replay.iter().filter(|e| matches!(e, ProgressEvent::Peers(_))).count(), 1);
}

#[test]
fn replay_before_start_is_empty() { assert!(Snapshot::default().replay().is_empty()); }

#[tokio::test]
async fn a_subscriber_gets_the_snapshot_then_live_events() {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let hub = Hub::spawn(rx);
    tx.send(started(10, 0)).unwrap();
    tokio::task::yield_now().await;
    let (replay, mut live) = hub.subscribe();
    assert_eq!(replay.len(), 1);
    tx.send(ProgressEvent::PieceDownloaded).unwrap();
    assert!(matches!(live.recv().await.unwrap(), ProgressEvent::PieceDownloaded));
}
```

- [ ] **Step 2–4:** run (FAIL) → implement → run `cargo test` (PASS). Manual: the local TUI still behaves exactly as before.
- [ ] **Step 5: Commit** `refactor: route progress events through a snapshotting hub`

### Task 5.3: Control socket server

**Files:**
- Modify: `src/protocol/control.rs`, `src/protocol/download_task.rs`

**Interfaces:**
- Consumes: `Hub::subscribe` (5.2), `encode_line` (5.1), `StatePaths.sock` (3.2)
- Produces:
  - `pub struct SocketGuard(PathBuf)` removing the file on `Drop`
  - `pub async fn serve(path: PathBuf, hub: Arc<Hub>) -> std::io::Result<SocketGuard>` — removes a stale file at `path` (safe: the caller holds the torrent lock), binds `tokio::net::UnixListener`, spawns an accept loop; each client task writes `replay` lines then live lines; on `RecvError::Lagged` it writes a fresh `replay`; on any write error the client task ends quietly
  - Every download (TUI or headless) calls `serve` after `prepare` and keeps the guard alive until it returns

- [ ] **Step 1: Write the failing tests** (tokio tests in a `tempfile::tempdir()`)

```rust
#[tokio::test]
async fn a_client_reads_the_snapshot_then_live_lines() {
    let (dir, tx, hub) = hub_in_tempdir();
    tx.send(started(10, 0)).unwrap();
    let _guard = serve(dir.path().join("x.sock"), hub).await.unwrap();
    let mut lines = connect_lines(dir.path().join("x.sock")).await;
    assert!(matches!(decode_line(&lines.next_line().await.unwrap().unwrap()).unwrap(), ProgressEvent::Started { .. }));
    tx.send(ProgressEvent::PieceDownloaded).unwrap();
    assert!(matches!(decode_line(&lines.next_line().await.unwrap().unwrap()).unwrap(), ProgressEvent::PieceDownloaded));
}

#[tokio::test]
async fn a_client_that_disconnects_does_not_stop_the_server() {
    let (dir, tx, hub) = hub_in_tempdir();
    tx.send(started(10, 0)).unwrap();
    let _guard = serve(dir.path().join("x.sock"), hub).await.unwrap();
    drop(connect_lines(dir.path().join("x.sock")).await);
    (0..2000).for_each(|_| tx.send(ProgressEvent::PieceDownloaded).unwrap());
    let mut again = connect_lines(dir.path().join("x.sock")).await;
    assert!(again.next_line().await.unwrap().is_some());
}

#[tokio::test]
async fn the_socket_file_is_removed_when_the_guard_drops() {
    let (dir, _tx, hub) = hub_in_tempdir();
    drop(serve(dir.path().join("x.sock"), hub).await.unwrap());
    assert!(!dir.path().join("x.sock").exists());
}

#[tokio::test]
async fn a_stale_socket_file_is_replaced() {
    let (dir, _tx, hub) = hub_in_tempdir();
    std::fs::write(dir.path().join("x.sock"), b"").unwrap();
    assert!(serve(dir.path().join("x.sock"), hub).await.is_ok());
}
```

- [ ] **Step 2–4:** run (FAIL) → implement → run (PASS).
- [ ] **Step 5: Commit** `feat: stream progress to attached clients over a Unix socket`

### Task 5.4: `attach` command

**Files:**
- Create: `src/attach.rs`
- Modify: `src/cli.rs`, `src/main.rs`, `src/tui/app.rs`, `src/tui/summary.rs`

**Interfaces:**
- Consumes: `load_all`, `matches`, `shown` (4.5); `decode_line` (5.1); `StatePaths` (3.2); `App` (5.2 signature)
- Produces:
  - `Command::Attach(AttachArgs)` with `AttachArgs { pub query: Option<String>, #[arg(long)] pub state_dir: Option<PathBuf> }`
  - `pub fn pick_target(states: &[TorrentState], query: Option<&str>, now: SystemTime) -> Result<TorrentState, String>` — candidates are `Shown::Downloading` and matching; zero → `Err("no running download matches")`; more than one → `Err` listing `name (hash prefix)` per line
  - `ExitReason::Detached` (set when `Esc` is pressed in attach mode) and `ExitReason::Disconnected` (set when `try_recv` reports `Disconnected` without a prior `Completed`); `App::new_attached(rx, started_at)` sets a flag so `Esc` yields `Detached`, not `Quit`; summaries read "Detached; the download keeps running" and "The download is no longer running"
  - `attach` connects to `paths.sock`, a reader task decodes lines into an `UnboundedSender`, `App::run` draws; the download is never signalled

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn one_running_match_is_picked() {
    let states = [running("debian", "8a19"), completed("ubuntu", "77aa")];
    assert_eq!(pick_target(&states, None, now()).unwrap().info_hash, "8a19");
}

#[test]
fn several_running_matches_are_listed_not_guessed() {
    let err = pick_target(&[running("debian", "8a19"), running("ubuntu", "77aa")], None, now()).unwrap_err();
    assert!(err.contains("debian") && err.contains("ubuntu"));
}

#[test]
fn nothing_running_is_an_error() { assert!(pick_target(&[completed("ubuntu", "77aa")], None, now()).is_err()); }

#[test]
fn a_closed_stream_without_completion_reads_as_disconnected() {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut app = App::new_attached(rx, Instant::now());
    tx.send(started(10, 2)).unwrap();
    drop(tx);
    app.apply_pending_events(Instant::now());
    assert!(app.summary(Instant::now()).lines().iter().any(|l| l.contains("no longer running")));
}
```

- [ ] **Step 2–4:** run (FAIL) → implement → run `cargo test` (PASS).
- [ ] **Step 5: Manual (spec "done when"):** `download <debian> --detach`, `attach` shows peers and the event log; `Esc` returns to the shell and `status` still shows it downloading; attach again works; two terminals can attach at once; when it completes, the attached TUI shows the completed summary.
- [ ] **Step 6: Commit** `feat: attach the TUI to a running download`

## Verification

Run after the last task, from a clean build. Every check must pass before shipping.

1. `cargo fmt --check` exits 0.
2. `cargo test` exits 0 with no failed or ignored-by-accident tests (only `rehash_downloaded_torrent` is `#[ignore]`d).
3. `cargo clippy --all-targets` reports no warnings in files this PR touched (`git diff --name-only origin/main`).
4. `cargo build --release` exits 0.
5. Detach a Debian download into `/tmp/p5-dest` with `--state-dir /tmp/p5-state`; `ls /tmp/p5-state/*.sock` exists.
6. Attach and detach: `(sleep 10; printf '\033') | timeout 30 script -qec "target/release/<bin> attach --state-dir /tmp/p5-state" /dev/null`
   draws the dashboard (the captured output contains the peer table header and a non-zero piece count) and exits
   with the "Detached; the download keeps running" summary; `status` still shows `downloading` afterwards.
7. Two clients: run two attaches concurrently (two background `script` runs); both receive frames; killing one
   (`kill -9`) leaves the other and the download running.
8. Ambiguity: detach a second torrent (Ubuntu) into the same state dir; bare `attach` lists both and exits 1;
   `attach debian` attaches.
9. Stop while attached: `kill -TERM` the download while a client is attached; the client exits with
   "The download is no longer running"; the `.sock` file is gone.
10. Completion while attached: the attached TUI shows the completed summary; `cmp` passes.
11. No running download: `attach --state-dir /tmp/p5-empty; echo "exit=$?"` → `no running download matches`, `exit=1`.

## Definition of Done

- [ ] Tasks 5.1–5.4 are complete, each its own commit.
- [ ] Every Verification check passed; output in the PR body.
- [ ] Review Focus #5 is covered by `a_client_that_disconnects_does_not_stop_the_server` and verification step 7.
- [ ] The local TUI (plain `download` in a terminal) behaves exactly as in Plan 04 (one run in the evidence).
- [ ] No `std::sync::mpsc` remains in the progress path (`grep -rn "std::sync::mpsc" src` is empty).

## Ship

- [ ] Push `phase-4b-attach`, open the PR titled `feat: attach the TUI to a running download` with the Definition of Done checklist and the verification output
  in the body.
- [ ] Merge with `gh pr merge --squash --delete-branch` once every box above is ticked.
- [ ] Report the PR link and merge commit to the parent session.
