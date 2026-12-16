# Part 1 — CLI (spec Phase 1) — Implementation Plan

> **For agentic workers:** Read `00-overview.md` first: it holds the execution procedure, the Global Constraints and
> the Review Focus, which apply to every task here. Then read the spec section named below. REQUIRED SUB-SKILL:
> superpowers:subagent-driven-development (Opus orchestrator, Sonnet implementers and reviewers).
>
> **Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`, Phase 1
> **Branch:** `phase-1-cli` · **PR title:** `feat: CLI with download subcommand` · **Depends on:** nothing

### Task 1.1: Argument parsing and path resolution

**Files:**
- Create: `src/cli.rs`
- Modify: `Cargo.toml` (add `clap`, `rust-version`), `src/main.rs` (add `mod cli;`)

**Interfaces:**
- Produces:
  - `pub const APP_NAME: &str`
  - `#[derive(Parser)] pub struct Cli { #[command(subcommand)] pub command: Command }` with `#[command(version, about)]`
  - `#[derive(Subcommand)] pub enum Command { Download(DownloadArgs) }`
  - `#[derive(Args, Clone)] pub struct DownloadArgs { pub torrent: PathBuf, #[arg(short, long, default_value = ".")] pub dest: PathBuf, #[arg(long)] pub state_dir: Option<PathBuf>, #[arg(long)] pub log_file: Option<PathBuf> }`
  - `pub fn state_dir_env_var() -> String`
  - `pub fn resolve_state_dir(flag: Option<PathBuf>, env: Option<OsString>, xdg_state_home: Option<OsString>, home: Option<OsString>) -> Result<PathBuf, String>` (pure: no env reads, no fs)
  - `pub fn state_dir_from_env(flag: Option<PathBuf>) -> Result<PathBuf, String>` (reads the three env vars, calls `resolve_state_dir`, creates the dir)

- [x] **Step 1: Write the failing tests**

```rust
#[test]
fn download_requires_a_torrent() {
    assert!(Cli::try_parse_from([APP_NAME, "download"]).is_err());
}

#[test]
fn dest_defaults_to_current_dir() {
    let Command::Download(args) = Cli::try_parse_from([APP_NAME, "download", "a.torrent"]).unwrap().command;
    assert_eq!(args.dest, PathBuf::from("."));
    assert_eq!(args.state_dir, None);
}

#[test]
fn short_dest_flag_is_accepted() {
    let Command::Download(args) = Cli::try_parse_from([APP_NAME, "download", "a.torrent", "-d", "/tmp/out"]).unwrap().command;
    assert_eq!(args.dest, PathBuf::from("/tmp/out"));
}

#[test]
fn flag_beats_env_beats_xdg_beats_home() {
    let some = |s: &str| Some(OsString::from(s));
    assert_eq!(resolve_state_dir(Some("/f".into()), some("/e"), some("/x"), some("/h")).unwrap(), PathBuf::from("/f"));
    assert_eq!(resolve_state_dir(None, some("/e"), some("/x"), some("/h")).unwrap(), PathBuf::from("/e"));
    assert_eq!(resolve_state_dir(None, None, some("/x"), some("/h")).unwrap(), PathBuf::from("/x").join(APP_NAME));
    assert_eq!(resolve_state_dir(None, None, None, some("/h")).unwrap(), PathBuf::from("/h/.local/state").join(APP_NAME));
}

#[test]
fn no_home_and_no_override_is_an_error() {
    assert!(resolve_state_dir(None, None, None, None).is_err());
}

#[test]
fn env_var_name_is_derived_from_the_binary_name() {
    assert!(state_dir_env_var().ends_with("_STATE_DIR"));
    assert!(!state_dir_env_var().contains('-'));
}
```

- [x] **Step 2: Run `cargo test cli::tests` — expect compile failure (module missing).**
- [x] **Step 3: Implement `src/cli.rs` per the Interfaces block.** Every `#[arg]` gets a doc comment-free `help = "..."` that states its default (clap shows `[default: .]` for `dest` automatically; for `state_dir` the help text names the env var and the XDG fallback).
- [x] **Step 4: Run `cargo test cli::tests` — expect PASS. Run `cargo run -- --help` and `cargo run -- download --help`; every argument is listed with its default.**
- [x] **Step 5: Commit** `feat: add clap CLI with download subcommand and state dir resolution`

### Task 1.2: Bencode decoding returns errors

**Files:**
- Modify: `src/protocol/bencode.rs`, `src/protocol/tracker.rs` (call site), `src/protocol/download_task.rs` (call site)

**Interfaces:**
- Produces: `pub fn decode_dict(slice: Vec<u8>) -> Result<BencodedDictionary, String>`; the private `parse_*` helpers return `Result<(usize, T, Vec<u8>), String>` and use `slice.get(..)` instead of indexing, `.parse()` errors mapped instead of `unwrap`.

- [x] **Step 1: Write the failing tests** in `bencode.rs`

```rust
#[test]
fn empty_input_is_an_error() { assert!(Bencode::decode_dict(vec![]).is_err()); }

#[test]
fn truncated_dictionary_is_an_error() { assert!(Bencode::decode_dict(b"d4:name3:ab".to_vec()).is_err()); }

#[test]
fn string_length_past_the_end_is_an_error() { assert!(Bencode::decode_dict(b"d4:name99:abce".to_vec()).is_err()); }

#[test]
fn non_numeric_integer_is_an_error() { assert!(Bencode::decode_dict(b"d1:ai1x2ee".to_vec()).is_err()); }

#[test]
fn arbitrary_binary_is_an_error() { assert!(Bencode::decode_dict(vec![0x7f, 0x45, 0x4c, 0x46, 0x02]).is_err()); }

#[test]
fn a_valid_dictionary_still_decodes() {
    let dict = Bencode::decode_dict(b"d4:name3:abc6:lengthi42ee".to_vec()).unwrap();
    assert_eq!(dict.get("length").unwrap().try_into_int().unwrap(), 42);
}
```

- [x] **Step 2: Run `cargo test bencode::tests` — expect the error tests to FAIL (panic).**
- [x] **Step 3: Convert the decoder to `Result`; update both call sites to propagate (`?` in `DownloadTask`, `TrackerResponse::Failure(err)` in `fetch_peer_info`).**
- [x] **Step 4: Run `cargo test` — expect PASS.**
- [x] **Step 5: Commit** `fix: return errors from bencode decoding instead of panicking`

### Task 1.3: Prepare-then-run download, wired to the CLI

**Files:**
- Modify: `src/main.rs`, `src/protocol/download_task.rs`, `src/tui/mod.rs`, `src/tui/app.rs`, `src/tui/summary.rs`

**Interfaces:**
- Consumes: `Cli`, `DownloadArgs`, `state_dir_from_env` (Task 1.1); `decode_dict -> Result` (Task 1.2)
- Produces:
  - `pub struct PreparedDownload` (private fields: parsed `TorrentFile`, output root `PathBuf`, `FileSerializer`)
  - `impl DownloadTask { pub fn prepare(torrent: &Path, dest: &Path) -> Result<PreparedDownload, String> }` — reads, parses, opens storage; all user errors return `Err` with a message naming the path
  - `impl PreparedDownload { pub async fn run(self, progress_tx: Sender<ProgressEvent>) }`
  - `ProgressEvent::Failed { reason: String }`, sent when the initial tracker announce fails or is refused
  - `ExitReason::Failed(String)`; `App` sets it on `Failed`; `Summary::lines` prints the reason
  - `main` exits with `std::process::ExitCode::FAILURE` on a prepare error or `ExitReason::Failed`

- [x] **Step 1: Write the failing tests**

```rust
#[test]
fn preparing_a_missing_torrent_names_the_path() {
    let err = DownloadTask::prepare(Path::new("/nope/x.torrent"), Path::new(".")).unwrap_err();
    assert!(err.contains("/nope/x.torrent"));
}

#[test]
fn preparing_a_non_torrent_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fake.torrent");
    std::fs::write(&path, b"\x7fELF not a torrent").unwrap();
    assert!(DownloadTask::prepare(&path, dir.path()).is_err());
}
```

In `app.rs` tests (add the module if absent):

```rust
#[test]
fn a_failed_event_ends_the_app_with_the_reason() {
    let (tx, rx) = std::sync::mpsc::channel();
    let mut app = App::new(rx, Instant::now());
    tx.send(ProgressEvent::Failed { reason: "tracker refused".into() }).unwrap();
    app.apply_pending_events(Instant::now());
    assert!(app.summary(Instant::now()).lines().iter().any(|l| l.contains("tracker refused")));
}
```

- [x] **Step 2: Run `cargo test` — expect FAIL.** Add `tempfile` to `[dev-dependencies]`.
- [x] **Step 3: Implement.** `main` parses `Cli`, resolves the state dir, initialises tracing to `--log-file` or `<state-dir>/<APP_NAME>.log`, calls `prepare` *before* `ratatui::init()`, prints `error: <msg>` to stderr and returns `ExitCode::FAILURE` on `Err`. Remove `DEFAULT_TORRENT`. Output path is `<dest>/<info.name>`. Replace the `expect`s and `panic!`s in `download_task.rs` that are reachable from user input.
- [x] **Step 4: Run `cargo test` — expect PASS. Manual: `cargo run -- download /home/srbenda/Documents/projects/bittorrent-protocol/torrents/debian-13.2.0-amd64-netinst.iso.torrent -d /tmp/out` downloads into `/tmp/out`; `ls` shows no new file in the repo root; `cargo run -- download README.md; echo $?` prints one error line and `1`.**
- [x] **Step 5: Commit** `feat: download into --dest, log to the state dir, fail cleanly on bad input`

## Verification

Run after the last task, from a clean build. Every check must pass before shipping.

1. `cargo fmt --check` exits 0.
2. `cargo test` exits 0 with no failed or ignored-by-accident tests (only `rehash_downloaded_torrent` is `#[ignore]`d).
3. `cargo clippy --all-targets` reports no warnings in files this PR touched (`git diff --name-only origin/main`).
4. `cargo build --release` exits 0.
5. `cargo run --release -- --help` and `cargo run --release -- download --help` list `TORRENT`, `-d/--dest`,
   `--state-dir`, `--log-file`, `-h`, `-V`, each with its default or env var in the help text.
6. `cargo run --release -- -V` prints the crate version.
7. Full download, no files in the repo:
   `git status --porcelain > /tmp/p1-before; timeout 1800 script -qec "target/release/<bin> download /home/srbenda/Documents/projects/bittorrent-protocol/torrents/debian-13.2.0-amd64-netinst.iso.torrent -d /tmp/p1-dest --state-dir /tmp/p1-state" /dev/null; git status --porcelain | diff /tmp/p1-before -`
   finishes with the completed summary, the diff is empty, and
   `cmp /tmp/p1-dest/debian-13.2.0-amd64-netinst.iso /home/srbenda/Documents/projects/bittorrent-protocol/debian-13.2.0-amd64-netinst.iso` exits 0.
8. `/tmp/p1-state/<bin>.log` exists and is non-empty.
9. Bad input: `target/release/<bin> download README.md; echo "exit=$?"` prints exactly one `error:` line naming
   `README.md` and `exit=1`; no panic message, no TUI drawn.
10. Missing input: `target/release/<bin> download /nope.torrent; echo "exit=$?"` → one line naming the path, `exit=1`.
11. Missing argument: `target/release/<bin> download; echo "exit=$?"` → clap usage error, `exit=2`.

## Definition of Done

- [ ] Tasks 1.1–1.3 are complete, each its own commit with a conventional message.
- [ ] Every Verification check passed; its output is in the PR body.
- [ ] `DEFAULT_TORRENT` and the hardcoded `./bittorrent.log` are gone (`grep -rn "DEFAULT_TORRENT\|bittorrent.log" src` is empty).
- [ ] No `expect`/`unwrap`/`panic!` reachable from a user-supplied torrent path or file content in `main.rs`,
      `download_task.rs`, or `bencode.rs`.
- [ ] Review Focus #1 is covered by `preparing_a_non_torrent_is_an_error` and the bencode error tests.
- [ ] The binary name appears only via `APP_NAME`.

## Ship

- [ ] Push `phase-1-cli`, open the PR titled `feat: CLI with download subcommand` with the Definition of Done checklist and the verification output
  in the body.
- [ ] Merge with `gh pr merge --squash --delete-branch` once every box above is ticked.
- [ ] Report the PR link and merge commit to the parent session.
