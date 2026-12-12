# Open-source readiness: CLI, multi-file, resume, headless mode, docs, releases

Status: draft, awaiting approval
Date: 2026-12-12

`NAME` stands for the project name throughout. The name is not chosen yet; it will be a Roman deity in line with
the homelab hosts (vulcan, minerva, mercury, janus, genius). Candidates so far: Portunus, Mellona, Annona.

## Why

1. **Open source.** The repository is already public on GitHub, but it reads as a personal experiment: a hardcoded
   default torrent, a log file dropped in the working directory, a three-line README, a misspelled crate name
   (`bittorent-protocol`), and no releases. Someone landing on it should be able to install a binary, run it, and know
   exactly what it can and cannot do.
2. **Homelab.** The client should eventually run on `srbenda-server`, one container per download, with finished files
   landing somewhere vulcan (Jellyfin) can see. That deployment is a later phase, but every phase here should keep it
   possible: no TTY assumptions, configurable paths, survives `docker stop`, scriptable status.

## Goals

- Download multi-file torrents, not just single-file ones.
- A real CLI: destination directory, state directory, `-h/--help`, `-V/--version`, subcommands.
- Persist progress in a JSON file and resume from it after a crash, `Ctrl-C`, or `docker stop`.
- Run headless (foreground without a TUI, or detached in the background), check on it with a one-shot `status`
  command, and attach the existing TUI to a running download at any time.
- A README covering install, usage, what the client supports from the protocol, and what it lacks compared with a
  competitive downloader.
- Automated releases with release-please, publishing prebuilt binaries.

## Non-goals (for this spec)

- Seeding / uploading, magnet links, DHT, PEX, UDP trackers. They go in the README's "missing" list, not in this work.
- Managing many torrents from one long-running process (a queue, a web UI). See Approaches.
- The homelab deployment itself (Dockerfile, compose stack, Ansible role). Listed under Later.
- Windows support.

## Anti-goals

- A breaking CLI between phases. Subcommands are introduced in Phase 1 so later phases only add to them.
- Losing or corrupting downloaded data on resume. If the state file and the files on disk disagree, re-hash rather
  than trust either.
- Writing outside the destination directory. Torrent files are untrusted input.
- State that only lives in memory. Anything `status` or `attach` needs must be recoverable from disk or the socket.

## Constraints

- Rust 2024 edition, tokio, ratatui, as today. New dependencies expected: `clap` (derive), `serde`, `serde_json`.
- The user's global coding style: functional patterns, self-documenting code, no comments.
- Linux first; macOS should build. The container target is static Linux (musl).
- Each phase is implemented in its own session, so each phase below states the files it touches, what it depends on,
  and when it is done.

## Approaches

The open design question was how the headless mode is structured. Three options were considered:

| Approach | How it works | Trade-off |
|---|---|---|
| **A. One process per torrent** (chosen) | Each download is its own process. It writes a JSON state file (which is also the resume file) and serves a Unix socket next to it. `status` reads the JSON files; `attach` connects to the socket. | Matches "one container per download" exactly. No central daemon to manage. Multi-torrent orchestration is left to the caller (shell, compose, n8n). |
| B. One long-running daemon managing many torrents | A transmission-style daemon with a queue and an RPC API; the CLI is a client of it. | The most competitive shape, but a large redesign (queueing, shared bandwidth, RPC surface) and it fights the per-container model. |
| C. State file only, no socket | Headless process writes JSON; `status` reads it; an "attach" TUI polls the JSON. | Cheapest, but the TUI loses the live peer table and event log, which are what make it worth attaching to. |

**Decision (Claude's call, open to veto):** A, built in two steps: the JSON state file and `status` first (which is
approach C and is needed for resume anyway), then the Unix socket for `attach`. B is recorded under Later.

## Current state (what the phases touch)

- `src/main.rs`: takes an optional positional torrent path, falls back to `DEFAULT_TORRENT`, writes `./bittorrent.log`
  in the working directory, always runs the TUI.
- `src/protocol/torrent_file.rs`: `Info.files` is parsed as a single dictionary with a string `path`. BEP 3 defines
  `files` as a **list** of dictionaries, and each `path` as a **list** of path segments. Multi-file torrents therefore
  fail to parse.
- `src/protocol/download_task.rs`: `info.length.expect(...)` / `panic!` for multi-file; `length.unwrap()` feeds both
  `PieceLayout` and the tracker's `left`.
- `src/protocol/file_serializer.rs`: one `File`, writes each piece at `index * piece_length`.
- `src/protocol/piece_layout.rs`: needs only the total length; unchanged by multi-file.
- `src/protocol/connection_manager.rs`: owns the `Bitfield` of downloaded pieces and calls `save_piece` on a verified
  piece. Sends `ProgressEvent`s over `std::sync::mpsc`.
- `src/tui/app.rs`: `App` consumes a `Receiver<ProgressEvent>`; it does not care where events come from.
- `src/protocol/tracker.rs`: an `Event` enum (started/stopped/completed) exists but is never sent.
- No `.github/`, no LICENSE.

## Phases

Order: 1 → 2 → 3 → 4a → 4b → 5, with 6 able to start any time after the name is chosen.

**Delivery:** each phase below is exactly one PR, with its own plan in
`docs/superpowers/plans/2026-12-12-open-source-readiness/`. A phase's PR is opened and merged only after that plan's
verification passes and its definition of done is met; the next phase starts from the merged `main`.

### Phase 1: CLI

**Depends on:** nothing. **Touches:** `Cargo.toml`, `src/main.rs`, a new `src/cli.rs`, `src/protocol/download_task.rs`
(take paths as parameters instead of using `info.name` as a relative path).

Interface after this phase (later phases add flags and subcommands, never rename):

```
NAME download <TORRENT> [-d, --dest <DIR>] [--state-dir <DIR>] [--log-file <PATH>]
NAME -h | --help
NAME -V | --version
```

- `clap` derive with subcommands. `download` is the only subcommand for now; `status` and `attach` arrive in Phase 4.
- `--dest` defaults to the current directory. The download is written to `<dest>/<info.name>`.
- `--state-dir` defaults to `$XDG_STATE_HOME/NAME`, falling back to `~/.local/state/NAME`. Also settable with the
  `NAME_STATE_DIR` environment variable (containers set env vars more easily than flags). Created if missing.
- Logs go to `--log-file` if given, otherwise `<state-dir>/NAME.log`. Phase 4a adds stdout logging for headless.
- `DEFAULT_TORRENT` is removed; a missing torrent argument is a usage error.
- User errors (unreadable torrent, unparsable torrent, unwritable destination) print a one-line message and exit
  non-zero instead of panicking. `color-eyre` is already a dependency.
- Help text describes each argument and its default. `--version` reads from `Cargo.toml`.

**Done when:** `NAME download x.torrent -d /tmp/out` downloads into `/tmp/out`, no file is written to the working
directory, `-h` lists every argument with its default, and a bad path exits non-zero with a readable message.

### Phase 2: Multi-file torrents

**Depends on:** Phase 1 (destination). **Touches:** `torrent_file.rs`, `file_serializer.rs` (likely renamed to
`storage.rs`), `download_task.rs`, `tracker.rs` call site, tests.

- **Metainfo model.** `Info` carries either a single length or a list of files, e.g. an enum
  `Layout::Single { length } | Layout::Multi { files: Vec<FileEntry> }` with `FileEntry { length, path: Vec<String> }`.
  `Info::total_length()` is the single length or the sum. `PieceLayout` and the tracker's `left` use it.
- **Paths.** Single-file: `<dest>/<name>`. Multi-file: `<dest>/<name>/<path segments...>`.
- **Path safety.** `name` and every path segment must be non-empty and must not be `.` or `..`, contain `/`, `\`, or
  NUL, or be absolute. A torrent that violates this is rejected with an error naming the bad entry. Rejecting rather
  than rewriting is Claude's call: it is simpler and never silently changes where data lands.
- **Storage.** Pieces span file boundaries: the files form one continuous byte stream. The core is a pure function
  from `(files, offset, len)` to the list of `(file index, offset in file, range in the piece buffer)` spans that
  `save_piece` writes. It is unit-tested on its own.
- Every file is created up front at its full length as a sparse file (`File::set_len`). Zero-length files are created
  empty. Parent directories are created.
- `Storage::read_piece(index)` is added now, because Phase 3's recheck needs to read pieces back.
- The TUI's `Started { output_path }` shows the root path (the file, or the multi-file directory).

**Tests:** span mapping (a piece entirely inside one file, across two files, across three including a zero-length
one, the ragged final piece), path rejection cases, and parsing a small multi-file metainfo written in the test as
literal bencode bytes (the project has a decoder but no encoder).

**Done when:** a real multi-file torrent downloads completely, and every file matches what another client produces
(or re-hashing every piece through `read_piece` passes). Single-file torrents still work.

### Phase 3: Persistent progress and resume

**Depends on:** Phase 2 (`read_piece`, the files list). **Touches:** a new `src/protocol/state.rs`,
`connection_manager.rs` (seed its bitfield; trigger saves), `download_task.rs`, `Cargo.toml` (serde).

**Location.** Per torrent, inside the state directory, keyed by the lowercase hex info-hash:

```
<state-dir>/<info-hash>.json      progress, read by resume and by `status`
<state-dir>/<info-hash>.torrent   copy of the metainfo, so resume works even if the original file moved
<state-dir>/<info-hash>.lock      exclusive lock while a process is downloading this torrent
```

**State file (version 1):**

```json
{
  "version": 1,
  "info_hash": "8a19…",
  "name": "debian-13.2.0-amd64-netinst.iso",
  "destination": "/srv/downloads",
  "total_length": 822083584,
  "piece_length": 262144,
  "piece_count": 3136,
  "have": "ffff…",
  "status": "downloading",
  "updated_at": "2026-12-12T18:04:11Z"
}
```

- `have` is the bitfield as a hex string: compact, readable, no extra dependency.
- `status` is one of `downloading`, `stopped`, `completed`, `failed`. Phase 4a adds live fields (rate, peers).
- **Writes are atomic:** write `<info-hash>.json.tmp`, then rename it over the original.
- **Writes are throttled:** at most once every 5 seconds while downloading, plus immediately on completion, on a
  clean quit, and on SIGINT/SIGTERM (Phase 4a wires up the signals).
- **Locking:** the process holds an exclusive lock on `<info-hash>.lock` (`std::fs::File::try_lock`) for its whole
  life. A second `download` of the same torrent exits with "already running".

**Resume rules:**

1. No state file: fresh download.
2. State file present, info-hash and destination match, every file exists with its expected length: trust `have`,
   seed `ConnectionManager`'s bitfield from it, and download only the missing pieces.
3. State file present but a file is missing or the wrong size, or the destination differs: recheck (re-hash every
   piece from disk via `read_piece`) and rebuild `have` from the result.
4. `NAME download --recheck` forces step 3.

Partially received pieces are not saved; a piece is the unit of progress.

The TUI starts from the resumed count: `ProgressEvent::Started` gains an `already_have: usize` field so the progress
bar and ETA are right. Throughput counts only bytes received in this run.

**Tests:** JSON round-trip, an atomic write leaves either the old or the new file (never a partial one), resume
skips pieces marked in `have`, and a truncated file triggers a recheck.

**Done when:** killing the process halfway through a download and starting it again with the same command continues
from where it was, and the finished files are byte-identical to a download that was never interrupted.

### Phase 4a: Headless mode and `status`

**Depends on:** Phase 3 (the state file is what `status` reads). **Touches:** `main.rs`, `cli.rs`, `state.rs`
(live fields), `connection_manager.rs` (shutdown), a new `src/status.rs`.

```
NAME download <TORRENT> [--headless | --detach] ...
NAME status [<QUERY>] [--json] [--state-dir <DIR>]
```

- **`--headless`:** run in the foreground without the TUI. Logs go to stdout (container-friendly) unless
  `--log-file` is set. This is how the client runs in a container.
- If stdout is not a terminal (`std::io::IsTerminal`), `download` behaves as `--headless` automatically, so
  `docker run` without `-t` just works.
- **`--detach`:** spawn the same binary with `--headless` as a background process in its own process group
  (`std::os::unix::process::CommandExt::process_group(0)`, so closing the terminal does not kill it), with stdin
  closed and logs going to the log file. The child gets absolute paths for the torrent, destination and state
  directory, since its working directory is not guaranteed. Print the info-hash and how to check on it, then exit 0.
  No extra crate.
- **Signals:** SIGINT and SIGTERM flush the state file with `status: "stopped"` and exit 0. Without this,
  `docker stop` loses up to 5 seconds of progress.
- **Completion:** with no seeding yet, a headless download exits 0 when complete (`status: "completed"`), so a
  per-download container stops by itself. Exit codes: 0 completed or stopped by signal, non-zero on failure.
- **Tracker events:** send `started` on the first announce, `completed` on completion, and `stopped` on shutdown.
  The enum already exists. Cheap and polite; drop it from the phase if it gets in the way.
- **Live fields in the state file:** `download_rate` (bytes/s over the last few seconds), `peers_live`, `pid`.
- **`status`:** reads every `<info-hash>.json` in the state directory and prints one row per torrent:

  ```
  NAME                               PROGRESS        RATE      PEERS  STATUS
  debian-13.2.0-amd64-netinst.iso    61.2%  1920/3136  4.1 MB/s  23     downloading
  Bleach S01E42 [1080p]              100%   ...        -         -      completed
  ubuntu-25.10-desktop-amd64.iso     12.0%  2610/21754 -         -      interrupted
  ```

  - `QUERY` filters by name substring or info-hash prefix.
  - **Interrupted:** a state file that says `downloading` but whose `updated_at` is older than 3 write intervals is
    shown as `interrupted`. This works across containers where a pid check would not.
  - `--json` prints the state files as a JSON array, for scripts (for example an n8n workflow on janus later).

**Done when:** a `--detach`ed download survives closing the terminal; `status` shows it progressing;
`kill -TERM` stops it with the state saved and `status` shows `stopped`; running the same `download` again resumes.

### Phase 4b: Attach the TUI to a running download

**Depends on:** Phase 4a. **Touches:** `tui/mod.rs` (serde on `ProgressEvent` and `PeerRow`), a new
`src/protocol/control.rs` (socket server), `main.rs`/`cli.rs` (the `attach` subcommand), the event plumbing in
`download_task.rs` / `connection_manager.rs`.

```
NAME attach [<QUERY>] [--state-dir <DIR>]
```

- Every download, headless or not, listens on `<state-dir>/<info-hash>.sock`, removed on exit.
- **Wire format:** newline-delimited JSON, one `ProgressEvent` per line, server to client only.
- **Fan-out:** today events go over a single `std::sync::mpsc` to the in-process TUI. Events now go to a hub that
  keeps an up-to-date snapshot and broadcasts to every attached client (`tokio::sync::broadcast`), plus the local TUI
  if there is one.
- **Snapshot on connect:** a newly attached client first receives enough events to rebuild the current screen
  (`Started` with `already_have`, the current piece count, the latest `Peers`, end-game state, the recent event log),
  then the live stream. How the snapshot is represented (replayed events or one `Snapshot` event) is left to the
  builder.
- **Client:** `attach` reads lines from the socket, decodes them, and feeds them into a `std::sync::mpsc` channel,
  so `tui::app::App` is reused unchanged.
- **Quitting:** the quit key (`Esc` today) in an attached TUI closes only the TUI; the download continues. In a
  foreground `download` it keeps today's behaviour (stop the download, save state).
- `QUERY` behaves as in `status`. If it matches more than one running torrent, list them and exit non-zero.
- Several clients may attach at once.

**Done when:** `NAME download x.torrent --detach`, then `NAME attach`, shows the live dashboard with peers and log;
quitting it leaves the download running; attaching again works.

### Phase 5: README and project hygiene

**Depends on:** ideally 1–4, so it documents the real interface; it can be drafted earlier and updated.
**Touches:** `README.md`, `LICENSE-*`, `CONTRIBUTING.md` (short), `.gitignore`.

README sections:

1. What it is, in two sentences, and a screenshot or recording of the TUI.
2. Install: prebuilt binary from Releases (after Phase 6), or `cargo install --git …`, or build from source.
3. Usage: `download`, `status`, `attach`, flags, defaults, where the state and logs live, resume behaviour.
4. Running in a container: headless, env vars, the volumes to mount (destination and state).
5. **Protocol support**, as a table with BEP numbers. From the code today:
   - Supported: bencode and metainfo (BEP 3), single- and multi-file (after Phase 2); HTTP tracker announce with
     compact peer lists (BEP 23) and periodic re-announce; peer wire handshake and every BEP 3 message; request
     pipelining; rarest-first piece selection; end-game mode; SHA-1 piece verification with retry on mismatch;
     keep-alives; sparse preallocation; resume.
   - Missing for a competitive client: incoming connections (nothing listens on the announced port) and uploading
     (requests from peers are not served, no choking algorithm), so the client is leech-only; UDP trackers (BEP 15);
     multi-tracker `announce-list` (BEP 12); DHT (BEP 5); PEX (BEP 11); magnet links and metadata exchange (BEP 9);
     IPv6 peers (BEP 7, currently filtered out); fast extension (BEP 6); protocol encryption (MSE/PE); padding files
     and BitTorrent v2 (BEP 47, BEP 52); selective file download; bandwidth limits; managing many torrents at once.
6. Architecture overview: one paragraph per module, for contributors.
7. Contributing, license.

Also: a LICENSE. Proposal: `MIT OR Apache-2.0`, the Rust ecosystem convention. **This is the owner's decision.**
Remove nothing from the working tree, but make sure the `.gitignore` covers what a contributor would generate.

**Done when:** someone with only the README can install, download a torrent, detach it, check status, and attach;
the support table matches the code.

### Phase 6: Releases with release-please

**Depends on:** the name (crate, binary and tag names get baked in). Independent of Phases 1–5 otherwise.
**Touches:** `Cargo.toml` (package name, metadata), `.github/workflows/*`, `release-please-config.json`,
`.release-please-manifest.json`.

- Rename the crate from `bittorent-protocol` to `NAME`, with `[[bin]] name = "NAME"`, and fill in `description`,
  `license`, `repository`, `readme`.
- **CI workflow** on pull requests and `main`: `cargo fmt --check`, `cargo clippy -- -D warnings`, `cargo test`.
- **release-please workflow** on `main` (`release-type: rust`): keeps a release PR open with the version bump in
  `Cargo.toml` and `CHANGELOG.md`; merging it tags `vX.Y.Z` and creates the GitHub release. It needs conventional
  commit messages (`feat:`, `fix:`) from then on. Most existing commits are not conventional; the first changelog
  is started from the bootstrap version.
- **Binary build job,** triggered when release-please creates a release. It builds, archives
  (`NAME-vX.Y.Z-<target>.tar.gz` plus `.sha256`), and uploads to that release:
  - `x86_64-unknown-linux-musl`: static, for containers and the homelab.
  - `aarch64-unknown-linux-musl`: Raspberry Pi and ARM servers, via `cross`.
  - `aarch64-apple-darwin`: if it builds; drop it rather than block a release.
- `reqwest` already uses `rustls`, so the musl builds need no OpenSSL.

**Done when:** merging a release PR produces a GitHub release with the three archives, and the Linux binary runs on
a machine with no Rust toolchain.

## Later (deliberately left open)

- **Name.** Blocks Phase 6 only.
- **Homelab deployment.** A container image (probably built in Phase 6's workflow and pushed to GHCR), and a compose
  stack or Ansible role in the homelab repo. Open questions: which guest runs downloads (a new LXC or an existing
  one); the host path for finished files and how it is mounted into vulcan (Jellyfin mounts `media2` read-only
  today); how a download is started (by hand over SSH, a watch folder, or a Telegram → n8n flow on janus). `attach`
  from the laptop should work through SSH (`ssh srbenda-server NAME attach`) without network-exposed sockets.
- **Completion hook.** An `--on-complete <command>` run with the finished path, for notifications or moving files.
  Useful for the homelab flow; its shape depends on the open questions above.
- **Media sanity checks.** `docs/media-transcoding.md` in the homelab repo warns that ASS subtitles force a software
  transcode that can overheat the server. A future check could warn before or after a download.
- **Many torrents in one process (approach B),** a queue, and a web UI.
- Everything in the README's "missing" list, roughly in this order of value: seeding/uploads, `announce-list` and
  UDP trackers, magnet links with DHT, PEX, IPv6, file selection, rate limits.
- Windows support.

## Calls Claude made (please check)

1. One process per torrent with a JSON state file and a Unix socket, not a multi-torrent daemon.
2. Subcommands (`download`, `status`, `attach`) from Phase 1, so the CLI never breaks.
3. The state directory follows XDG, overridable by flag and env var. State, metainfo copy, lock, and socket are all
   keyed by info-hash.
4. Torrents with unsafe paths are rejected, not rewritten.
5. Headless is the default when stdout is not a terminal; `--detach` uses a re-spawned process, not a fork.
6. A headless download exits when complete (there is no seeding yet).
7. Release targets: Linux musl x86_64 and aarch64, macOS aarch64 best-effort.
8. The license suggestion `MIT OR Apache-2.0` is a proposal, not a decision.
