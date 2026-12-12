# Open-Source Readiness Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the single-file, TUI-only client into a releasable tool: a real CLI, multi-file torrents, resume from a
JSON state file, headless/detached mode with `status` and `attach`, a full README, and release-please binaries.

**Architecture:** One process per torrent. Each process owns `<state-dir>/<info-hash>.{json,torrent,lock,sock}`: the
JSON is both the resume file and what `status` reads, the socket streams `ProgressEvent`s as JSON lines to `attach`.
`App` (the TUI) is reused unchanged in shape: it consumes a channel of `ProgressEvent`, whether local or from a socket.

**Tech Stack:** Rust 2024, tokio, ratatui, reqwest (rustls). Added: `clap` 4 (derive), `serde` (derive),
`serde_json`, `humantime`; dev: `tempfile`.

**Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`

## How this plan is executed

**One spec phase = one plan file = one branch = one PR.** Each plan is run by its own session, one after another, and
the next session starts only after the previous PR is merged.

| Plan | Spec phase | Branch | PR title |
|---|---|---|---|
| `01-cli.md` | Phase 1 | `phase-1-cli` | `feat: CLI with download subcommand` |
| `02-multi-file.md` | Phase 2 | `phase-2-multi-file` | `feat: multi-file torrents` |
| `03-resume.md` | Phase 3 | `phase-3-resume` | `feat: persistent progress and resume` |
| `04-headless-status.md` | Phase 4a | `phase-4a-headless-status` | `feat: headless mode and status command` |
| `05-attach.md` | Phase 4b | `phase-4b-attach` | `feat: attach the TUI to a running download` |
| `06-readme.md` | Phase 5 | `phase-5-readme` | `docs: README, license and contributing guide` |
| `07-releases.md` | Phase 6 | `phase-6-releases` | `ci: rename crate, CI and release-please binaries` |

Order: 01 → 02 → 03 → 04 → 05 → 06. 07 needs the project name and can run once the name is chosen (after 06 at the
latest, so the README rename lands in one place).

### Roles

- **Orchestrator: a Claude Opus 5.5 session per plan.** It owns the branch and the PR. It runs
  superpowers:subagent-driven-development over its plan file. It does not implement tasks itself; it dispatches,
  reviews, integrates, runs the verification, and ships.
- **Implementers: Claude Sonnet 5.5 subagents** (Agent tool, `model: "sonnet"`), one fresh agent per task. Each gets:
  the task text verbatim, the plan's Interfaces blocks for that task, the Global Constraints and Review Focus from this
  file, and the relevant spec section. It follows TDD exactly as the task's steps say and makes the task's commit.
- **Task reviewers: Claude Sonnet 5.5 subagents**, one per task, as subagent-driven-development prescribes. The
  orchestrator reads every review and the diff before moving on.

### Orchestrator procedure

1. Confirm the previous plan's PR is merged (`gh pr list --state merged --search "<previous PR title>"`), then branch
   from the latest `origin/main` (`git fetch origin && git switch -c <branch> origin/main`) in its own worktree.
2. Read the spec phase, this overview, and its own plan file in full.
3. Run every task in order through implementer → reviewer. Tick each task's checkboxes in the plan file as it lands.
4. Run the plan's **Verification** section top to bottom and record each command's output. If a check fails, send a
   fix task to a fresh Sonnet implementer and rerun the verification from the top. After three failed rounds on the
   same check, stop and report to the user instead of shipping.
5. Walk the plan's **Definition of Done** checklist. Every box must be ticked with evidence.
6. **Ship:** push, open the PR with the title from the table above. The body holds the Definition of Done
   checklist with the verification evidence beneath it, and ends with the PR attribution line. From Plan 07 onwards
   CI must also be green. Then merge with `gh pr merge --squash --delete-branch` (the repo's existing PRs are
   squash-merged).
7. Report back: PR link, merge commit, anything deferred or surprising. The parent session then starts the next plan.

### Running the TUI without a terminal

Agents' shells have no TTY, and until Plan 04 the client only runs with the TUI. Run it under a pseudo-terminal:
`timeout <secs> script -qec "<command>" /dev/null`. To press `Esc` after N seconds:
`(sleep N; printf '\033') | timeout <secs> script -qec "<command>" /dev/null`.

### Reference data

`torrents/` and `*.iso` are gitignored, so they exist only in the main checkout, not in a worktree. Always use these
absolute paths:

- Single-file torrent with a live swarm:
  `/home/srbenda/Documents/projects/bittorrent-protocol/torrents/debian-13.2.0-amd64-netinst.iso.torrent`.
- Reference ISO for `cmp`: `/home/srbenda/Documents/projects/bittorrent-protocol/debian-13.2.0-amd64-netinst.iso`.
  Its SHA-256 was checked on 2026-12-12 against Debian's published SHA256SUMS:
  `677c4d57aa034dc192b5191870141057574c1b05df2b9569c0ee08aa4e32125d`.
- Fallback if the Debian swarm is slow (no reference copy, verify with `rehash_downloaded_torrent` from Plan 02 on):
  `/home/srbenda/Documents/projects/bittorrent-protocol/torrents/ubuntu-25.10-desktop-amd64.iso.torrent`.
- Download into `/tmp/<plan>-dest` with `--state-dir /tmp/<plan>-state`, never into the repo.
- `<bin>` in verification commands is the current binary name: `bittorent-protocol` until Plan 07 renames it.
- Downloads take minutes; run them in the background and wait on them rather than holding a foreground shell.
- Multi-file torrent (`MULTI_TORRENT`): none of the torrents in `torrents/` is multi-file (checked 2026-12-12). Plan 02
  fetches one itself (the user said on 2026-12-12 to proceed without waiting for approval): a small public-domain
  Internet Archive item's `<item>_archive.torrent` (multi-file, seeded by archive.org, HTTP tracker
  `bt1.archive.org`), saved to `/tmp/p2-input/` in its own empty directory. Pick one under ~200 MB with at least three
  files. Record the item and path in the PR body.

### Session overrides

These sessions exist because the user explicitly asked for agents to implement this roadmap. That overrides the
project's default of the user writing the code and the Learning output style's "Learn by Doing" requests:
- Never leave a `TODO(human)` or pause for the user to write code.
- Spawning Sonnet 5.5 subagents for implementation and review is explicitly requested; do it without asking.
- Opening and merging each plan's PR once its Verification and Definition of Done pass is explicitly approved.
- Commits use the attribution line the harness gives; PR bodies end with the harness's PR attribution line.

### Human gates

The user said on 2026-12-12: "never wait for my approval. I want things done and a finishing report." So:
- Plan 06 uses `MIT OR Apache-2.0` (the spec's proposal) without asking.
- Plan 07 does not start until the user has chosen the project name; that is the only hard gate.
- Anything else that looks like a decision: make the sensible call, record it in the PR body under "Calls made",
  and keep going.

## Global Constraints

- Edition 2024; set `rust-version = "1.89"` in `Cargo.toml` (`std::fs::File::try_lock` needs it).
- New dependencies only: `clap = { version = "4", features = ["derive"] }`, `serde = { version = "1", features = ["derive"] }`, `serde_json = "1"`, `humantime = "2"`; dev: `tempfile = "3"`.
- Functional patterns, self-documenting names, no comments in new code (user's global rule).
- Conventional commit messages (`feat:`, `fix:`, `refactor:`, `docs:`, `ci:`, `test:`), required by release-please.
- Linux first; macOS must build; no Windows-specific work.
- The binary name comes from one place: `pub const APP_NAME: &str = env!("CARGO_BIN_NAME");` in `src/cli.rs`. Never hardcode the name elsewhere; Part 7 renames the crate and everything follows.
- State directory: `--state-dir` flag, else env `{APP_NAME uppercased, '-'→'_'}_STATE_DIR`, else `$XDG_STATE_HOME/<APP_NAME>`, else `$HOME/.local/state/<APP_NAME>`. Created if missing.
- Per-torrent files are keyed by lowercase hex info-hash: `<hash>.json`, `<hash>.json.tmp`, `<hash>.torrent`, `<hash>.lock`, `<hash>.sock`.
- State writes: atomic (tmp + rename), at most every 5 s while downloading, immediately on completion, quit, SIGINT, SIGTERM.
- `status` shows `interrupted` for a `downloading` state whose `updated_at` is older than 15 s (3 × 5 s).
- Tests live in `#[cfg(test)] mod tests` beside the code, as the codebase already does. Run with `cargo test`.

## Review Focus

1. **A file that is not a torrent** (an `.iso`, a truncated `.torrent`) passed as `TORRENT`: one-line error, exit code ≠ 0, no panic, no TUI flash. Test in Task 1.2.
2. **A destination that cannot be written** (read-only dir, missing parent): readable error before any network activity. Test in Task 2.4.
3. **Running the same torrent twice** (e.g. re-running while a `--detach`ed copy is alive): the second exits with "already running" and touches neither data nor state. Test in Task 3.4.
4. **A corrupt or foreign state file** (hand-edited JSON, a different `version`, wrong `piece_count`): warn and recheck from disk; never crash, never trust it. Test in Task 3.3.
5. **An attached TUI that is slow or killed mid-stream**: the download never blocks on it, the socket keeps serving, the next `attach` works. Test in Task 5.3.

---

## Spec coverage

| Spec item | Task |
|---|---|
| Phase 1 CLI, defaults, env var, no cwd log, clean errors | 1.1, 1.2, 1.3 |
| Phase 2 model, path safety, spans, sparse files, `read_piece`, output path, `left` | 2.1–2.4 |
| Phase 3 state file, atomic, throttle, lock, resume rules, `--recheck`, `already_have` | 3.1–3.5 |
| Phase 4a headless, auto-headless, detach, signals, exit codes, tracker events, live fields, `status`, `--json`, interrupted | 4.1–4.5 |
| Phase 4b socket, JSON lines, hub, snapshot, attach, quit semantics, multi-client, query | 5.1–5.4 |
| Phase 5 README sections, support table, license (owner decides), contributing | 6.1, 6.2 |
| Phase 6 rename, CI, release-please, musl x86_64/aarch64, macOS best-effort | 7.1–7.3 |
