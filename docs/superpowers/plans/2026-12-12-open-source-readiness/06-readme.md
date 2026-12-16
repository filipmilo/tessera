# Part 6 — README and project hygiene (spec Phase 5) — Implementation Plan

> **For agentic workers:** Read `00-overview.md` first: it holds the execution procedure, the Global Constraints and
> the Review Focus, which apply to every task here. Then read the spec section named below. REQUIRED SUB-SKILL:
> superpowers:subagent-driven-development (Opus orchestrator, Sonnet implementers and reviewers).
>
> **Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`, Phase 5
> **Branch:** `phase-5-readme` · **PR title:** `docs: README, license and contributing guide` · **Depends on:** `phase-4b-attach` merged

### Task 6.1: License and contributor files

**Files:**
- Create: `LICENSE-MIT`, `LICENSE-APACHE` (or whatever the owner picks), `CONTRIBUTING.md`
- Modify: `Cargo.toml` (`license`, `description`, `repository = "https://github.com/filipmilo/bittorrent-protocol"`, `readme`), `.gitignore`

- [x] **Step 1: Ask the owner which license.** Proposal from the spec: `MIT OR Apache-2.0`. Do not proceed without an answer.
- [x] **Step 2: Add the license text(s) with the owner's name and 2026, set `license` in `Cargo.toml`.**
- [x] **Step 3: `CONTRIBUTING.md`:** build/test commands (`cargo fmt`, `cargo clippy -- -D warnings`, `cargo test`), conventional commits, the no-comments/functional style rule, where specs and plans live.
- [x] **Step 4: `.gitignore`:** keep current entries; add `*.torrent` outside `tests/`, `zbornik/` only if the owner says so.
- [x] **Step 5: Run `cargo package --list --allow-dirty | head`; no ISOs, logs, or torrents are included.**
- [x] **Step 6: Commit** `docs: add license and contributing guide`

### Task 6.2: README

**Files:**
- Modify: `README.md`

- [x] **Step 1: Write the README** with the seven sections from spec Phase 5, in that order. Commands use the real binary name. The protocol table has columns `Feature | BEP | Status` and lists exactly the supported and missing items in the spec, re-checked against the code at this point (grep for `TcpListener` outside tests, `announce-list`, `udp://`, IPv6 filtering in `tracker.rs`). The container section shows a `docker run` with `-v` for the destination and the state dir and `-e <APP_NAME>_STATE_DIR=/state`, even though no image is published yet (say so).
- [x] **Step 2: Record a short TUI capture** (e.g. `vhs` or `asciinema` → GIF in `docs/assets/`) or a screenshot; link it at the top.
- [x] **Step 3: Verify:** in a fresh clone, follow the README literally from "Build from source" through `download --detach`, `status`, `attach`. Fix every step that does not work as written.
- [x] **Step 4: Commit** `docs: rewrite README with usage, container notes and protocol support`

## Verification

Run after the last task, from a clean build. Every check must pass before shipping.

1. `cargo fmt --check` exits 0.
2. `cargo test` exits 0 with no failed or ignored-by-accident tests (only `rehash_downloaded_torrent` is `#[ignore]`d).
3. `cargo clippy --all-targets` reports no warnings in files this PR touched (`git diff --name-only origin/main`).
4. `cargo build --release` exits 0.
5. Fresh-clone walk-through: `git clone <repo> /tmp/p6-clone` at this branch, then follow the README literally
   (build from source, `download --detach`, `status`, `attach` under `script`). Every command works as written.
6. Every command-line flag in `--help` output for `download`, `status`, `attach` appears in the README, and nothing in
   the README's usage section is absent from `--help`.
7. Protocol table spot-check: `grep -rn "TcpListener" src | grep -v test` is empty (README says no incoming
   connections); `grep -rn "announce-list\|udp://" src` is empty (README lists them as missing).
8. `cargo package --list --allow-dirty` lists no `.iso`, `.log`, `.torrent`, `dump.txt`, or `zbornik/` paths.
9. Markdown renders: open the PR's README preview on GitHub; images and tables render.

## Definition of Done

- [x] Tasks 6.1–6.2 are complete, each its own commit.
- [ ] Every Verification check passed; output in the PR body.
- [x] The license is the one the user chose, and `Cargo.toml`'s `license` matches the files.
- [x] The README has all seven sections from the spec, in order.

## Ship

- [ ] Push `phase-5-readme`, open the PR titled `docs: README, license and contributing guide` with the Definition of Done checklist and the verification output
  in the body.
- [ ] Merge with `gh pr merge --squash --delete-branch` once every box above is ticked.
- [ ] Report the PR link and merge commit to the parent session.
