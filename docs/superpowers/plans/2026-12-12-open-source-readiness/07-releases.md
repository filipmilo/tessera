# Part 7 — Releases with release-please (spec Phase 6; needs the name) — Implementation Plan

> **For agentic workers:** Read `00-overview.md` first: it holds the execution procedure, the Global Constraints and
> the Review Focus, which apply to every task here. Then read the spec section named below. REQUIRED SUB-SKILL:
> superpowers:subagent-driven-development (Opus orchestrator, Sonnet implementers and reviewers).
>
> **Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`, Phase 6
> **Branch:** `phase-6-releases` · **PR title:** `ci: rename crate, CI and release-please binaries` · **Depends on:** the project name; `phase-5-readme` merged

### Task 7.1: Rename and CI

**Files:**
- Modify: `Cargo.toml` (`name = "<name>"`, `[[bin]] name = "<name>" path = "src/main.rs"`), `Cargo.lock` (regenerated), `README.md` (binary name)
- Create: `.github/workflows/ci.yml`

- [ ] **Step 1: Rename the package and binary; `cargo build`; confirm `--help` shows the new name and the env var is `<NAME>_STATE_DIR`.**
- [ ] **Step 2: `ci.yml`:** on `pull_request` and `push` to `main`; one `ubuntu-latest` job: `dtolnay/rust-toolchain@stable` with `rustfmt, clippy`, `Swatinem/rust-cache@v2`, then `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`.
- [ ] **Step 3: Run the same three commands locally; fix what fails (clippy will find existing warnings).**
- [ ] **Step 4: Push the branch, open the PR, confirm CI is green.**
- [ ] **Step 5: Commit** `ci: rename crate and add fmt/clippy/test workflow`

### Task 7.2: release-please

**Files:**
- Create: `.github/workflows/release.yml`, `release-please-config.json`, `.release-please-manifest.json`

- [ ] **Step 1: Config.** `release-please-config.json`: `{"packages": {".": {"release-type": "rust", "package-name": "<name>", "include-component-in-tag": false}}}`. Manifest: `{".": "0.1.0"}`.
- [ ] **Step 2: `release.yml`** on `push` to `main`, `permissions: contents: write, pull-requests: write`; job `release-please` uses `googleapis/release-please-action@v4` with `config-file` and `manifest-file`, exposing outputs `release_created` and `tag_name`.
- [ ] **Step 3: Note in `CONTRIBUTING.md`:** release PRs opened with the default `GITHUB_TOKEN` do not trigger `ci.yml`; either push an empty commit to the release PR or configure a PAT secret for the action's `token`.
- [ ] **Step 4: Merge to `main`; confirm a release PR appears with a `Cargo.toml` bump and `CHANGELOG.md`.**
- [ ] **Step 5: Commit** `ci: add release-please`

### Task 7.3: Binary builds on release

**Files:**
- Modify: `.github/workflows/release.yml`

- [ ] **Step 1: Add job `build`** with `needs: release-please`, `if: needs.release-please.outputs.release_created == 'true'`, matrix:

| target | runner | tool | continue-on-error |
|---|---|---|---|
| `x86_64-unknown-linux-musl` | `ubuntu-latest` | `cargo` + `musl-tools` | false |
| `aarch64-unknown-linux-musl` | `ubuntu-latest` | `cross` (`taiki-e/install-action@cross`) | false |
| `aarch64-apple-darwin` | `macos-14` | `cargo` | true |

  Each: build `--release --locked --target <t>`, `tar czf <name>-<tag>-<t>.tar.gz -C target/<t>/release <name>`, `shasum -a 256 <archive> > <archive>.sha256`, `gh release upload <tag> <archive> <archive>.sha256` with `GH_TOKEN: ${{ github.token }}`.
- [ ] **Step 2: Merge the release PR from 7.2; confirm the GitHub release has the archives and checksums.**
- [ ] **Step 3: Verify on a machine or container without Rust:** `docker run --rm -v $PWD:/x alpine /x/<name> --version` with the extracted x86_64 binary prints the version (proves it is static).
- [ ] **Step 4: Commit** `ci: build and attach release binaries`

## Verification

Run after the last task, from a clean build. Every check must pass before shipping.

1. `cargo fmt --check` exits 0.
2. `cargo test` exits 0 with no failed or ignored-by-accident tests (only `rehash_downloaded_torrent` is `#[ignore]`d).
3. `cargo clippy --all-targets` reports no warnings in files this PR touched (`git diff --name-only origin/main`).
4. `cargo build --release` exits 0.
5. `cargo run --release -- --help` shows the new name; `grep -rn "bittorent" --include=*.rs --include=*.toml --include=*.md .`
   finds nothing outside `CHANGELOG.md`/git history.
6. `cargo clippy --all-targets -- -D warnings` exits 0 (the whole crate, not just touched files).
7. CI is green on this PR.
8. After merge: a release-please PR appears on `main` with a version bump in `Cargo.toml` and a `CHANGELOG.md`.
9. **Ask the user** before merging that release PR. After it is merged: the GitHub release has the
   `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl` archives with `.sha256` files (macOS optional).
10. Static binary: download the x86_64 archive, verify `sha256sum -c`, extract, and run
    `docker run --rm -v "$PWD":/x alpine /x/<name> --version`; it prints the released version.

## Definition of Done

- [ ] Tasks 7.1–7.3 are complete, each its own commit.
- [ ] Every Verification check passed; output in the PR body (steps 8–10 are added as a PR comment after merge).
- [ ] The README's install section points at the real release asset names.
- [ ] The user approved the first release before it was published.

## Ship

- [ ] Push `phase-6-releases`, open the PR titled `ci: rename crate, CI and release-please binaries` with the Definition of Done checklist and the verification output
  in the body.
- [ ] Merge with `gh pr merge --squash --delete-branch` once every box above is ticked.
- [ ] Report the PR link and merge commit to the parent session.
