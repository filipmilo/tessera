# Working on Tessera

Tessera is a Rust 2024 BitTorrent v1 client. Keep changes compatible with the minimum Rust version in `Cargo.toml`. Linux is the primary target and macOS should continue to build.

## Where to make changes

- Define commands and flags in `src/cli.rs` and route them in `src/main.rs`. Update the usage examples and help output in `README.md` when CLI behavior changes.
- Keep download behavior shared across the dashboard and headless modes in `src/protocol/download_task.rs`. Use `src/tui/` for rendering and `src/headless.rs` for headless output and shutdown.
- Preserve the distinction between owning and observing a download. Esc stops a foreground dashboard download. In an attached dashboard it only disconnects the viewer.
- When changing storage or resume behavior, check `src/protocol/storage.rs`, `state.rs`, and `resume.rs` together. Preserve the per-torrent lock and recheck pieces when saved progress is incompatible with the torrent or destination.

## Code and tests

- Prefer functional patterns and self-documenting names. Keep code free of comments.
- Put unit tests in a `#[cfg(test)] mod tests` beside the code they exercise. Use temporary directories for download and state files.
- For piece handling changes, cover pieces that span file boundaries and a final piece shorter than the nominal piece length.

Run the same checks as CI for Rust changes.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```
