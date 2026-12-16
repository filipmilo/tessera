# Contributing

Thanks for your interest in contributing to this project.

## Build and check

```sh
cargo build
cargo fmt
cargo clippy -- -D warnings
cargo test
```

Run all four before opening a pull request. Clippy warnings are treated as errors.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/): `feat:`, `fix:`, `refactor:`, `docs:`, `ci:`, `test:`. release-please builds the changelog and version bumps from these prefixes, so they need to be accurate.

## Code style

- Prefer functional patterns.
- Prefer self-documenting names over explanation.
- Do not write comments in code.

## Tests

Tests live in a `#[cfg(test)] mod tests` block beside the code they cover.

## Platforms

Linux is the primary target. The project should build on macOS. Windows-specific work is out of scope.

## Specs and plans

Design specs live in `docs/superpowers/specs/` and implementation plans in `docs/superpowers/plans/`. For anything larger than a small fix, add or update the relevant spec or plan before the code.

## License

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you, as defined in the Apache-2.0 license, shall be dual licensed under MIT OR Apache-2.0, without any additional terms or conditions.
