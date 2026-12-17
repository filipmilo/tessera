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

## Releases

Each push to `main` runs release-please. Review the version, lockfile and changelog in its pull request before merging. Merging that PR publishes a GitHub release and starts the binary builds. The first release is reserved for the maintainer to merge.

The workflow uses GitHub’s built-in token. If CI does not start for an automated PR, check out the release branch, push an empty commit with `git commit --allow-empty -m "ci: run release checks"` followed by `git push`, and verify the checks before merging. The repository must allow Actions to create pull requests.

Each successful build uploads a `tessera-<tag>-<target>.tar.gz` archive and a matching SHA-256 file. The Linux targets are required. Apple Silicon is best effort.

The Release workflow dispatches Apple Silicon packaging to a separate workflow so a shortage of macOS runners cannot fail a Linux release. An Intel Mac cross-compiles the ARM64 binary and checks its architecture with `lipo`. To retry just the macOS archive for a published release, run the following command with the correct tag.

```sh
gh workflow run release-macos.yml --ref main -f tag=v0.2.0
```

This replaces only the Apple Silicon archive and its checksum on that release.
