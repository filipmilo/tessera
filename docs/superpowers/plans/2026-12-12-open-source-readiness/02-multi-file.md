# Part 2 — Multi-file torrents (spec Phase 2) — Implementation Plan

> **For agentic workers:** Read `00-overview.md` first: it holds the execution procedure, the Global Constraints and
> the Review Focus, which apply to every task here. Then read the spec section named below. REQUIRED SUB-SKILL:
> superpowers:subagent-driven-development (Opus orchestrator, Sonnet implementers and reviewers).
>
> **Spec:** `docs/superpowers/specs/2026-12-12-open-source-readiness-design.md`, Phase 2
> **Branch:** `phase-2-multi-file` · **PR title:** `feat: multi-file torrents` · **Depends on:** `phase-1-cli` merged

### Task 2.1: Metainfo model and path safety

**Files:**
- Modify: `src/protocol/torrent_file.rs`

**Interfaces:**
- Produces:
  - `#[derive(Debug, Clone, PartialEq)] pub struct FileEntry { pub length: u64, pub path: Vec<String> }`
  - `#[derive(Debug, Clone)] pub enum Layout { Single { length: u64 }, Multi { files: Vec<FileEntry> } }`
  - `Info { pub name, pub piece_length, pub pieces, pub layout: Layout }` (the old `length` and private `files` fields go away)
  - `impl Info { pub fn total_length(&self) -> u64; pub fn files(&self) -> Vec<FileEntry> }` — `files()` returns `[FileEntry { length, path: vec![name] }]` for `Single`, and the entries with `name` prepended for `Multi`, so callers join every path onto `dest` the same way
  - `pub fn validate_segment(segment: &str) -> Result<(), String>`; `Info::try_from` calls it on `name` and every path segment and rejects the torrent with the offending entry in the message

- [ ] **Step 1: Write the failing tests** (fixtures are literal bencode; the 20-byte `pieces` value can be `20:aaaaaaaaaaaaaaaaaaaa`)

```rust
const MULTI: &[u8] = b"d5:filesld6:lengthi3e4:pathl1:a5:x.txteed6:lengthi5e4:pathl5:y.binee\
e4:name4:root12:piece lengthi4e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe";

#[test]
fn multi_file_info_lists_files_under_the_root_name() {
    let info = parse_info(MULTI).unwrap();
    assert_eq!(info.total_length(), 8);
    assert_eq!(info.files(), vec![
        FileEntry { length: 3, path: vec!["root".into(), "a".into(), "x.txt".into()] },
        FileEntry { length: 5, path: vec!["root".into(), "y.bin".into()] },
    ]);
}

#[test]
fn single_file_info_is_one_file_named_after_the_torrent() {
    let info = parse_info(b"d6:lengthi8e4:name3:iso12:piece lengthi4e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe").unwrap();
    assert_eq!(info.files(), vec![FileEntry { length: 8, path: vec!["iso".into()] }]);
}

#[test]
fn unsafe_segments_are_rejected() {
    ["", ".", "..", "a/b", "a\\b", "a\0b", "/etc"].iter()
        .for_each(|bad| assert!(validate_segment(bad).is_err(), "{bad:?} accepted"));
    assert!(validate_segment("Season 1").is_ok());
}

#[test]
fn a_torrent_with_a_dotdot_path_is_rejected_naming_the_entry() {
    let evil = b"d5:filesld6:lengthi1e4:pathl2:..6:passwdeee4:name4:root12:piece lengthi4e6:pieces20:aaaaaaaaaaaaaaaaaaaae";
    assert!(parse_info(evil).unwrap_err().contains(".."));
}
```

`parse_info` is a test helper: `Bencode::decode_dict(bytes.to_vec())` then `Info::try_from`.

- [ ] **Step 2: Run `cargo test torrent_file::tests` — expect FAIL.**
- [ ] **Step 3: Implement.** `files` is a list (`try_into_list`), each element a dict whose `path` is a list of strings.
- [ ] **Step 4: Run `cargo test` — expect PASS (fix call sites of `info.length` by switching to `total_length()`).**
- [ ] **Step 5: Commit** `feat: parse multi-file metainfo and reject unsafe paths`

### Task 2.2: Piece-to-file span mapping

**Files:**
- Create: `src/protocol/storage.rs` (register in `protocol/mod.rs`)

**Interfaces:**
- Produces:
  - `#[derive(Debug, PartialEq)] pub struct Span { pub file: usize, pub file_offset: u64, pub range: std::ops::Range<usize> }`
  - `pub fn spans(file_lengths: &[u64], offset: u64, len: usize) -> Vec<Span>` — `range` indexes into the piece buffer; zero-length files never produce a span

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn a_piece_inside_one_file_is_one_span() {
    assert_eq!(spans(&[10, 10], 2, 4), vec![Span { file: 0, file_offset: 2, range: 0..4 }]);
}

#[test]
fn a_piece_crossing_a_boundary_is_split() {
    assert_eq!(spans(&[10, 10], 8, 4), vec![
        Span { file: 0, file_offset: 8, range: 0..2 },
        Span { file: 1, file_offset: 0, range: 2..4 },
    ]);
}

#[test]
fn zero_length_files_are_skipped() {
    assert_eq!(spans(&[3, 0, 5], 1, 6), vec![
        Span { file: 0, file_offset: 1, range: 0..2 },
        Span { file: 2, file_offset: 0, range: 2..6 },
    ]);
}

#[test]
fn the_ragged_final_piece_ends_at_the_last_byte() {
    assert_eq!(spans(&[3, 5], 4, 4), vec![Span { file: 1, file_offset: 1, range: 0..4 }]);
}

#[test]
fn spans_always_cover_the_whole_piece() {
    let covered: usize = spans(&[1, 2, 3, 4, 5], 0, 15).iter().map(|s| s.range.len()).sum();
    assert_eq!(covered, 15);
}
```

- [ ] **Step 2: Run `cargo test storage::tests` — expect FAIL.**
- [ ] **Step 3: Implement** as a fold over running file start offsets, intersecting `[offset, offset+len)` with each file's `[start, start+length)`.
- [ ] **Step 4: Run `cargo test storage::tests` — expect PASS.**
- [ ] **Step 5: Commit** `feat: map piece byte ranges onto files`

### Task 2.3: Storage that writes and reads pieces across files

**Files:**
- Modify: `src/protocol/storage.rs`
- Delete: `src/protocol/file_serializer.rs`

**Interfaces:**
- Consumes: `spans` (2.2), `Info::files`, `Info::total_length` (2.1), `PieceLayout` (existing)
- Produces:
  - `pub struct Storage { files: Vec<std::fs::File>, lengths: Vec<u64>, layout: PieceLayout }`
  - `impl Storage { pub fn create(dest: &Path, info: &Info) -> std::io::Result<Self>; pub fn write_piece(&mut self, index: u32, piece: &[u8]) -> std::io::Result<()>; pub fn read_piece(&mut self, index: u32) -> std::io::Result<Vec<u8>>; pub fn root(dest: &Path, info: &Info) -> PathBuf; pub fn files_match(dest: &Path, info: &Info) -> bool }`
  - `create` makes parent dirs and opens each file read+write without truncating, then `set_len` to its full length (sparse). `files_match` is true when every file exists with its expected length (used by Part 3).

- [ ] **Step 1: Write the failing tests** (use `tempfile::tempdir()` and the `MULTI` fixture's `Info`, piece length 4, total 8)

```rust
#[test]
fn create_lays_out_every_file_at_full_length() {
    let dir = tempfile::tempdir().unwrap();
    Storage::create(dir.path(), &multi_info()).unwrap();
    assert_eq!(std::fs::metadata(dir.path().join("root/a/x.txt")).unwrap().len(), 3);
    assert_eq!(std::fs::metadata(dir.path().join("root/y.bin")).unwrap().len(), 5);
}

#[test]
fn a_piece_written_across_files_reads_back_identically() {
    let dir = tempfile::tempdir().unwrap();
    let mut storage = Storage::create(dir.path(), &multi_info()).unwrap();
    storage.write_piece(0, b"abcd").unwrap();
    storage.write_piece(1, b"efgh").unwrap();
    assert_eq!(std::fs::read(dir.path().join("root/a/x.txt")).unwrap(), b"abc");
    assert_eq!(std::fs::read(dir.path().join("root/y.bin")).unwrap(), b"defgh");
    assert_eq!(storage.read_piece(0).unwrap(), b"abcd");
}

#[test]
fn reopening_does_not_truncate_existing_data() {
    let dir = tempfile::tempdir().unwrap();
    Storage::create(dir.path(), &multi_info()).unwrap().write_piece(0, b"abcd").unwrap();
    assert_eq!(Storage::create(dir.path(), &multi_info()).unwrap().read_piece(0).unwrap(), b"abcd");
}

#[test]
fn files_match_detects_a_truncated_file() {
    let dir = tempfile::tempdir().unwrap();
    Storage::create(dir.path(), &multi_info()).unwrap();
    assert!(Storage::files_match(dir.path(), &multi_info()));
    std::fs::OpenOptions::new().write(true).open(dir.path().join("root/y.bin")).unwrap().set_len(1).unwrap();
    assert!(!Storage::files_match(dir.path(), &multi_info()));
}
```

- [ ] **Step 2: Run `cargo test storage::tests` — expect FAIL.**
- [ ] **Step 3: Implement**, with `layout.offset(index)` and `layout.piece_size(index)` feeding `spans`.
- [ ] **Step 4: Run `cargo test` — expect PASS.**
- [ ] **Step 5: Commit** `feat: storage writes and reads pieces across multiple files`

### Task 2.4: Wire storage into the download

**Files:**
- Modify: `src/protocol/download_task.rs`, `src/protocol/connection_manager.rs` (`FileSerializer` → `Storage`, `save_piece` → `write_piece`), `src/protocol/mod.rs`

**Interfaces:**
- Consumes: `Storage` (2.3), `Info::total_length` (2.1)
- Produces: `PreparedDownload` holds `Storage`; `Started.output_path` is `Storage::root(dest, info)` as a display string; the tracker's `left` is `total_length()`.

- [ ] **Step 1: Write the failing test** in `download_task.rs`

```rust
#[test]
fn preparing_into_an_unwritable_destination_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let ro = dir.path().join("ro");
    std::fs::create_dir(&ro).unwrap();
    std::fs::set_permissions(&ro, std::os::unix::fs::PermissionsExt::from_mode(0o500)).unwrap();
    if std::fs::File::create(ro.join("probe")).is_ok() { return; }
    let torrent = dir.path().join("t.torrent");
    std::fs::write(&torrent, SINGLE_FILE_TORRENT).unwrap();
    assert!(DownloadTask::prepare(&torrent, &ro).unwrap_err().contains("ro"));
}
```

`SINGLE_FILE_TORRENT` is a literal bencoded metainfo with `announce` and the single-file `info` from Task 2.1. The `probe` line skips the test when it runs as root, where permissions are not enforced.

- [ ] **Step 2: Run `cargo test` — expect FAIL.**
- [ ] **Step 3: Implement the wiring.** Remove every remaining "multi file not supported" path.
- [ ] **Step 4: Run `cargo test` — expect PASS. Manual end-to-end: take `MULTI_TORRENT` from the overview's Reference data (ask the user if it is not set), download it with `-d /tmp/multi`, and confirm every file is present at its full length; then confirm a single-file torrent still downloads.**
- [ ] **Step 5: Add the on-disk verifier** used by every later plan's verification: an `#[ignore]`d test
  `rehash_downloaded_torrent` in `download_task.rs` that reads env vars `VERIFY_TORRENT` and `VERIFY_DEST`, parses the
  metainfo, opens `Storage::create(dest, &info)`, and asserts every piece's SHA-1 from `read_piece` equals the
  metainfo hash, printing the first mismatching index on failure. Run it:
  `VERIFY_TORRENT=<t> VERIFY_DEST=/tmp/multi cargo test rehash_downloaded_torrent -- --ignored` — expect PASS.
- [ ] **Step 6: Commit** `feat: download multi-file torrents`

## Verification

Run after the last task, from a clean build. Every check must pass before shipping.

1. `cargo fmt --check` exits 0.
2. `cargo test` exits 0 with no failed or ignored-by-accident tests (only `rehash_downloaded_torrent` is `#[ignore]`d).
3. `cargo clippy --all-targets` reports no warnings in files this PR touched (`git diff --name-only origin/main`).
4. `cargo build --release` exits 0.
5. Multi-file download: run `MULTI_TORRENT` (overview, Reference data) under `script` into
   `/tmp/p2-dest`; it completes; every file listed in the metainfo exists at its exact length
   (`find /tmp/p2-dest -type f | wc -l` equals the metainfo's file count).
6. `VERIFY_TORRENT=<that torrent> VERIFY_DEST=/tmp/p2-dest cargo test rehash_downloaded_torrent -- --ignored` passes.
7. Single-file regression: the Debian download into `/tmp/p2-single` completes and `cmp` against the reference ISO
   exits 0.
8. Path safety end to end: write the `a_torrent_with_a_dotdot_path_is_rejected_naming_the_entry` fixture (with an
   `announce` key added) to `/tmp/evil.torrent`; `download /tmp/evil.torrent -d /tmp/p2-evil; echo "exit=$?"` prints
   an error naming `..` and `exit=1`, and `/tmp/p2-evil` holds no files.
9. Unwritable destination: `mkdir -p /tmp/p2-ro && chmod 500 /tmp/p2-ro`; downloading into it prints one error
   line and exits 1 before any tracker request (no `Contacting tracker` line in the log).

## Definition of Done

- [ ] Tasks 2.1–2.4 are complete, each its own commit.
- [ ] Every Verification check passed; output in the PR body.
- [ ] `file_serializer.rs` is deleted; no "not supported" multi-file messages remain (`grep -rni "not supported" src`).
- [ ] `rehash_downloaded_torrent` exists and is documented in the PR body as the verifier for later plans.
- [ ] Review Focus #2 is covered by `preparing_into_an_unwritable_destination_is_an_error`.

## Ship

- [ ] Push `phase-2-multi-file`, open the PR titled `feat: multi-file torrents` with the Definition of Done checklist and the verification output
  in the body.
- [ ] Merge with `gh pr merge --squash --delete-branch` once every box above is ticked.
- [ ] Report the PR link and merge commit to the parent session.
