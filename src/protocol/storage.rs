use sha1::{Digest, Sha1};
use std::fs::{self, File, Metadata, OpenOptions, TryLockError};
use std::io;
use std::ops::Range;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use super::piece_layout::PieceLayout;
use super::torrent_file::{Info, Layout, validate_segment};

#[derive(Debug)]
pub struct Storage {
    files: Vec<File>,
    lengths: Vec<u64>,
    layout: PieceLayout,
    reservation: Reservation,
}

#[derive(Clone, Copy, PartialEq)]
pub enum OutputMode {
    Manual,
    Exclusive,
    Existing,
}

#[derive(Debug, Default)]
struct Reservation {
    created: Vec<(PathBuf, u64, u64)>,
}

impl Reservation {
    fn remember(&mut self, path: &Path, metadata: &Metadata) {
        self.created
            .push((path.into(), metadata.dev(), metadata.ino()));
    }

    fn create_dir(&mut self, path: &Path) -> io::Result<()> {
        fs::create_dir(path)?;
        self.remember(path, &fs::symlink_metadata(path)?);
        Ok(())
    }

    fn create_parents(&mut self, parent: &Path) -> io::Result<()> {
        let missing = parent
            .ancestors()
            .take_while(|p| !p.exists())
            .collect::<Vec<_>>();
        missing
            .into_iter()
            .rev()
            .try_for_each(|path| self.create_dir(path))
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        for (path, dev, ino) in self.created.drain(..).rev() {
            if let Ok(current) = fs::symlink_metadata(&path)
                && (current.dev(), current.ino()) == (dev, ino)
            {
                let result = if current.is_dir() {
                    fs::remove_dir(&path)
                } else {
                    fs::remove_file(&path)
                };
                if let Err(error) = result {
                    tracing::warn!("cannot release {}: {error}", path.display());
                }
            }
        }
    }
}

impl Storage {
    #[cfg(test)]
    pub fn create(dest: &Path, info: &Info) -> io::Result<Self> {
        Self::open(dest, info, OutputMode::Manual)
    }

    pub fn open(dest: &Path, info: &Info, mode: OutputMode) -> io::Result<Self> {
        let mut reservation = Reservation::default();
        if mode == OutputMode::Exclusive && matches!(info.layout, Layout::Multi { .. }) {
            reservation.create_dir(&Self::root(dest, info))?;
        }
        let entries = info.files();
        let paths = entries
            .iter()
            .map(|entry| checked_entry(dest, &entry.path).map(|(path, _)| path))
            .collect::<io::Result<Vec<_>>>()?;
        let files = paths
            .iter()
            .map(|path| open_locked_output(path, mode, &mut reservation))
            .collect::<io::Result<Vec<_>>>()?;

        files.iter().zip(&entries).try_for_each(|(file, entry)| {
            if file.metadata()?.len() != entry.length {
                if mode == OutputMode::Existing {
                    return Err(io::Error::other(
                        "saved output size changed, use download --recheck to inspect manually",
                    ));
                }
                file.set_len(entry.length)?;
            }
            Ok::<_, io::Error>(())
        })?;

        Ok(Self {
            reservation,
            files,
            lengths: entries.iter().map(|entry| entry.length).collect(),
            layout: PieceLayout::new(info.piece_length, info.total_length()),
        })
    }

    pub fn commit_reservation(&mut self) {
        self.reservation.created = Vec::new();
    }

    pub fn output_id(&self) -> io::Result<String> {
        let digest = self
            .files
            .iter()
            .try_fold(Sha1::new(), |mut digest, file| {
                let metadata = file.metadata()?;
                digest.update(metadata.dev().to_be_bytes());
                digest.update(metadata.ino().to_be_bytes());
                let birth = metadata
                    .created()
                    .ok()
                    .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                    .unwrap_or_default();
                digest.update(birth.as_nanos().to_be_bytes());
                Ok::<_, io::Error>(digest)
            })?;
        Ok(super::utils::hex(&digest.finalize()))
    }

    pub fn write_piece(&self, index: u32, piece: &[u8]) -> io::Result<()> {
        self.require_piece_index(index)?;
        self.require_piece_size(index, piece.len())?;

        self.piece_spans(index).iter().try_for_each(|span| {
            self.files[span.file].write_all_at(&piece[span.range.clone()], span.file_offset)
        })
    }

    #[cfg(test)]
    pub fn read_piece(&self, index: u32) -> io::Result<Vec<u8>> {
        self.require_piece_index(index)?;

        self.read_block(index, 0, self.layout.piece_size(index) as u32)
    }

    #[cfg(test)]
    pub fn read_block(&self, index: u32, begin: u32, length: u32) -> io::Result<Vec<u8>> {
        self.require_piece_index(index)?;
        self.require_block(index, begin, length)?;

        let offset = self.layout.offset(index) + u64::from(begin);
        let mut block = vec![0u8; length as usize];
        spans(&self.lengths, offset, block.len())
            .iter()
            .try_for_each(|span| {
                self.files[span.file]
                    .read_exact_at(&mut block[span.range.clone()], span.file_offset)
            })?;
        Ok(block)
    }

    pub fn hash_piece(
        &self,
        index: u32,
        buffer: &mut [u8],
        should_stop: &impl Fn() -> bool,
    ) -> io::Result<Option<[u8; 20]>> {
        self.require_piece_index(index)?;
        let mut digest = Sha1::new();
        for span in self.piece_spans(index) {
            for offset in (0..span.range.len()).step_by(buffer.len()) {
                if should_stop() {
                    return Ok(None);
                }
                let length = (span.range.len() - offset).min(buffer.len());
                self.files[span.file]
                    .read_exact_at(&mut buffer[..length], span.file_offset + offset as u64)?;
                digest.update(&buffer[..length]);
            }
        }
        Ok(Some(digest.finalize().into()))
    }

    pub fn root(dest: &Path, info: &Info) -> PathBuf {
        dest.join(&info.name)
    }

    #[cfg(test)]
    pub fn files_match(dest: &Path, info: &Info) -> bool {
        Self::matches_checkpoint(dest, info, None)
    }

    pub fn matches_checkpoint(dest: &Path, info: &Info, checkpoint: Option<SystemTime>) -> bool {
        info.files().iter().all(|entry| {
            checked_entry(dest, &entry.path).is_ok_and(|(_, metadata)| {
                metadata.is_some_and(|metadata| {
                    metadata.len() == entry.length
                        && checkpoint.is_none_or(|saved| unchanged_since(&metadata, saved))
                })
            })
        })
    }

    fn piece_spans(&self, index: u32) -> Vec<Span> {
        spans(
            &self.lengths,
            self.layout.offset(index),
            self.layout.piece_size(index),
        )
    }

    fn require_piece_index(&self, index: u32) -> io::Result<()> {
        if (index as usize) < self.layout.piece_count() {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "piece {index} is beyond the torrent ({} pieces)",
                    self.layout.piece_count()
                ),
            ))
        }
    }

    #[cfg(test)]
    fn require_block(&self, index: u32, begin: u32, length: u32) -> io::Result<()> {
        let size = self.layout.piece_size(index);
        let fits = begin
            .checked_add(length)
            .is_some_and(|end| end as usize <= size);

        if length > 0 && fits {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "block of {length} bytes at {begin} is outside piece {index} ({size} bytes)"
                ),
            ))
        }
    }

    fn require_piece_size(&self, index: u32, len: usize) -> io::Result<()> {
        let expected = self.layout.piece_size(index);

        if len == expected {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("piece {index} is {len} bytes, the torrent layout expects {expected}"),
            ))
        }
    }
}

fn unchanged_since(metadata: &Metadata, checkpoint: SystemTime) -> bool {
    let Ok(stamp) = checkpoint.duration_since(UNIX_EPOCH) else {
        return false;
    };
    let last_change = (metadata.ctime(), metadata.ctime_nsec());
    let saved = (stamp.as_secs() as i64, i64::from(stamp.subsec_nanos()));
    last_change <= saved
        && metadata
            .modified()
            .is_ok_and(|modified| modified <= checkpoint)
}

fn checked_entry(dest: &Path, segments: &[String]) -> io::Result<(PathBuf, Option<Metadata>)> {
    segments.iter().enumerate().try_fold(
        (dest.to_path_buf(), None),
        |(parent, _), (index, segment)| {
            validate_segment(segment)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
            let path = parent.join(segment);
            let is_output = index + 1 == segments.len();

            let metadata = match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("output path contains a symlink: {}", path.display()),
                    ));
                }
                Ok(metadata)
                    if (is_output && metadata.is_file()) || (!is_output && metadata.is_dir()) =>
                {
                    Some(metadata)
                }
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("unexpected file type at {}", path.display()),
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            Ok((path, metadata))
        },
    )
}

fn open_locked_output(
    path: &Path,
    mode: OutputMode,
    reservation: &mut Reservation,
) -> io::Result<File> {
    if mode != OutputMode::Existing
        && let Some(parent) = path.parent()
    {
        if mode == OutputMode::Exclusive {
            reservation.create_parents(parent)?;
        } else {
            fs::create_dir_all(parent)?;
        }
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(mode == OutputMode::Manual)
        .create_new(mode == OutputMode::Exclusive)
        .truncate(false)
        .open(path)?;
    if mode == OutputMode::Exclusive {
        reservation.remember(path, &file.metadata()?);
    }
    file.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("output file is already locked: {}", path.display()),
        ),
        TryLockError::Error(error) => error,
    })?;
    Ok(file)
}

#[derive(Debug, PartialEq)]
pub struct Span {
    pub file: usize,
    pub file_offset: u64,
    pub range: Range<usize>,
}

pub fn spans(file_lengths: &[u64], offset: u64, len: usize) -> Vec<Span> {
    let end = offset.saturating_add(len as u64);

    file_lengths
        .iter()
        .enumerate()
        .scan(0u64, |next_start, (file, &length)| {
            let start = *next_start;
            *next_start = start.saturating_add(length);
            Some((file, start, *next_start))
        })
        .take_while(|&(_, start, _)| start < end)
        .filter_map(|(file, start, file_end)| {
            let overlap_start = offset.max(start);
            let overlap_end = end.min(file_end);

            (overlap_start < overlap_end).then(|| Span {
                file,
                file_offset: overlap_start - start,
                range: (overlap_start - offset) as usize..(overlap_end - offset) as usize,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::torrent_file::tests::{MULTI, parse_info};

    #[test]
    fn rolling_back_a_reservation_preserves_replacements_and_unrelated_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("bundle");
        let mut reservation = Reservation::default();
        reservation.create_dir(&root).unwrap();
        let first = root.join("first");
        let second = root.join("second");
        let other = root.join("other");
        let _first = open_locked_output(&first, OutputMode::Exclusive, &mut reservation).unwrap();
        let _second = open_locked_output(&second, OutputMode::Exclusive, &mut reservation).unwrap();
        fs::rename(&second, dir.path().join("moved")).unwrap();
        fs::write(&second, b"replacement").unwrap();
        fs::write(&other, b"unrelated").unwrap();
        drop(reservation);
        assert!(!first.exists());
        assert_eq!(fs::read(second).unwrap(), b"replacement");
        assert_eq!(fs::read(other).unwrap(), b"unrelated");
    }

    fn multi_info() -> Info {
        parse_info(MULTI).unwrap()
    }

    fn contents(dir: &tempfile::TempDir, relative: &str) -> Vec<u8> {
        fs::read(dir.path().join(relative)).unwrap()
    }

    #[test]
    fn a_piece_inside_one_file_is_one_span() {
        assert_eq!(
            spans(&[10, 10], 2, 4),
            vec![Span {
                file: 0,
                file_offset: 2,
                range: 0..4
            }]
        );
    }

    #[test]
    fn a_piece_crossing_a_boundary_is_split() {
        assert_eq!(
            spans(&[10, 10], 8, 4),
            vec![
                Span {
                    file: 0,
                    file_offset: 8,
                    range: 0..2
                },
                Span {
                    file: 1,
                    file_offset: 0,
                    range: 2..4
                },
            ]
        );
    }

    #[test]
    fn zero_length_files_are_skipped() {
        assert_eq!(
            spans(&[3, 0, 5], 1, 6),
            vec![
                Span {
                    file: 0,
                    file_offset: 1,
                    range: 0..2
                },
                Span {
                    file: 2,
                    file_offset: 0,
                    range: 2..6
                },
            ]
        );
    }

    #[test]
    fn the_ragged_final_piece_ends_at_the_last_byte() {
        assert_eq!(
            spans(&[3, 5], 4, 4),
            vec![Span {
                file: 1,
                file_offset: 1,
                range: 0..4
            }]
        );
    }

    #[test]
    fn spans_always_cover_the_whole_piece() {
        let covered: usize = spans(&[1, 2, 3, 4, 5], 0, 15)
            .iter()
            .map(|s| s.range.len())
            .sum();
        assert_eq!(covered, 15);
    }

    #[test]
    fn a_piece_starting_at_a_boundary_belongs_wholly_to_the_next_file() {
        assert_eq!(
            spans(&[10, 10], 10, 4),
            vec![Span {
                file: 1,
                file_offset: 0,
                range: 0..4
            }]
        );
    }

    #[test]
    fn a_piece_past_the_last_byte_has_no_spans() {
        assert_eq!(spans(&[4], 9, 2), vec![]);
    }

    #[test]
    fn create_lays_out_every_file_at_full_length() {
        let dir = tempfile::tempdir().unwrap();
        Storage::create(dir.path(), &multi_info()).unwrap();

        assert_eq!(contents(&dir, "root/a/x.txt").len(), 3);
        assert_eq!(contents(&dir, "root/y.bin").len(), 5);
    }

    #[test]
    fn existing_symlinks_in_output_paths_are_rejected_before_creating_files() {
        use std::os::unix::fs::symlink;

        ["root", "root/a", "root/y.bin"]
            .into_iter()
            .for_each(|link| {
                let dest = tempfile::tempdir().unwrap();
                let outside = tempfile::tempdir().unwrap();
                let target = match link {
                    "root/y.bin" => outside.path().join("missing"),
                    _ => outside.path().to_path_buf(),
                };
                let link_path = dest.path().join(link);
                fs::create_dir_all(link_path.parent().unwrap()).unwrap();
                symlink(target, link_path).unwrap();

                let result = Storage::create(dest.path(), &multi_info());

                assert!(
                    fs::read_dir(outside.path()).unwrap().next().is_none(),
                    "output escaped through {link}"
                );
                assert!(!dest.path().join("root/a/x.txt").exists());
                assert!(result.is_err(), "accepted {link}");
            });
    }

    #[test]
    fn files_match_rejects_symlinks_even_when_target_sizes_match() {
        use std::os::unix::fs::symlink;

        let dest = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        Storage::create(outside.path(), &multi_info()).unwrap();
        symlink(outside.path().join("root"), dest.path().join("root")).unwrap();

        assert!(!Storage::files_match(dest.path(), &multi_info()));
    }

    #[test]
    fn an_overlapping_torrent_cannot_resize_any_outputs_until_all_are_locked() {
        let dir = tempfile::tempdir().unwrap();
        let locked_info = parse_info(
            b"d6:lengthi8e4:name5:y.bin12:piece lengthi8e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
        )
        .unwrap();
        let root = dir.path().join("root");
        let owner = Storage::create(&root, &locked_info).unwrap();
        owner.write_piece(0, b"abcdefgh").unwrap();
        fs::create_dir(root.join("a")).unwrap();
        fs::write(root.join("a/x.txt"), b"keep").unwrap();

        let contender = Storage::create(dir.path(), &multi_info());

        assert_eq!(contents(&dir, "root/a/x.txt"), b"keep");
        assert_eq!(owner.read_piece(0).unwrap(), b"abcdefgh");
        assert_eq!(contender.unwrap_err().kind(), io::ErrorKind::WouldBlock);

        drop(owner);
        let resumed = Storage::create(dir.path(), &multi_info()).unwrap();
        assert_eq!(resumed.read_piece(0).unwrap(), b"keea");
    }

    #[test]
    fn a_piece_written_across_files_reads_back_identically() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::create(dir.path(), &multi_info()).unwrap();
        storage.write_piece(0, b"abcd").unwrap();
        storage.write_piece(1, b"efgh").unwrap();

        assert_eq!(contents(&dir, "root/a/x.txt"), b"abc");
        assert_eq!(contents(&dir, "root/y.bin"), b"defgh");
        assert_eq!(storage.read_piece(0).unwrap(), b"abcd");
        assert_eq!(storage.read_piece(1).unwrap(), b"efgh");
    }

    const RAGGED_WITH_EMPTY_FILES: &[u8] = b"d5:filesld6:lengthi3e4:pathl1:aeed6:lengthi0e4:pathl5:emptyeed6:lengthi0e4:pathl5:voidseed6:lengthi4e4:pathl1:beee4:name4:root12:piece lengthi5e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe";

    fn ragged_storage(dir: &tempfile::TempDir) -> Storage {
        let storage =
            Storage::create(dir.path(), &parse_info(RAGGED_WITH_EMPTY_FILES).unwrap()).unwrap();
        storage.write_piece(0, b"abcde").unwrap();
        storage.write_piece(1, b"fg").unwrap();
        storage
    }

    #[test]
    fn a_block_is_read_across_file_boundaries_and_empty_files() {
        let dir = tempfile::tempdir().unwrap();
        let storage = ragged_storage(&dir);

        assert_eq!(storage.read_block(0, 1, 4).unwrap(), b"bcde");
        assert_eq!(storage.read_block(0, 2, 2).unwrap(), b"cd");
        assert_eq!(storage.read_block(0, 3, 1).unwrap(), b"d");
    }

    #[test]
    fn a_block_is_read_from_the_short_final_piece() {
        let dir = tempfile::tempdir().unwrap();
        let storage = ragged_storage(&dir);

        assert_eq!(storage.read_block(1, 0, 2).unwrap(), b"fg");
        assert_eq!(storage.read_block(1, 1, 1).unwrap(), b"g");
    }

    #[test]
    fn a_block_outside_its_piece_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let storage = ragged_storage(&dir);

        [
            (2, 0, 1),
            (u32::MAX, 0, 1),
            (0, 0, 0),
            (0, 0, 6),
            (0, 5, 1),
            (1, 1, 2),
            (0, u32::MAX, 2),
            (0, 1, u32::MAX),
        ]
        .into_iter()
        .for_each(|(index, begin, length)| {
            assert_eq!(
                storage.read_block(index, begin, length).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{index} {begin} {length}"
            );
        });
    }

    #[test]
    fn reopening_does_not_truncate_existing_data() {
        let dir = tempfile::tempdir().unwrap();
        Storage::create(dir.path(), &multi_info())
            .unwrap()
            .write_piece(0, b"abcd")
            .unwrap();

        let reopened = Storage::create(dir.path(), &multi_info()).unwrap();

        assert_eq!(reopened.read_piece(0).unwrap(), b"abcd");
    }

    #[test]
    fn files_match_detects_a_truncated_file() {
        let dir = tempfile::tempdir().unwrap();
        Storage::create(dir.path(), &multi_info()).unwrap();
        assert!(Storage::files_match(dir.path(), &multi_info()));

        OpenOptions::new()
            .write(true)
            .open(dir.path().join("root/y.bin"))
            .unwrap()
            .set_len(1)
            .unwrap();

        assert!(!Storage::files_match(dir.path(), &multi_info()));
    }

    #[test]
    fn files_match_is_false_when_nothing_exists() {
        let dir = tempfile::tempdir().unwrap();

        assert!(!Storage::files_match(dir.path(), &multi_info()));
    }

    #[test]
    fn root_is_the_torrent_name_under_the_destination() {
        assert_eq!(
            Storage::root(Path::new("/downloads"), &multi_info()),
            Path::new("/downloads/root")
        );
    }

    #[test]
    fn a_zero_length_file_is_created_empty() {
        let info = parse_info(
            b"d5:filesld6:lengthi3e4:pathl1:aeed6:lengthi0e4:pathl5:emptyeed6:lengthi5e4:pathl1:beee4:name4:root12:piece lengthi4e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe",
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::create(dir.path(), &info).unwrap();
        storage.write_piece(0, b"abcd").unwrap();
        storage.write_piece(1, b"efgh").unwrap();

        assert!(contents(&dir, "root/empty").is_empty());
        assert_eq!(contents(&dir, "root/a"), b"abc");
        assert_eq!(contents(&dir, "root/b"), b"defgh");
        assert!(Storage::files_match(dir.path(), &info));
    }

    #[test]
    fn writing_a_piece_of_the_wrong_size_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::create(dir.path(), &multi_info()).unwrap();

        let error = storage.write_piece(0, b"abc").unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn a_piece_index_beyond_the_torrent_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::create(dir.path(), &multi_info()).unwrap();

        assert_eq!(
            storage.write_piece(2, b"").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            storage.read_piece(2).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn a_piece_index_whose_offset_would_overflow_is_an_error_not_a_panic() {
        let info = parse_info(
            b"d6:lengthi8e4:name1:a12:piece lengthi4611686018427387904e6:pieces20:aaaaaaaaaaaaaaaaaaaae",
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::create(dir.path(), &info).unwrap();

        assert_eq!(
            storage.write_piece(5, b"").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            storage.read_piece(5).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn files_match_is_false_when_a_directory_stands_where_a_file_belongs() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("root/a")).unwrap();
        fs::create_dir_all(dir.path().join("root/y.bin")).unwrap();
        fs::write(dir.path().join("root/a/x.txt"), b"abc").unwrap();

        assert!(!Storage::files_match(dir.path(), &multi_info()));
    }

    #[test]
    fn a_ragged_final_piece_spanning_files_round_trips() {
        let info = parse_info(
            b"d5:filesld6:lengthi3e4:pathl1:aeed6:lengthi4e4:pathl1:beee4:name4:root12:piece lengthi4e6:pieces40:aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbe",
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::create(dir.path(), &info).unwrap();
        storage.write_piece(0, b"abcd").unwrap();
        storage.write_piece(1, b"efg").unwrap();

        assert_eq!(contents(&dir, "root/a"), b"abc");
        assert_eq!(contents(&dir, "root/b"), b"defg");
        assert_eq!(storage.read_piece(0).unwrap(), b"abcd");
        assert_eq!(storage.read_piece(1).unwrap(), b"efg");
        assert!(Storage::files_match(dir.path(), &info));
    }
}
