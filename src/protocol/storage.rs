use std::fs::{self, File, Metadata, OpenOptions, TryLockError};
use std::io;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use super::piece_layout::PieceLayout;
use super::torrent_file::{Info, validate_segment};

#[derive(Debug)]
pub struct Storage {
    files: Vec<File>,
    lengths: Vec<u64>,
    layout: PieceLayout,
}

impl Storage {
    pub fn create(dest: &Path, info: &Info) -> io::Result<Self> {
        let entries = info.files();
        let paths = entries
            .iter()
            .map(|entry| checked_entry(dest, &entry.path).map(|(path, _)| path))
            .collect::<io::Result<Vec<_>>>()?;
        let files = paths
            .iter()
            .map(|path| open_locked_output(path))
            .collect::<io::Result<Vec<_>>>()?;

        files.iter().zip(&entries).try_for_each(|(file, entry)| {
            if file.metadata()?.len() != entry.length {
                file.set_len(entry.length)?;
            }
            Ok::<_, io::Error>(())
        })?;

        Ok(Self {
            files,
            lengths: entries.iter().map(|entry| entry.length).collect(),
            layout: PieceLayout::new(info.piece_length, info.total_length()),
        })
    }

    pub fn write_piece(&mut self, index: u32, piece: &[u8]) -> io::Result<()> {
        self.require_piece_index(index)?;
        self.require_piece_size(index, piece.len())?;

        self.piece_spans(index).iter().try_for_each(|span| {
            self.files[span.file].write_all_at(&piece[span.range.clone()], span.file_offset)
        })
    }

    pub fn read_piece(&mut self, index: u32) -> io::Result<Vec<u8>> {
        self.require_piece_index(index)?;
        let size = self.layout.piece_size(index);

        let mut piece = vec![0u8; size];
        self.piece_spans(index).iter().try_for_each(|span| {
            self.files[span.file].read_exact_at(&mut piece[span.range.clone()], span.file_offset)
        })?;
        Ok(piece)
    }

    pub fn root(dest: &Path, info: &Info) -> PathBuf {
        dest.join(&info.name)
    }

    #[cfg(test)]
    pub fn files_match(dest: &Path, info: &Info) -> bool {
        Self::matches_checkpoint(dest, info, None)
    }

    pub fn matches_checkpoint(
        dest: &Path,
        info: &Info,
        checkpoint: Option<std::time::SystemTime>,
    ) -> bool {
        info.files().iter().all(|entry| {
            checked_entry(dest, &entry.path).is_ok_and(|(_, metadata)| {
                metadata.is_some_and(|metadata| {
                    metadata.len() == entry.length
                        && checkpoint.is_none_or(|saved| {
                            metadata.modified().is_ok_and(|changed| changed <= saved)
                        })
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

fn open_locked_output(path: &Path) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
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
        let mut owner = Storage::create(&root, &locked_info).unwrap();
        owner.write_piece(0, b"abcdefgh").unwrap();
        fs::create_dir(root.join("a")).unwrap();
        fs::write(root.join("a/x.txt"), b"keep").unwrap();

        let contender = Storage::create(dir.path(), &multi_info());

        assert_eq!(contents(&dir, "root/a/x.txt"), b"keep");
        assert_eq!(owner.read_piece(0).unwrap(), b"abcdefgh");
        assert_eq!(contender.unwrap_err().kind(), io::ErrorKind::WouldBlock);

        drop(owner);
        let mut resumed = Storage::create(dir.path(), &multi_info()).unwrap();
        assert_eq!(resumed.read_piece(0).unwrap(), b"keea");
    }

    #[test]
    fn a_piece_written_across_files_reads_back_identically() {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = Storage::create(dir.path(), &multi_info()).unwrap();
        storage.write_piece(0, b"abcd").unwrap();
        storage.write_piece(1, b"efgh").unwrap();

        assert_eq!(contents(&dir, "root/a/x.txt"), b"abc");
        assert_eq!(contents(&dir, "root/y.bin"), b"defgh");
        assert_eq!(storage.read_piece(0).unwrap(), b"abcd");
        assert_eq!(storage.read_piece(1).unwrap(), b"efgh");
    }

    #[test]
    fn reopening_does_not_truncate_existing_data() {
        let dir = tempfile::tempdir().unwrap();
        Storage::create(dir.path(), &multi_info())
            .unwrap()
            .write_piece(0, b"abcd")
            .unwrap();

        let mut reopened = Storage::create(dir.path(), &multi_info()).unwrap();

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
        let mut storage = Storage::create(dir.path(), &info).unwrap();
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
        let mut storage = Storage::create(dir.path(), &multi_info()).unwrap();

        let error = storage.write_piece(0, b"abc").unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn a_piece_index_beyond_the_torrent_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = Storage::create(dir.path(), &multi_info()).unwrap();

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
        let mut storage = Storage::create(dir.path(), &info).unwrap();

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
        let mut storage = Storage::create(dir.path(), &info).unwrap();
        storage.write_piece(0, b"abcd").unwrap();
        storage.write_piece(1, b"efg").unwrap();

        assert_eq!(contents(&dir, "root/a"), b"abc");
        assert_eq!(contents(&dir, "root/b"), b"defg");
        assert_eq!(storage.read_piece(0).unwrap(), b"abcd");
        assert_eq!(storage.read_piece(1).unwrap(), b"efg");
        assert!(Storage::files_match(dir.path(), &info));
    }
}
