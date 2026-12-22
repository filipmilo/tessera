use std::path::Path;

use super::{
    bitfield::Bitfield,
    state::{STATE_VERSION, TorrentState},
    storage::Storage,
    utils::sha1,
};

#[derive(Debug, PartialEq)]
pub enum ResumePlan {
    Fresh,
    Trust(Vec<u32>),
    Recheck,
}

pub struct Expected<'a> {
    pub info_hash: &'a str,
    pub destination: &'a Path,
    pub piece_count: usize,
}

pub fn plan_resume(
    saved: Result<Option<TorrentState>, String>,
    expected: &Expected,
    files_match: bool,
    force_recheck: bool,
) -> ResumePlan {
    if force_recheck {
        return ResumePlan::Recheck;
    }

    match saved {
        Ok(None) => ResumePlan::Fresh,
        Err(reason) => recheck_instead(&reason),
        Ok(Some(state))
            if state.version != STATE_VERSION
                || state.info_hash != expected.info_hash
                || state.destination != expected.destination
                || state.piece_count != expected.piece_count =>
        {
            recheck_instead("saved state does not match the torrent or destination")
        }
        Ok(Some(_)) if !files_match => recheck_instead("destination files are missing or resized"),
        Ok(Some(state)) => match Bitfield::from_hex(&state.have, expected.piece_count) {
            Ok(field) => ResumePlan::Trust(field.get_available_pieces()),
            Err(reason) => recheck_instead(&reason),
        },
    }
}

fn recheck_instead(reason: &str) -> ResumePlan {
    tracing::warn!(%reason, "Resume state could not be trusted");
    ResumePlan::Recheck
}

pub fn recheck(storage: &mut Storage, piece_hashes: &[String]) -> Bitfield {
    let mut have = Bitfield::new(piece_hashes.len());
    piece_hashes
        .iter()
        .enumerate()
        .for_each(|(index, expected)| {
            if storage
                .read_piece(index as u32)
                .is_ok_and(|piece| sha1(&piece).1 == *expected)
            {
                have.set_downloaded(index);
            }
        });
    have
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{
        state::Status,
        torrent_file::{FileEntry, Info, Layout},
    };

    fn expected() -> Expected<'static> {
        Expected {
            info_hash: "ab01",
            destination: Path::new("/downloads"),
            piece_count: 12,
        }
    }

    fn saved_with_have(have: &str) -> TorrentState {
        let expected = expected();
        TorrentState {
            version: STATE_VERSION,
            info_hash: expected.info_hash.into(),
            name: "payload".into(),
            destination: expected.destination.into(),
            total_length: 48,
            piece_length: 4,
            piece_count: expected.piece_count,
            have: have.into(),
            status: Status::Stopped,
            updated_at: "2026-12-12T18:04:11Z".into(),
            download_rate: None,
            peers_live: None,
            pid: None,
            output_id: None,
            error: None,
        }
    }

    #[test]
    fn no_state_means_fresh() {
        assert_eq!(
            plan_resume(Ok(None), &expected(), false, false),
            ResumePlan::Fresh
        );
    }

    #[test]
    fn matching_state_and_files_are_trusted() {
        assert_eq!(
            plan_resume(Ok(Some(saved_with_have("8010"))), &expected(), true, false),
            ResumePlan::Trust(vec![0, 11])
        );
    }

    #[test]
    fn force_recheck_wins() {
        assert_eq!(
            plan_resume(Ok(Some(saved_with_have("8010"))), &expected(), true, true),
            ResumePlan::Recheck
        );
    }

    #[test]
    fn truncated_files_force_a_recheck() {
        assert_eq!(
            plan_resume(Ok(Some(saved_with_have("8010"))), &expected(), false, false),
            ResumePlan::Recheck
        );
    }

    #[test]
    fn a_corrupt_state_file_forces_a_recheck() {
        assert_eq!(
            plan_resume(Err("bad json".into()), &expected(), true, false),
            ResumePlan::Recheck
        );
    }

    #[test]
    fn a_foreign_version_or_piece_count_forces_a_recheck() {
        let saved = saved_with_have("8010");
        let mismatched = [
            TorrentState {
                version: 99,
                ..saved.clone()
            },
            TorrentState {
                piece_count: 13,
                ..saved.clone()
            },
            TorrentState {
                info_hash: "other".into(),
                ..saved.clone()
            },
            TorrentState {
                destination: "/elsewhere".into(),
                ..saved
            },
            saved_with_have("not hex"),
        ];
        for state in mismatched {
            assert_eq!(
                plan_resume(Ok(Some(state)), &expected(), true, false),
                ResumePlan::Recheck
            );
        }
    }

    #[test]
    fn recheck_keeps_only_pieces_whose_hash_matches() {
        let dir = tempfile::tempdir().unwrap();
        let hashes = [b"abcd", b"zzzz"].map(|piece| sha1(piece).1);
        let info = Info {
            name: "payload".into(),
            piece_length: 4,
            pieces: Vec::new(),
            layout: Layout::Multi {
                files: vec![
                    FileEntry {
                        length: 2,
                        path: vec!["a".into()],
                    },
                    FileEntry {
                        length: 6,
                        path: vec!["b".into()],
                    },
                ],
            },
        };
        let mut storage = Storage::create(dir.path(), &info).unwrap();
        storage.write_piece(0, b"abcd").unwrap();
        storage.write_piece(1, b"efgh").unwrap();
        assert_eq!(
            recheck(&mut storage, &hashes).get_available_pieces(),
            vec![0]
        );
    }
}
