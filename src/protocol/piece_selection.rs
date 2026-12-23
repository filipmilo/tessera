use std::cmp::Ordering;

use crate::protocol::{bitfield::Bitfield, constants::RAREST_FIRST_DOWNLOAD_COUNT_THRESHOLD};
use rand::RngExt;

#[derive(Debug, PartialEq)]
pub struct PieceSelection {
    piece_availability: Vec<u32>,
    pub downloaded_count: u32,
}

impl PieceSelection {
    pub fn with_downloaded(piece_number: usize, downloaded: usize) -> Self {
        Self {
            piece_availability: vec![0; piece_number],
            downloaded_count: downloaded as u32,
        }
    }

    pub fn increment_piece(&mut self, index: usize) {
        self.piece_availability[index] += 1;
    }

    pub fn decrement_piece(&mut self, index: usize) {
        self.piece_availability[index] = self.piece_availability[index].saturating_sub(1);
    }

    pub fn increment_download_count(&mut self) {
        self.downloaded_count += 1;
    }

    /// Picks a piece for one peer out of what that peer actually holds, leaving
    /// out anything already downloaded or already asked of someone else.
    ///
    /// The first few pieces are chosen at random: the rarest piece usually has a
    /// single source, and until a complete piece exists there is nothing to
    /// trade back to the swarm. After that it is rarest first.
    pub fn select(&self, offered: &Bitfield, have: &Bitfield, requested: &Bitfield) -> Option<u32> {
        let is_opening = self.downloaded_count < RAREST_FIRST_DOWNLOAD_COUNT_THRESHOLD;
        let candidates = || offered.pieces_outside(have, requested);
        let rank = |index: u32| {
            if is_opening {
                0
            } else {
                self.availability(index)
            }
        };

        // Rarest first is a swarm-health rule, so it has to break ties randomly:
        // taking the first minimum makes every client sharing a view chase the
        // same piece, which is the imbalance the rule exists to prevent.
        let (scarcest, ties) =
            candidates()
                .map(rank)
                .fold((u32::MAX, 0), |(scarcest, ties), found| {
                    match found.cmp(&scarcest) {
                        Ordering::Less => (found, 1),
                        Ordering::Equal => (scarcest, ties + 1),
                        Ordering::Greater => (scarcest, ties),
                    }
                });

        if ties == 0 {
            return None;
        }

        candidates()
            .filter(|index| rank(*index) == scarcest)
            .nth(rand::rng().random_range(0..ties))
    }

    fn availability(&self, index: u32) -> u32 {
        self.piece_availability[index as usize]
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn selection_seeded_with_downloads_counts_them() {
        let mut selection = PieceSelection::with_downloaded(10, 0);
        (0..4).for_each(|_| selection.increment_download_count());
        assert_eq!(PieceSelection::with_downloaded(10, 4), selection);
    }

    fn offered(pieces: &[u32]) -> Bitfield {
        let mut field = Bitfield::new(4);
        pieces.iter().for_each(|&index| {
            field.insert(index);
        });
        field
    }

    fn set(pieces: &[u32]) -> HashSet<u32> {
        pieces.iter().copied().collect()
    }

    fn none_requested() -> Bitfield {
        Bitfield::new(4)
    }

    // Availability counts, one per piece, with enough pieces downloaded that
    // selection has left random-first behind.
    fn swarm(availability: &[u32]) -> PieceSelection {
        PieceSelection {
            piece_availability: availability.to_vec(),
            downloaded_count: RAREST_FIRST_DOWNLOAD_COUNT_THRESHOLD,
        }
    }

    fn nothing_downloaded(piece_count: usize) -> Bitfield {
        Bitfield::new(piece_count)
    }

    // Piece 0 is the scarcest in the swarm but this peer does not hold it, so
    // the choice falls to the scarcest of the three it does.
    #[test]
    fn picks_the_rarest_piece_the_peer_actually_holds() {
        let selection = swarm(&[1, 2, 9, 9]);

        let picked = selection.select(
            &offered(&[1, 2, 3]),
            &nothing_downloaded(4),
            &none_requested(),
        );

        assert_eq!(picked, Some(1));
    }

    #[test]
    fn never_offers_a_piece_the_peer_does_not_have() {
        let selection = swarm(&[1, 5, 5, 5]);

        let picked = selection.select(&offered(&[3]), &nothing_downloaded(4), &none_requested());

        assert_eq!(picked, Some(3));
    }

    #[test]
    fn skips_pieces_already_downloaded() {
        let selection = swarm(&[1, 2, 3, 4]);
        let mut have = nothing_downloaded(4);

        have.set_downloaded(0);

        let picked = selection.select(&offered(&[0, 1]), &have, &none_requested());

        assert_eq!(picked, Some(1));
    }

    // Without this the same rarest piece is handed to a second idle peer on the
    // next event, and two connections race to fetch identical bytes.
    #[test]
    fn skips_pieces_already_requested_from_another_peer() {
        let selection = swarm(&[1, 2, 3, 4]);

        let picked = selection.select(&offered(&[0, 1]), &nothing_downloaded(4), &offered(&[0]));

        assert_eq!(picked, Some(1));
    }

    #[test]
    fn yields_nothing_when_every_offered_piece_is_spoken_for() {
        let selection = swarm(&[1, 2, 3, 4]);

        let picked = selection.select(&offered(&[0, 1]), &nothing_downloaded(4), &offered(&[0, 1]));

        assert_eq!(picked, None);
    }

    #[test]
    fn yields_nothing_when_the_peer_offers_nothing() {
        let selection = swarm(&[1, 2, 3, 4]);

        let picked = selection.select(&offered(&[]), &nothing_downloaded(4), &none_requested());

        assert_eq!(picked, None);
    }

    // Every client with the same view would otherwise chase the same index.
    #[test]
    fn spreads_its_choice_across_pieces_that_are_equally_rare() {
        let selection = swarm(&[2, 2, 2, 9]);
        let all = offered(&[0, 1, 2, 3]);

        let picked = (0..200)
            .filter_map(|_| selection.select(&all, &nothing_downloaded(4), &none_requested()))
            .collect::<HashSet<u32>>();

        assert_eq!(picked, set(&[0, 1, 2]));
    }

    // Announcements that are never taken back leave rarest-first ranking
    // pieces by how early they were first seen rather than by how rare they are.
    #[test]
    fn a_departed_peers_announcements_stop_counting_towards_rarity() {
        let mut selection = swarm(&[0, 0]);
        let holder = offered(&[0, 1]);

        (0..3).for_each(|_| selection.increment_piece(0));
        (0..2).for_each(|_| selection.increment_piece(1));

        assert_eq!(
            selection.select(&holder, &nothing_downloaded(2), &none_requested()),
            Some(1)
        );

        (0..2).for_each(|_| selection.decrement_piece(0));

        assert_eq!(
            selection.select(&holder, &nothing_downloaded(2), &none_requested()),
            Some(0)
        );
    }

    #[test]
    fn availability_never_falls_below_nobody() {
        let mut selection = swarm(&[0]);

        selection.decrement_piece(0);

        assert_eq!(selection.availability(0), 0);
    }

    #[test]
    fn the_opening_pieces_are_chosen_at_random_rather_than_rarest() {
        let opening = PieceSelection {
            piece_availability: vec![1, 9, 9, 9],
            downloaded_count: 0,
        };
        let all = offered(&[0, 1, 2, 3]);

        let picked = (0..200)
            .filter_map(|_| opening.select(&all, &nothing_downloaded(4), &none_requested()))
            .collect::<HashSet<u32>>();

        assert_eq!(picked, set(&[0, 1, 2, 3]));
    }

    #[test]
    fn rarest_first_takes_over_once_enough_pieces_have_landed() {
        let mut selection = PieceSelection {
            piece_availability: vec![1, 9, 9, 9],
            downloaded_count: 0,
        };

        (0..RAREST_FIRST_DOWNLOAD_COUNT_THRESHOLD)
            .for_each(|_| selection.increment_download_count());

        let all = offered(&[0, 1, 2, 3]);

        let picked = (0..50)
            .filter_map(|_| selection.select(&all, &nothing_downloaded(4), &none_requested()))
            .collect::<HashSet<u32>>();

        assert_eq!(picked, set(&[0]));
    }

    #[test]
    fn reaches_every_tie_across_byte_boundaries() {
        let selection = swarm(&[1; 20]);
        let all = Bitfield::from(vec![0xFF; 3], 20);
        let have = Bitfield::from(vec![0xFF, 0x00, 0x00], 20);
        let requested = Bitfield::from(vec![0x00, 0xFF, 0x00], 20);

        let picked = (0..400)
            .filter_map(|_| selection.select(&all, &have, &requested))
            .collect::<HashSet<u32>>();

        assert_eq!(picked, set(&[16, 17, 18, 19]));
    }
}
