use std::collections::HashSet;

use super::constants::UPLOAD_SLOTS;

#[derive(Debug, Clone, Copy)]
pub struct PeerSnapshot<'a> {
    pub address: &'a str,
    pub interested: bool,
    pub unchoked: bool,
    pub download_rate: u64,
    pub upload_rate: u64,
}

pub fn peers_to_unchoke<'a>(peers: &[PeerSnapshot<'a>]) -> HashSet<&'a str> {
    let interested = peers.iter().filter(|peer| peer.interested);
    let holding_a_slot = interested.clone().filter(|peer| peer.unchoked);
    let waiting = interested.filter(|peer| !peer.unchoked);

    holding_a_slot
        .chain(waiting)
        .take(UPLOAD_SLOTS)
        .map(|peer| peer.address)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(address: &str, interested: bool, unchoked: bool) -> PeerSnapshot<'_> {
        PeerSnapshot {
            address,
            interested,
            unchoked,
            download_rate: 0,
            upload_rate: 0,
        }
    }

    fn chosen<'a>(peers: &[PeerSnapshot<'a>]) -> Vec<&'a str> {
        let mut chosen = peers_to_unchoke(peers).into_iter().collect::<Vec<_>>();
        chosen.sort_unstable();
        chosen
    }

    #[test]
    fn the_slots_go_to_the_first_interested_peers() {
        let peers = ["a", "b", "c", "d", "e", "f"].map(|address| peer(address, true, false));

        assert_eq!(chosen(&peers), ["a", "b", "c", "d"]);
    }

    #[test]
    fn a_peer_keeps_its_slot_over_an_older_one_that_is_waiting() {
        let peers = [
            peer("a", true, false),
            peer("b", true, false),
            peer("c", true, true),
            peer("d", true, true),
            peer("e", true, true),
            peer("f", true, true),
        ];

        assert_eq!(chosen(&peers), ["c", "d", "e", "f"]);
    }

    #[test]
    fn a_peer_that_is_not_interested_gets_no_slot_even_if_it_had_one() {
        let peers = [
            peer("a", false, true),
            peer("b", false, false),
            peer("c", true, false),
        ];

        assert_eq!(chosen(&peers), ["c"]);
    }
}
