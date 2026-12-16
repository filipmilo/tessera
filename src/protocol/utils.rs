use sha1::{Digest, Sha1};

pub fn sha1(candidate: &[u8]) -> (Vec<u8>, String) {
    let mut hasher = Sha1::new();

    hasher.update(candidate);

    let result = hasher.finalize();

    (
        result.to_vec(),
        result
            .iter()
            .map(|&byte| format!("%{:02x}", byte))
            .collect::<String>(),
    )
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{:02x}", byte)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn info_hash_hex_is_plain_lowercase() {
        assert_eq!(hex(&[0xAB, 0x01]), "ab01");
    }
}
