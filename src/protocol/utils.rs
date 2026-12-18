use sha1::{Digest, Sha1};

pub fn sha1(candidate: &[u8]) -> ([u8; 20], String) {
    let mut hasher = Sha1::new();

    hasher.update(candidate);

    let result = hasher.finalize().into();
    (result, percent_encode(&result))
}

pub fn percent_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("%{byte:02x}")).collect()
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
