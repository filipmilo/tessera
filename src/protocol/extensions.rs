use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{
    bencode::{Bencode, BencodeState},
    constants::HANDSHAKE_MESSAGE,
};

const HANDSHAKE_LENGTH: usize = 68;
const PROTOCOL_LENGTH: u8 = 19;
const EXTENSION_RESERVED_BYTE: usize = 25;
const EXTENSION_MASK: u8 = 0x10;
const EXTENDED_MESSAGE_ID: u8 = 20;
const MAX_WIRE_FRAME: u32 = 1024 * 1024;
const MAX_EXTENDED_PAYLOAD: usize = 64 * 1024;
const MAX_EXTENDED_HANDSHAKE: usize = 4 * 1024;

pub(super) const EXTENDED_HANDSHAKE_ID: u8 = 0;
pub(super) const LOCAL_METADATA_ID: u8 = 1;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ExtendedHandshake {
    pub(super) metadata_id: Option<u8>,
    pub(super) metadata_size: Option<usize>,
}

pub(super) async fn exchange_handshake(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
) -> io::Result<()> {
    stream
        .write_all(&standard_handshake(info_hash, peer_id))
        .await?;
    let mut handshake = [0; HANDSHAKE_LENGTH];
    stream.read_exact(&mut handshake).await?;

    if handshake[0] != PROTOCOL_LENGTH || &handshake[1..20] != HANDSHAKE_MESSAGE {
        return Err(invalid_data("invalid BitTorrent peer handshake"));
    }
    if &handshake[28..48] != info_hash {
        return Err(invalid_data("peer handshake info hash mismatch"));
    }
    if handshake[EXTENSION_RESERVED_BYTE] & EXTENSION_MASK == 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "peer does not support extension messaging",
        ));
    }

    let payload = format!("d1:md11:ut_metadatai{LOCAL_METADATA_ID}eee");
    write_extended(stream, EXTENDED_HANDSHAKE_ID, payload.as_bytes()).await
}

fn standard_handshake(info_hash: &[u8; 20], peer_id: &[u8; 20]) -> [u8; HANDSHAKE_LENGTH] {
    let mut handshake = [0; HANDSHAKE_LENGTH];
    handshake[0] = PROTOCOL_LENGTH;
    handshake[1..20].copy_from_slice(HANDSHAKE_MESSAGE);
    handshake[EXTENSION_RESERVED_BYTE] = EXTENSION_MASK;
    handshake[28..48].copy_from_slice(info_hash);
    handshake[48..68].copy_from_slice(peer_id);
    handshake
}

pub(super) async fn read_extended(
    stream: &mut (impl AsyncRead + Unpin),
) -> io::Result<(u8, Vec<u8>)> {
    loop {
        let frame_len = stream.read_u32().await?;
        if frame_len == 0 {
            continue;
        }
        if frame_len > MAX_WIRE_FRAME {
            return Err(invalid_data("peer message exceeds frame limit"));
        }
        let message_id = stream.read_u8().await?;
        if message_id != EXTENDED_MESSAGE_ID {
            let remaining = u64::from(frame_len - 1);
            let skipped =
                tokio::io::copy(&mut (&mut *stream).take(remaining), &mut tokio::io::sink())
                    .await?;
            if skipped != remaining {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            continue;
        }

        if frame_len < 2 || frame_len as usize - 2 > MAX_EXTENDED_PAYLOAD {
            return Err(invalid_data("invalid extended message length"));
        }
        let extension_id = stream.read_u8().await?;
        let payload_len = frame_len as usize - 2;
        if extension_id == EXTENDED_HANDSHAKE_ID && payload_len > MAX_EXTENDED_HANDSHAKE {
            return Err(invalid_data("extended handshake exceeds size limit"));
        }
        let mut payload = vec![0; payload_len];
        stream.read_exact(&mut payload).await?;
        return Ok((extension_id, payload));
    }
}

pub(super) fn parse_extended_handshake(payload: &[u8]) -> io::Result<ExtendedHandshake> {
    if payload.len() > MAX_EXTENDED_HANDSHAKE {
        return Err(invalid_data("extended handshake exceeds size limit"));
    }
    let (handshake, consumed) = Bencode::decode_dict_prefix(payload).map_err(invalid_data)?;
    if consumed != payload.len() {
        return Err(invalid_data("extended handshake has trailing bytes"));
    }

    let extensions = match handshake.get("m") {
        Some(BencodeState::Dictionary(extensions, _)) => Some(extensions),
        Some(_) => return Err(invalid_data("invalid extension mapping")),
        None => None,
    };
    let metadata_id = extensions
        .and_then(|extensions| extensions.get("ut_metadata"))
        .map(|value| {
            u8::try_from(value.try_into_int().map_err(invalid_data)?)
                .map_err(|_| invalid_data("invalid ut_metadata extension ID"))
        })
        .transpose()?;
    if let (Some(id @ 1..=u8::MAX), Some(extensions)) = (metadata_id, extensions)
        && extensions
            .iter()
            .any(|(name, value)| name != "ut_metadata" && value.try_into_int() == Ok(u64::from(id)))
    {
        return Err(invalid_data("duplicate ut_metadata extension ID"));
    }
    let metadata_size = handshake
        .get("metadata_size")
        .map(|value| {
            usize::try_from(value.try_into_int().map_err(invalid_data)?)
                .map_err(|_| invalid_data("invalid advertised metadata size"))
        })
        .transpose()?;

    Ok(ExtendedHandshake {
        metadata_id,
        metadata_size,
    })
}

pub(super) async fn write_extended(
    stream: &mut (impl AsyncWrite + Unpin),
    extension_id: u8,
    payload: &[u8],
) -> io::Result<()> {
    if payload.len() > MAX_EXTENDED_PAYLOAD
        || (extension_id == EXTENDED_HANDSHAKE_ID && payload.len() > MAX_EXTENDED_HANDSHAKE)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "outgoing extended message exceeds size limit",
        ));
    }
    let frame_len = (payload.len() + 2) as u32;
    let mut frame = Vec::with_capacity(4 + frame_len as usize);
    frame.extend_from_slice(&frame_len.to_be_bytes());
    frame.extend_from_slice(&[EXTENDED_MESSAGE_ID, extension_id]);
    frame.extend_from_slice(payload);
    stream.write_all(&frame).await
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const INFO_HASH: [u8; 20] = [0xAB; 20];
    const PEER_ID: [u8; 20] = *b"-TS0300-abcdefghijkl";

    #[tokio::test]
    async fn exchange_advertises_bep_10_and_the_local_metadata_id() {
        let (mut client, mut peer) = tokio::io::duplex(128);
        let (result, ()) = tokio::join!(
            exchange_handshake(&mut client, &INFO_HASH, &PEER_ID),
            async {
                let mut handshake = [0; 68];
                peer.read_exact(&mut handshake).await.unwrap();
                assert_eq!(&handshake[..20], b"\x13BitTorrent protocol");
                assert_eq!(&handshake[20..28], &[0, 0, 0, 0, 0, 0x10, 0, 0]);
                assert_eq!(&handshake[28..48], &INFO_HASH);
                assert_eq!(&handshake[48..68], &PEER_ID);
                peer.write_all(&handshake).await.unwrap();

                let frame = b"\0\0\0\x1a\x14\0d1:md11:ut_metadatai1eee";
                let mut received = vec![0; frame.len()];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(&received, frame);
            }
        );
        result.unwrap();
    }

    #[tokio::test]
    async fn handshake_validates_protocol_hash_and_extension_bit() {
        let expected = standard_handshake(&INFO_HASH, &PEER_ID);
        for (offset, wrong, expected_error) in [
            (0, 18, io::ErrorKind::InvalidData),
            (1, b'X', io::ErrorKind::InvalidData),
            (28, 0, io::ErrorKind::InvalidData),
            (25, 0x08, io::ErrorKind::Unsupported),
        ] {
            let (mut client, mut peer) = tokio::io::duplex(128);
            let mut wrong_handshake = expected;
            wrong_handshake[offset] = wrong;
            peer.write_all(&wrong_handshake).await.unwrap();
            let error = exchange_handshake(&mut client, &INFO_HASH, &PEER_ID)
                .await
                .unwrap_err();
            assert_eq!(error.kind(), expected_error);
        }
    }

    #[tokio::test]
    async fn read_skips_keepalives_and_ordinary_frames_without_losing_alignment() {
        let mut input =
            &b"\0\0\0\0\0\0\0\x01\x00\0\0\0\x04\x05\xFF\x14\x00\0\0\0\x04\x14\x09\xFF\x00"[..];
        assert_eq!(read_extended(&mut input).await.unwrap(), (9, vec![255, 0]));
        assert!(input.is_empty());
    }

    #[tokio::test]
    async fn read_rejects_declared_oversize_and_missing_extension_id_before_payload() {
        for frame in [
            u32::MAX.to_be_bytes().to_vec(),
            [
                ((MAX_EXTENDED_PAYLOAD + 3) as u32).to_be_bytes().as_slice(),
                &[20],
            ]
            .concat(),
            [
                ((MAX_EXTENDED_HANDSHAKE + 3) as u32)
                    .to_be_bytes()
                    .as_slice(),
                &[20, 0],
            ]
            .concat(),
            vec![0, 0, 0, 1, 20],
        ] {
            assert_eq!(
                read_extended(&mut frame.as_slice())
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        }
    }

    #[tokio::test]
    async fn write_includes_both_wire_ids_and_enforces_size_limit() {
        let mut frame = Vec::new();
        write_extended(&mut frame, 41, b"abc").await.unwrap();
        assert_eq!(frame, b"\0\0\0\x05\x14\x29abc");
        assert_eq!(
            write_extended(&mut frame, 41, &vec![0; MAX_EXTENDED_PAYLOAD + 1])
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(frame, b"\0\0\0\x05\x14\x29abc");
    }

    #[test]
    fn handshake_negotiates_remote_id_and_accepts_partial_updates() {
        assert_eq!(
            parse_extended_handshake(
                b"d1:md11:ut_metadatai255e6:ut_pexi7ee13:metadata_sizei16385e1:vi2ee"
            )
            .unwrap(),
            ExtendedHandshake {
                metadata_id: Some(255),
                metadata_size: Some(16385)
            }
        );
        assert_eq!(
            parse_extended_handshake(b"d1:md11:ut_metadatai0e6:ut_pexi0eee").unwrap(),
            ExtendedHandshake {
                metadata_id: Some(0),
                metadata_size: None
            }
        );
        assert_eq!(
            parse_extended_handshake(b"d13:metadata_sizei42ee").unwrap(),
            ExtendedHandshake {
                metadata_id: None,
                metadata_size: Some(42)
            }
        );
    }

    #[test]
    fn handshake_accepts_a_negative_complete_ago() {
        assert_eq!(
            parse_extended_handshake(
                b"d12:complete_agoi-1e1:md11:ut_metadatai2ee13:metadata_sizei31235ee"
            )
            .unwrap(),
            ExtendedHandshake {
                metadata_id: Some(2),
                metadata_size: Some(31235)
            }
        );
    }

    #[test]
    fn handshake_rejects_invalid_ids_shapes_and_trailing_bytes() {
        for malformed in [
            b"d1:md11:ut_metadatai256eee".as_slice(),
            b"d1:md11:ut_metadatai-1eee",
            b"d1:md11:ut_metadata1:1ee",
            b"d1:md11:ut_metadatai5e6:ut_pexi5eee",
            b"d1:mi5ee",
            b"d13:metadata_sizei-1ee",
            b"d13:metadata_size1:xe",
            b"deextra",
        ] {
            assert_eq!(
                parse_extended_handshake(malformed).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }
}
