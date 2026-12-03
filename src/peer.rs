#![allow(dead_code, unused_variables)]

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

pub const BLOCK_SIZE: u32 = 16 * 1024;

/// Distinguishes an idle read timeout or a clean disconnect from a real
/// connection failure.
#[derive(Debug)]
pub enum PeerReadError {
    Timeout,
    Disconnected,
    Other(String),
}

impl std::fmt::Display for PeerReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => write!(f, "peer read timed out"),
            Self::Disconnected => write!(f, "peer disconnected"),
            Self::Other(message) => write!(f, "{message}"),
        }
    }
}

fn map_read_error(context: &str, error: std::io::Error) -> PeerReadError {
    match error.kind() {
        ErrorKind::WouldBlock | ErrorKind::TimedOut => PeerReadError::Timeout,
        ErrorKind::UnexpectedEof => PeerReadError::Disconnected,
        _ => PeerReadError::Other(format!("{context}: {error}")),
    }
}

fn map_handshake_error(context: &str, error: std::io::Error) -> String {
    match error.kind() {
        ErrorKind::WouldBlock | ErrorKind::TimedOut => format!("{context} timed out"),
        ErrorKind::UnexpectedEof => format!("{context} failed: peer disconnected"),
        _ => format!("{context} failed: {error}"),
    }
}

#[derive(Debug)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<u8>),
    Request {
        index: u32,
        begin: u32,
        length: u32,
    },
    Piece {
        index: u32,
        begin: u32,
        data: Vec<u8>,
    },
    Extended {
        extension_id: u8,
        payload: Vec<u8>,
    },
    Cancel {
        index: u32,
        begin: u32,
        length: u32,
    },
    Unknown {
        id: u8,
        payload: Vec<u8>,
    },
}

pub struct PeerConn {
    stream: TcpStream,
    pub supports_extensions: bool,
    pub peer_choking: bool,
    pub peer_interested: bool,
    pub am_choking: bool,
    pub am_interested: bool,
    pub bitfield: Vec<u8>,
}

impl PeerConn {
    pub fn connect_and_handshake(
        addr: SocketAddr,
        info_hash: &[u8; 20],
        peer_id: &[u8; 20],
        num_pieces: usize,
        timeout: Duration,
    ) -> Result<Self, String> {
        let mut stream = TcpStream::connect_timeout(&addr, timeout)
            .map_err(|e| format!("connect {addr} failed: {e}"))?;
        stream.set_read_timeout(Some(timeout)).ok();
        stream.set_write_timeout(Some(timeout)).ok();

        let mut hs = [0u8; 68];
        hs[0] = 19;
        hs[1..20].copy_from_slice(b"BitTorrent protocol");
        // Advertise support for the BEP 10 extension protocol.
        hs[25] |= 0x10;
        hs[28..48].copy_from_slice(info_hash);
        hs[48..68].copy_from_slice(peer_id);

        stream
            .write_all(&hs)
            .map_err(|e| map_handshake_error("write handshake", e))?;

        let mut resp = [0u8; 68];
        stream
            .read_exact(&mut resp)
            .map_err(|e| map_handshake_error("read handshake", e))?;

        if resp[0] != 19 || &resp[1..20] != b"BitTorrent protocol" {
            return Err("invalid protocol header in handshake".into());
        }
        if &resp[28..48] != info_hash {
            return Err("info_hash mismatch in handshake".into());
        }

        let bitfield_len = num_pieces.div_ceil(8);
        Ok(Self {
            stream,
            supports_extensions: resp[25] & 0x10 != 0,
            peer_choking: true,
            peer_interested: false,
            am_choking: true,
            am_interested: false,
            bitfield: vec![0u8; bitfield_len],
        })
    }

    pub fn has_piece(&self, index: usize) -> bool {
        let byte_idx = index / 8;
        let bit_offset = 7 - (index % 8);
        self.bitfield
            .get(byte_idx)
            .map(|b| (b & (1 << bit_offset)) != 0)
            .unwrap_or(false)
    }

    pub fn set_piece(&mut self, index: usize) {
        let byte_idx = index / 8;
        let bit_offset = 7 - (index % 8);
        if let Some(b) = self.bitfield.get_mut(byte_idx) {
            *b |= 1 << bit_offset;
        }
    }

    pub fn send_interested(&mut self) -> Result<(), String> {
        self.am_interested = true;
        self.stream
            .write_all(&[0, 0, 0, 1, 2])
            .map_err(|e| format!("send interested failed: {e}"))
    }

    pub fn send_request(&mut self, index: u32, begin: u32, length: u32) -> Result<(), String> {
        let mut buf = [0u8; 17];
        buf[0..4].copy_from_slice(&13u32.to_be_bytes());
        buf[4] = 6;
        buf[5..9].copy_from_slice(&index.to_be_bytes());
        buf[9..13].copy_from_slice(&begin.to_be_bytes());
        buf[13..17].copy_from_slice(&length.to_be_bytes());
        self.stream
            .write_all(&buf)
            .map_err(|e| format!("send request failed: {e}"))
    }

    pub fn send_extended(&mut self, extension_id: u8, payload: &[u8]) -> Result<(), String> {
        let length =
            u32::try_from(payload.len() + 2).map_err(|_| "extended message is too large")?;
        self.stream
            .write_all(&length.to_be_bytes())
            .and_then(|_| self.stream.write_all(&[20, extension_id]))
            .and_then(|_| self.stream.write_all(payload))
            .map_err(|e| format!("send extended message failed: {e}"))
    }

    pub fn set_read_timeout(&mut self, timeout: Duration) -> Result<(), String> {
        self.stream
            .set_read_timeout(Some(timeout))
            .map_err(|e| format!("failed setting read timeout: {e}"))
    }

    pub fn read_message(&mut self) -> Result<PeerMessage, String> {
        self.read_message_classified()
            .map_err(|error| error.to_string())
    }

    pub fn read_message_classified(&mut self) -> Result<PeerMessage, PeerReadError> {
        let mut len_buf = [0u8; 4];
        self.stream
            .read_exact(&mut len_buf)
            .map_err(|e| map_read_error("read msg len failed", e))?;
        let len = u32::from_be_bytes(len_buf);

        if len == 0 {
            return Ok(PeerMessage::KeepAlive);
        }
        if len > 2 * 1024 * 1024 {
            return Err(PeerReadError::Other(format!(
                "unreasonably large message length: {len}"
            )));
        }

        let mut id_buf = [0u8; 1];
        self.stream
            .read_exact(&mut id_buf)
            .map_err(|e| map_read_error("read msg id failed", e))?;
        let id = id_buf[0];

        let payload_len = (len - 1) as usize;
        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            self.stream
                .read_exact(&mut payload)
                .map_err(|e| map_read_error("read msg payload failed", e))?;
        }

        let msg = match id {
            0 => {
                self.peer_choking = true;
                PeerMessage::Choke
            }
            1 => {
                self.peer_choking = false;
                PeerMessage::Unchoke
            }
            2 => {
                self.peer_interested = true;
                PeerMessage::Interested
            }
            3 => {
                self.peer_interested = false;
                PeerMessage::NotInterested
            }
            4 if payload.len() == 4 => {
                let idx = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                self.set_piece(idx as usize);
                PeerMessage::Have(idx)
            }
            5 => {
                self.bitfield = payload.clone();
                PeerMessage::Bitfield(payload)
            }
            6 if payload.len() == 12 => PeerMessage::Request {
                index: u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
                begin: u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]),
                length: u32::from_be_bytes([payload[8], payload[9], payload[10], payload[11]]),
            },
            7 if payload.len() > 8 => PeerMessage::Piece {
                index: u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
                begin: u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]),
                data: payload[8..].to_vec(),
            },
            8 if payload.len() == 12 => PeerMessage::Cancel {
                index: u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
                begin: u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]),
                length: u32::from_be_bytes([payload[8], payload[9], payload[10], payload[11]]),
            },
            20 if !payload.is_empty() => PeerMessage::Extended {
                extension_id: payload[0],
                payload: payload[1..].to_vec(),
            },
            _ => PeerMessage::Unknown { id, payload },
        };

        Ok(msg)
    }
}

pub fn fetch_metadata(
    addr: SocketAddr,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    use crate::bencode::{BValue, parse_bencode};

    const PIECE_SIZE: usize = 16 * 1024;
    const MAX_METADATA_SIZE: usize = 16 * 1024 * 1024;
    // The extension ID we advertise for messages the peer sends to us.
    const OUR_METADATA_EXTENSION_ID: u8 = 1;

    let mut conn = PeerConn::connect_and_handshake(addr, info_hash, peer_id, 0, timeout)?;
    if !conn.supports_extensions {
        return Err("peer does not support the extension protocol".into());
    }
    let handshake = format!("d1:md11:ut_metadatai{OUR_METADATA_EXTENSION_ID}eee");
    conn.send_extended(0, handshake.as_bytes())?;

    // The peer's ID is what we use when sending requests to it; responses
    // from it use the ID we advertised above (OUR_METADATA_EXTENSION_ID).
    let (peer_metadata_extension_id, metadata_size) = loop {
        match conn.read_message()? {
            PeerMessage::Extended {
                extension_id: 0,
                payload,
            } => {
                let parsed = parse_bencode(&payload)?;
                let BValue::Dict(dict) = parsed.value else {
                    return Err("peer extension handshake was not a dictionary".into());
                };
                let extension_id = match dict.get(b"m".as_slice()) {
                    Some(BValue::Dict(extensions)) => {
                        match extensions.get(b"ut_metadata".as_slice()) {
                            Some(BValue::Int(id)) => {
                                let id = u8::try_from(*id)
                                    .map_err(|_| "invalid ut_metadata extension id")?;
                                if id == 0 {
                                    return Err("peer disabled ut_metadata".into());
                                }
                                id
                            }
                            _ => return Err("peer does not support ut_metadata".into()),
                        }
                    }
                    _ => return Err("peer extension handshake is missing extensions".into()),
                };
                let size = match dict.get(b"metadata_size".as_slice()) {
                    Some(BValue::Int(size)) => {
                        usize::try_from(*size).map_err(|_| "invalid metadata size")?
                    }
                    _ => return Err("peer extension handshake is missing metadata_size".into()),
                };
                if size == 0 || size > MAX_METADATA_SIZE {
                    return Err(format!("metadata size is out of range: {size}"));
                }
                break (extension_id, size);
            }
            PeerMessage::Extended { .. } | PeerMessage::KeepAlive => {}
            _ => {}
        }
    };

    let piece_count = metadata_size.div_ceil(PIECE_SIZE);
    let mut metadata = Vec::with_capacity(metadata_size);
    for piece in 0..piece_count {
        let request = format!("d8:msg_typei0e5:piecei{piece}ee");
        conn.send_extended(peer_metadata_extension_id, request.as_bytes())?;

        loop {
            let PeerMessage::Extended {
                extension_id,
                payload,
            } = conn.read_message()?
            else {
                continue;
            };
            if extension_id != OUR_METADATA_EXTENSION_ID {
                continue;
            }

            let header = parse_bencode(&payload)?;
            let BValue::Dict(dict) = header.value else {
                return Err("metadata response header was not a dictionary".into());
            };
            let response_piece = match dict.get(b"piece".as_slice()) {
                Some(BValue::Int(index)) => {
                    usize::try_from(*index).map_err(|_| "invalid metadata piece index")?
                }
                _ => return Err("metadata response is missing piece index".into()),
            };
            if response_piece != piece {
                continue;
            }
            match dict.get(b"msg_type".as_slice()) {
                Some(BValue::Int(1)) => {}
                Some(BValue::Int(2)) => return Err("peer rejected metadata request".into()),
                // Requests (type 0) and unknown future types must be ignored.
                Some(BValue::Int(_)) => continue,
                _ => return Err("invalid metadata response type".into()),
            }

            let data = payload
                .get(header.end..)
                .ok_or("metadata response header exceeds message")?;
            let expected_len = (metadata_size - piece * PIECE_SIZE).min(PIECE_SIZE);
            if data.len() != expected_len {
                return Err(format!(
                    "metadata piece {piece} has invalid length: expected {expected_len}, got {}",
                    data.len()
                ));
            }
            metadata.extend_from_slice(data);
            break;
        }
    }

    Ok(metadata)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_read_timeouts_and_disconnects() {
        let timeout = std::io::Error::from(ErrorKind::WouldBlock);
        assert!(matches!(
            map_read_error("read", timeout),
            PeerReadError::Timeout
        ));

        let eof = std::io::Error::from(ErrorKind::UnexpectedEof);
        assert!(matches!(
            map_read_error("read", eof),
            PeerReadError::Disconnected
        ));

        let reset = std::io::Error::from(ErrorKind::ConnectionReset);
        assert!(matches!(
            map_read_error("read", reset),
            PeerReadError::Other(_)
        ));
    }
}
