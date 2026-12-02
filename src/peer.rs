#![allow(dead_code, unused_variables)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

pub const BLOCK_SIZE: u32 = 16 * 1024;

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
        // hs[20..28] stays 0 (reserved)
        hs[28..48].copy_from_slice(info_hash);
        hs[48..68].copy_from_slice(peer_id);

        stream
            .write_all(&hs)
            .map_err(|e| format!("write handshake failed: {e}"))?;

        let mut resp = [0u8; 68];
        stream
            .read_exact(&mut resp)
            .map_err(|e| format!("read handshake failed: {e}"))?;

        if resp[0] != 19 || &resp[1..20] != b"BitTorrent protocol" {
            return Err("invalid protocol header in handshake".into());
        }
        if &resp[28..48] != info_hash {
            return Err("info_hash mismatch in handshake".into());
        }

        let bitfield_len = num_pieces.div_ceil(8);
        Ok(Self {
            stream,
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

    pub fn read_message(&mut self) -> Result<PeerMessage, String> {
        let mut len_buf = [0u8; 4];
        self.stream
            .read_exact(&mut len_buf)
            .map_err(|e| format!("read msg len failed: {e}"))?;
        let len = u32::from_be_bytes(len_buf);

        if len == 0 {
            return Ok(PeerMessage::KeepAlive);
        }
        if len > 2 * 1024 * 1024 {
            return Err(format!("unreasonably large message length: {len}"));
        }

        let mut id_buf = [0u8; 1];
        self.stream
            .read_exact(&mut id_buf)
            .map_err(|e| format!("read msg id failed: {e}"))?;
        let id = id_buf[0];

        let payload_len = (len - 1) as usize;
        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            self.stream
                .read_exact(&mut payload)
                .map_err(|e| format!("read msg payload failed: {e}"))?;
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
            _ => PeerMessage::Unknown { id, payload },
        };

        Ok(msg)
    }
}
