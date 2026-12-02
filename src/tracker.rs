#![allow(dead_code, unused_variables)]
use crate::bencode::{BValue, parse_bencode};
use crate::metainfo::Torrent;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub struct TrackerResponse {
    pub interval: u64,
    pub peers: Vec<SocketAddrV4>,
}

pub fn generate_peer_id() -> [u8; 20] {
    let mut id = [0u8; 20];
    id[..8].copy_from_slice(b"-RS0001-");

    // Simple deterministic-free seed using timestamp + pid (no external crates)
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = std::process::id() as u128;
    let mut state = nanos ^ (pid << 64) ^ 0x9e3779b97f4a7c15;

    for byte in &mut id[8..] {
        // xorshift64*
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let val = state.wrapping_mul(0x2545F4914F6CDD1D);
        *byte = (val & 0xff) as u8;
    }
    id
}

pub fn url_encode_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

pub fn announce_http(
    torrent: &Torrent,
    peer_id: &[u8; 20],
    listen_port: u16,
) -> Result<TrackerResponse, String> {
    let url = torrent.announce.strip_prefix("http://").ok_or_else(|| {
        format!(
            "only http:// supported right now, got: {}",
            torrent.announce
        )
    })?;

    let (host_port, base_path) = match url.find('/') {
        Some(idx) => (&url[..idx], &url[idx..]),
        None => (url, "/announce"),
    };

    let addr = if host_port.contains(':') {
        host_port.to_string()
    } else {
        format!("{host_port}:80")
    };

    let sep = if base_path.contains('?') { '&' } else { '?' };
    let path_and_query = format!(
        "{base_path}{sep}info_hash={}&peer_id={}&port={listen_port}&uploaded=0&downloaded=0&left={}&compact=1&event=started",
        url_encode_bytes(&torrent.info_hash),
        url_encode_bytes(peer_id),
        torrent.total_length,
    );

    // HTTP/1.0 + Connection: close avoids chunked transfer encoding
    let request = format!(
        "GET {path_and_query} HTTP/1.0\r\nHost: {host_port}\r\nUser-Agent: RustTorrent/0.1\r\nConnection: close\r\n\r\n"
    );

    let mut stream = TcpStream::connect(&addr)
        .map_err(|e| format!("failed connecting to tracker {addr}: {e}"))?;
    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("failed sending HTTP request: {e}"))?;

    let mut raw_resp = Vec::new();
    stream
        .read_to_end(&mut raw_resp)
        .map_err(|e| format!("failed reading tracker response: {e}"))?;

    let header_end = raw_resp
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("malformed HTTP response: missing header separator")?;

    let status_line = std::str::from_utf8(&raw_resp[..header_end])
        .unwrap_or("")
        .lines()
        .next()
        .unwrap_or("");
    if !status_line.contains("200") {
        return Err(format!("tracker returned non-200 status: {status_line}"));
    }

    let body = &raw_resp[header_end + 4..];
    let parsed = parse_bencode(body)?.value;
    let dict = match parsed {
        BValue::Dict(d) => d,
        _ => return Err("tracker body was not a bencoded dict".into()),
    };

    if let Some(BValue::Bytes(reason)) = dict.get(b"failure reason".as_slice()) {
        return Err(format!(
            "tracker failure: {}",
            String::from_utf8_lossy(reason)
        ));
    }

    let interval = match dict.get(b"interval".as_slice()) {
        Some(BValue::Int(n)) => u64::try_from(*n).unwrap_or(60),
        _ => 60,
    };

    let peers = match dict.get(b"peers".as_slice()) {
        Some(BValue::Bytes(compact)) => parse_compact_peers(compact)?,
        Some(BValue::List(_)) => {
            return Err("non-compact dict peer list not implemented yet".into());
        }
        _ => return Err("tracker response missing 'peers'".into()),
    };

    Ok(TrackerResponse { interval, peers })
}

fn parse_compact_peers(bytes: &[u8]) -> Result<Vec<SocketAddrV4>, String> {
    //if bytes.len() % 6 != 0
    if !bytes.len().is_multiple_of(6) {
        return Err("compact peers length is not a multiple of 6".into());
    }
    Ok(bytes
        .chunks_exact(6)
        .map(|c| {
            let ip = Ipv4Addr::new(c[0], c[1], c[2], c[3]);
            let port = u16::from_be_bytes([c[4], c[5]]);
            SocketAddrV4::new(ip, port)
        })
        .collect())
}
