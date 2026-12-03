#![allow(dead_code, unused_variables)]
use crate::bencode::{BValue, parse_bencode};
use crate::metainfo::Torrent;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpStream, ToSocketAddrs, UdpSocket};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TRACKER_TIMEOUT: Duration = Duration::from_secs(5);
const UDP_TRACKER_PROTOCOL_ID: u64 = 0x41727101980;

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
    announce_http_for(
        &torrent.announce,
        &torrent.info_hash,
        torrent.total_length,
        peer_id,
        listen_port,
    )
}

pub fn announce_http_for(
    announce: &str,
    info_hash: &[u8; 20],
    left: u64,
    peer_id: &[u8; 20],
    listen_port: u16,
) -> Result<TrackerResponse, String> {
    let url = announce
        .strip_prefix("http://")
        .ok_or_else(|| format!("only http:// supported right now, got: {}", announce))?;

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
        url_encode_bytes(info_hash),
        url_encode_bytes(peer_id),
        left,
    );

    // HTTP/1.0 + Connection: close avoids chunked transfer encoding
    let request = format!(
        "GET {path_and_query} HTTP/1.0\r\nHost: {host_port}\r\nUser-Agent: RustTorrent/0.1\r\nConnection: close\r\n\r\n"
    );

    let mut stream = TcpStream::connect(&addr)
        .map_err(|e| format!("failed connecting to tracker {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(TRACKER_TIMEOUT))
        .map_err(|e| format!("failed setting tracker read timeout: {e}"))?;
    stream
        .set_write_timeout(Some(TRACKER_TIMEOUT))
        .map_err(|e| format!("failed setting tracker write timeout: {e}"))?;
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

pub fn announce_for(
    announce: &str,
    info_hash: &[u8; 20],
    left: u64,
    peer_id: &[u8; 20],
    listen_port: u16,
) -> Result<TrackerResponse, String> {
    if announce.starts_with("http://") {
        announce_http_for(announce, info_hash, left, peer_id, listen_port)
    } else if announce.starts_with("udp://") {
        announce_udp_for(announce, info_hash, left, peer_id, listen_port)
    } else {
        Err(format!("unsupported tracker protocol: {announce}"))
    }
}

fn announce_udp_for(
    announce: &str,
    info_hash: &[u8; 20],
    left: u64,
    peer_id: &[u8; 20],
    listen_port: u16,
) -> Result<TrackerResponse, String> {
    let url = announce
        .strip_prefix("udp://")
        .ok_or_else(|| format!("invalid UDP tracker URL: {announce}"))?;
    let host_port = url.split('/').next().unwrap_or_default();
    if host_port.is_empty() {
        return Err("UDP tracker URL is missing a host".into());
    }
    let address = if host_port.starts_with('[') || host_port.matches(':').count() == 1 {
        host_port.to_string()
    } else {
        format!("{host_port}:80")
    };
    let tracker_addr = address
        .to_socket_addrs()
        .map_err(|e| format!("failed resolving UDP tracker {address}: {e}"))?
        .next()
        .ok_or_else(|| format!("UDP tracker {address} resolved to no addresses"))?;
    let bind_addr = if tracker_addr.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let socket = UdpSocket::bind(bind_addr)
        .map_err(|e| format!("failed binding UDP tracker socket: {e}"))?;
    socket
        .connect(tracker_addr)
        .map_err(|e| format!("failed connecting to UDP tracker {tracker_addr}: {e}"))?;
    socket
        .set_read_timeout(Some(TRACKER_TIMEOUT))
        .map_err(|e| format!("failed setting UDP tracker timeout: {e}"))?;

    let transaction_id = tracker_transaction_id();
    let mut connect_request = Vec::with_capacity(16);
    connect_request.extend_from_slice(&UDP_TRACKER_PROTOCOL_ID.to_be_bytes());
    connect_request.extend_from_slice(&0u32.to_be_bytes());
    connect_request.extend_from_slice(&transaction_id.to_be_bytes());
    socket
        .send(&connect_request)
        .map_err(|e| format!("failed sending UDP tracker connect request: {e}"))?;

    let mut response = [0u8; 65_535];
    let response_len = socket
        .recv(&mut response)
        .map_err(|e| format!("failed receiving UDP tracker connect response: {e}"))?;
    let connection_id = parse_udp_tracker_response(&response[..response_len], 0, transaction_id)?;
    let transaction_id = tracker_transaction_id();

    let mut announce_request = Vec::with_capacity(98);
    announce_request.extend_from_slice(&connection_id.to_be_bytes());
    announce_request.extend_from_slice(&1u32.to_be_bytes());
    announce_request.extend_from_slice(&transaction_id.to_be_bytes());
    announce_request.extend_from_slice(info_hash);
    announce_request.extend_from_slice(peer_id);
    announce_request.extend_from_slice(&0u64.to_be_bytes());
    announce_request.extend_from_slice(&left.to_be_bytes());
    announce_request.extend_from_slice(&0u64.to_be_bytes());
    announce_request.extend_from_slice(&2u32.to_be_bytes());
    announce_request.extend_from_slice(&0u32.to_be_bytes());
    announce_request.extend_from_slice(&transaction_id.to_be_bytes());
    announce_request.extend_from_slice(&u32::MAX.to_be_bytes());
    announce_request.extend_from_slice(&listen_port.to_be_bytes());
    socket
        .send(&announce_request)
        .map_err(|e| format!("failed sending UDP tracker announce: {e}"))?;

    let response_len = socket
        .recv(&mut response)
        .map_err(|e| format!("failed receiving UDP tracker announce response: {e}"))?;
    parse_udp_announce_response(&response[..response_len], transaction_id)
}

fn tracker_transaction_id() -> u32 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    (nanos as u32) ^ std::process::id()
}

fn parse_udp_tracker_response(
    response: &[u8],
    expected_action: u32,
    expected_transaction_id: u32,
) -> Result<u64, String> {
    if response.len() < 8 {
        return Err("UDP tracker response is too short".into());
    }
    let action = u32::from_be_bytes(response[0..4].try_into().unwrap());
    let transaction_id = u32::from_be_bytes(response[4..8].try_into().unwrap());
    if transaction_id != expected_transaction_id {
        return Err("UDP tracker transaction ID mismatch".into());
    }
    if action == 3 {
        let error = String::from_utf8_lossy(&response[8..]);
        return Err(format!("UDP tracker failure: {error}"));
    }
    if action != expected_action {
        return Err(format!(
            "unexpected UDP tracker action: expected {expected_action}, got {action}"
        ));
    }
    if expected_action == 0 && response.len() < 16 {
        return Err("UDP tracker connect response is too short".into());
    }
    let connection_id = if expected_action == 0 {
        u64::from_be_bytes(response[8..16].try_into().unwrap())
    } else {
        0
    };
    Ok(connection_id)
}

fn parse_udp_announce_response(
    response: &[u8],
    expected_transaction_id: u32,
) -> Result<TrackerResponse, String> {
    if response.len() < 20 {
        return Err("UDP tracker announce response is too short".into());
    }
    parse_udp_tracker_response(response, 1, expected_transaction_id)?;
    let interval = u32::from_be_bytes(response[8..12].try_into().unwrap()) as u64;
    let peers = parse_compact_peers(&response[20..])?;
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

#[cfg(test)]
mod tests {
    use super::{parse_udp_announce_response, parse_udp_tracker_response};

    #[test]
    fn parses_udp_tracker_connect_response() {
        let response = [
            0, 0, 0, 0, 0, 0, 0, 7, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88,
        ];

        assert_eq!(
            parse_udp_tracker_response(&response, 0, 7).unwrap(),
            0x1122334455667788
        );
    }

    #[test]
    fn parses_udp_tracker_announce_response() {
        let response = [
            0, 0, 0, 1, 0, 0, 0, 9, 0, 0, 0, 30, 0, 0, 0, 12, 0, 0, 0, 3, 127, 0, 0, 1, 0x1a, 0xe1,
        ];
        let parsed = parse_udp_announce_response(&response, 9).unwrap();

        assert_eq!(parsed.interval, 30);
        assert_eq!(parsed.peers.len(), 1);
        assert_eq!(parsed.peers[0].ip().octets(), [127, 0, 0, 1]);
        assert_eq!(parsed.peers[0].port(), 6881);
    }
}
