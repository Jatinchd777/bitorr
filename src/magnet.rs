use crate::metainfo::Torrent;
use crate::peer::fetch_metadata;
use crate::sha1::sha1;
use crate::tracker::announce_for;
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

const METADATA_PEER_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_METADATA_WORKERS: usize = 16;
const MAX_REPORTED_PEER_FAILURES: usize = 8;

#[derive(Debug)]
pub struct MagnetLink {
    pub info_hash: [u8; 20],
    pub trackers: Vec<String>,
}

pub struct ResolvedMagnet {
    pub torrent: Torrent,
    pub peers: Vec<SocketAddrV4>,
}

impl MagnetLink {
    pub fn parse(url: &str) -> Result<Self, String> {
        let query = url
            .strip_prefix("magnet:?")
            .ok_or("expected a magnet:? URL")?;
        let mut info_hash = None;
        let mut trackers = Vec::new();

        for item in query.split('&') {
            let Some((key, value)) = item.split_once('=') else {
                continue;
            };
            let key = percent_decode(key)?;
            let value = percent_decode(value)?;
            match key.as_str() {
                "xt" if info_hash.is_none() => {
                    if let Some(hash) = value
                        .strip_prefix("urn:btih:")
                        .or_else(|| value.strip_prefix("URN:BTIH:"))
                    {
                        info_hash = Some(parse_info_hash(hash)?);
                    }
                }
                "tr" if value
                    .get(..7)
                    .is_some_and(|scheme| scheme.eq_ignore_ascii_case("http://"))
                    || value
                        .get(..6)
                        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("udp://")) =>
                {
                    if value
                        .get(..7)
                        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("http://"))
                    {
                        trackers.push(format!("http://{}", &value[7..]));
                    } else {
                        trackers.push(format!("udp://{}", &value[6..]));
                    }
                }
                _ => {}
            }
        }

        let info_hash = info_hash.ok_or("magnet URL is missing a valid xt=urn:btih value")?;
        trackers.dedup();

        // A magnet without trackers is valid: peers will be discovered via DHT.
        Ok(Self {
            info_hash,
            trackers,
        })
    }
}

pub fn resolve(magnet: &MagnetLink, peer_id: &[u8; 20]) -> Result<ResolvedMagnet, String> {
    let mut failures = Vec::new();

    for tracker in &magnet.trackers {
        let response = match announce_for(tracker, &magnet.info_hash, 1, peer_id, 6881) {
            Ok(response) => response,
            Err(error) => {
                failures.push(format!("{tracker}: {error}"));
                continue;
            }
        };

        match fetch_metadata_from_peers(&response.peers, &magnet.info_hash, peer_id) {
            Ok(metadata) => match torrent_from_metadata(&metadata, Some(tracker)) {
                Ok(torrent) => {
                    return Ok(ResolvedMagnet {
                        torrent,
                        peers: response.peers,
                    });
                }
                Err(error) => failures.push(format!("{tracker}: {error}")),
            },
            Err(error) => failures.push(format!("{tracker}: {error}")),
        }
    }

    // No usable tracker, or every tracker failed: use the DHT to find peers.
    match crate::dht::find_peers(&magnet.info_hash) {
        Ok(peers) => match fetch_metadata_from_peers(&peers, &magnet.info_hash, peer_id) {
            Ok(metadata) => match torrent_from_metadata(&metadata, None) {
                Ok(torrent) => return Ok(ResolvedMagnet { torrent, peers }),
                Err(error) => failures.push(format!("DHT: {error}")),
            },
            Err(error) => failures.push(format!("DHT: {error}")),
        },
        Err(error) => failures.push(format!("DHT: {error}")),
    }

    Err(format!(
        "could not retrieve metadata from magnet peers{}",
        if failures.is_empty() {
            String::new()
        } else {
            format!(": {}", failures.join("; "))
        }
    ))
}

fn fetch_metadata_from_peers(
    peers: &[SocketAddrV4],
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
) -> Result<Vec<u8>, String> {
    if peers.is_empty() {
        return Err("tracker returned no peers".into());
    }

    let next_peer = AtomicUsize::new(0);
    let found_metadata = AtomicBool::new(false);
    let (tx, rx) = mpsc::channel();
    let worker_count = peers.len().min(MAX_METADATA_WORKERS);

    std::thread::scope(|scope| {
        for _ in 0..worker_count {
            let tx = tx.clone();
            let next_peer = &next_peer;
            let found_metadata = &found_metadata;
            scope.spawn(move || {
                loop {
                    if found_metadata.load(Ordering::Acquire) {
                        break;
                    }

                    let peer_index = next_peer.fetch_add(1, Ordering::Relaxed);
                    let Some(peer) = peers.get(peer_index) else {
                        break;
                    };
                    let addr = SocketAddr::from(*peer);
                    let result =
                        match fetch_metadata(addr, info_hash, peer_id, METADATA_PEER_TIMEOUT) {
                            Ok(metadata) if sha1(&metadata) == *info_hash => Ok(metadata),
                            Ok(_) => Err(format!("{addr}: metadata info-hash mismatch")),
                            Err(error) => Err(format!("{addr}: {error}")),
                        };

                    if result.is_ok() {
                        found_metadata.store(true, Ordering::Release);
                    }
                    if tx.send(result).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);

        let mut metadata = None;
        let mut peer_failures = Vec::new();
        let mut total_failures = 0usize;
        for result in rx {
            match result {
                Ok(data) => {
                    if metadata.is_none() {
                        metadata = Some(data);
                    }
                }
                Err(error) => {
                    total_failures += 1;
                    if peer_failures.len() < MAX_REPORTED_PEER_FAILURES {
                        peer_failures.push(error);
                    }
                }
            }
        }

        match metadata {
            Some(data) => Ok(data),
            None => {
                let omitted = total_failures.saturating_sub(peer_failures.len());
                let details = if omitted > 0 {
                    format!(
                        "{}; and {omitted} more peer failures",
                        peer_failures.join("; ")
                    )
                } else {
                    peer_failures.join("; ")
                };
                Err(format!(
                    "no peer supplied usable metadata{}",
                    if details.is_empty() {
                        String::new()
                    } else {
                        format!(": {details}")
                    }
                ))
            }
        }
    })
}

fn torrent_from_metadata(metadata: &[u8], announce: Option<&str>) -> Result<Torrent, String> {
    Torrent::from_metadata(metadata, announce)
}

fn parse_info_hash(value: &str) -> Result<[u8; 20], String> {
    if value.len() == 40 {
        let chunk_size = 2;
        let mut hash = [0u8; 20];
        for (index, pair) in value.as_bytes().chunks_exact(chunk_size).enumerate() {
            let hex = std::str::from_utf8(pair).map_err(|_| "invalid info hash")?;
            hash[index] = u8::from_str_radix(hex, 16).map_err(|_| "invalid hex info hash")?;
        }
        return Ok(hash);
    }
    if value.len() == 32 {
        return decode_base32(value);
    }
    Err("btih info hash must be 40-character hex or 32-character base32".into())
}

fn decode_base32(value: &str) -> Result<[u8; 20], String> {
    let mut result = [0u8; 20];
    let mut accumulator = 0u32;
    let mut bits = 0;
    let mut output = 0;

    for byte in value.bytes() {
        let upper = byte.to_ascii_uppercase();
        let digit = match upper {
            b'A'..=b'Z' => upper - b'A',
            b'2'..=b'7' => upper - b'2' + 26,
            _ => return Err("invalid base32 info hash".into()),
        };
        accumulator = (accumulator << 5) | u32::from(digit);
        bits += 5;
        while bits >= 8 {
            bits -= 8;
            if output >= result.len() {
                return Err("base32 info hash is too long".into());
            }
            result[output] = ((accumulator >> bits) & 0xff) as u8;
            output += 1;
            if bits == 0 {
                accumulator = 0;
            } else {
                accumulator &= (1u32 << bits) - 1;
            }
        }
    }

    if output != result.len() || bits != 0 {
        return Err("invalid base32 info hash length".into());
    }
    Ok(result)
}

fn percent_decode(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err("incomplete percent escape in magnet URL".into());
            }
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3])
                .map_err(|_| "invalid percent escape in magnet URL")?;
            decoded.push(
                u8::from_str_radix(hex, 16).map_err(|_| "invalid percent escape in magnet URL")?,
            );
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| "magnet URL contains invalid UTF-8".into())
}

#[cfg(test)]
mod tests {
    use super::{MagnetLink, fetch_metadata_from_peers, torrent_from_metadata};
    use crate::sha1::sha1;

    #[test]
    fn parses_hex_hash_and_decodes_tracker() {
        let magnet = MagnetLink::parse(
            "magnet:?xt=urn:btih:0000000000000000000000000000000000000000&tr=http%3A%2F%2Ftracker.example%2Fannounce",
        )
        .unwrap();

        assert_eq!(magnet.info_hash, [0; 20]);
        assert_eq!(magnet.trackers, ["http://tracker.example/announce"]);
    }

    #[test]
    fn parses_udp_tracker_urls_case_insensitively() {
        let magnet = MagnetLink::parse(
            "magnet:?xt=urn:btih:0000000000000000000000000000000000000000&tr=UDP%3A%2F%2Ftracker.example%3A6969%2Fannounce&tr=HTTP%3A%2F%2Ftracker.example%2Fannounce",
        )
        .unwrap();

        assert_eq!(
            magnet.trackers,
            [
                "udp://tracker.example:6969/announce",
                "http://tracker.example/announce",
            ]
        );
    }

    #[test]
    fn parses_base32_hash() {
        let magnet = MagnetLink::parse(
            "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&tr=http://tracker.example",
        )
        .unwrap();

        assert_eq!(magnet.info_hash, [0; 20]);
    }

    #[test]
    fn parses_mixed_case_base32_hash() {
        let magnet = MagnetLink::parse(
            "magnet:?xt=urn:btih:ABCDEFGHIJKLMNOPQRSTUVWXYZ234567&tr=HTTP://tracker.example",
        )
        .unwrap();

        assert_eq!(
            magnet.info_hash,
            [
                0x00, 0x44, 0x32, 0x14, 0xc7, 0x42, 0x54, 0xb6, 0x35, 0xcf, 0x84, 0x65, 0x3a, 0x56,
                0xd7, 0xc6, 0x75, 0xbe, 0x77, 0xdf,
            ]
        );
        assert_eq!(magnet.trackers, ["http://tracker.example"]);
    }

    #[test]
    fn accepts_trackerless_magnet_for_dht() {
        let magnet = MagnetLink::parse(
            "magnet:?xt=urn:btih:0000000000000000000000000000000000000000&dn=example",
        )
        .unwrap();

        assert_eq!(magnet.info_hash, [0; 20]);
        assert!(magnet.trackers.is_empty());
    }

    #[test]
    fn builds_torrent_from_raw_info_metadata() {
        let mut metadata = b"d6:lengthi1e4:name1:x12:piece lengthi1e6:pieces20:".to_vec();
        metadata.extend_from_slice(&[0; 20]);
        metadata.push(b'e');
        let expected_hash = sha1(&metadata);

        let torrent =
            torrent_from_metadata(&metadata, Some("http://tracker.example/announce")).unwrap();

        assert_eq!(torrent.info_hash, expected_hash);
        assert_eq!(torrent.name, "x");
        assert_eq!(torrent.total_length, 1);
    }

    #[test]
    fn reports_empty_peer_list() {
        let err = fetch_metadata_from_peers(&[], &[0; 20], &[0; 20]).unwrap_err();

        assert_eq!(err, "tracker returned no peers");
    }
}
