#![allow(dead_code, unused_variables)]
//! Web-seed (BEP 19) downloader: fetches pieces over plain HTTP range
//! requests from the URLs in the torrent's `url-list`.

use crate::metainfo::Torrent;
use crate::storage::PieceAssembler;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

#[derive(Clone)]
pub struct WebSeed {
    /// (host:port, path_prefix) parsed from a url-list entry.
    pub host_port: String,
    pub base_path: String,
}

impl WebSeed {
    /// Parse a `http://host[:port]/path` or `https://host/path` URL.
    /// HTTPS is not supported (no TLS in this client), but many mirrors
    /// also serve plain HTTP, so https URLs are kept and tried against
    /// port 80.
    pub fn from_url(url: &str) -> Option<Self> {
        let is_https = url.starts_with("https://");
        let rest = url
            .strip_prefix("http://")
            .or_else(|| url.strip_prefix("https://"))?;
        let (host_port, base_path) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, "/"),
        };
        if host_port.is_empty() {
            return None;
        }
        let host_port = if is_https {
            // HTTPS is not supported (no TLS in this client), but many
            // mirrors also serve plain HTTP, so try port 80 with the bare
            // hostname.
            let host = match host_port.rsplit_once(':') {
                Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) && !p.is_empty() => h,
                _ => host_port,
            };
            format!("{host}:80")
        } else if host_port.contains(':') {
            host_port.to_string()
        } else {
            format!("{host_port}:80")
        };
        // BEP 19: a trailing '/' means the URL is a directory to append
        // the file name to; otherwise it points directly at the file.
        let base_path = base_path.to_string();
        Some(Self {
            host_port,
            base_path,
        })
    }
}

/// Perform a ranged GET and return the response body bytes.
pub fn http_get_range(
    seed: &WebSeed,
    path: &str,
    start: u64,
    end_inclusive: u64,
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    let mut stream = TcpStream::connect(&seed.host_port)
        .map_err(|e| format!("connect {} failed: {e}", seed.host_port))?;
    stream.set_read_timeout(Some(timeout)).ok();
    stream.set_write_timeout(Some(timeout)).ok();

    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {}\r\nUser-Agent: bitorr/0.1\r\nRange: bytes={start}-{end_inclusive}\r\nConnection: close\r\n\r\n",
        seed.host_port
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("send request failed: {e}"))?;

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response failed: {e}"))?;

    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("malformed HTTP response: missing header separator")?;
    let headers = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let status_line = headers.lines().next().unwrap_or("");
    if !(status_line.contains("200") || status_line.contains("206")) {
        return Err(format!("non-200/206 status: {status_line}"));
    }
    Ok(raw[header_end + 4..].to_vec())
}

/// Build the request path for a single-file torrent from a web seed.
/// BEP 19: if the seed URL ends with '/', it is a directory and the file
/// name is appended; otherwise the URL points directly at the file.
fn file_path_for(seed: &WebSeed, torrent: &Torrent) -> Result<String, String> {
    if torrent.files.len() != 1 {
        return Err("web-seed download of multi-file torrents not supported".into());
    }
    if seed.base_path.ends_with('/') {
        Ok(format!("{}{}", seed.base_path, torrent.files[0].path[0]))
    } else {
        Ok(seed.base_path.clone())
    }
}

/// Download all pieces using a pool of worker threads. Each worker pulls
/// the next piece index from a shared queue and fetches it from its
/// assigned web seed (round-robin), falling back to the other seeds on
/// failure. Pieces are handed to `on_piece` as they complete.
pub fn download_all(
    seeds: &[WebSeed],
    torrent: &Torrent,
    on_piece: impl Fn(usize, Vec<u8>) -> Result<(), String> + Send + Sync + 'static,
) -> Result<(), String> {
    let timeout = Duration::from_secs(30);
    let total = torrent.pieces.len();
    let num_workers = 8usize.min(seeds.len()).max(1);

    let next_index = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let completed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let failed = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let on_piece = std::sync::Arc::new(on_piece);
    let seeds = std::sync::Arc::new(seeds.to_vec());

    let mut handles = Vec::with_capacity(num_workers);
    for w in 0..num_workers {
        let seeds = std::sync::Arc::clone(&seeds);
        let torrent = torrent.clone();
        let next_index = std::sync::Arc::clone(&next_index);
        let completed = std::sync::Arc::clone(&completed);
        let failed = std::sync::Arc::clone(&failed);
        let on_piece = std::sync::Arc::clone(&on_piece);

        handles.push(std::thread::spawn(move || {
            // Each worker starts at a different seed and rotates through
            // all of them on failure.
            let seed_offset = w % seeds.len();
            loop {
                let idx = next_index.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if idx >= total {
                    break;
                }
                // Try seeds starting from our offset.
                let mut got: Option<Vec<u8>> = None;
                let mut last_err = String::new();
                for i in 0..seeds.len() {
                    let seed = &seeds[(seed_offset + i) % seeds.len()];
                    match fetch_piece_from(seed, &torrent, idx, timeout) {
                        Ok(data) => {
                            got = Some(data);
                            break;
                        }
                        Err(e) => last_err = e,
                    }
                }
                match got {
                    Some(data) => {
                        if let Err(e) = on_piece(idx, data) {
                            failed.lock().unwrap().push(e);
                        }
                        completed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    None => {
                        failed
                            .lock()
                            .unwrap()
                            .push(format!("piece {idx}: {last_err}"));
                    }
                }
            }
        }));
    }

    for h in handles {
        let _ = h.join();
    }

    let errs = failed.lock().unwrap().clone();
    if errs.is_empty() {
        Ok(())
    } else if completed.load(std::sync::atomic::Ordering::SeqCst) < total {
        Err(format!(
            "{} pieces failed; first error: {}",
            errs.len(),
            errs.first().cloned().unwrap_or_default()
        ))
    } else {
        Err(format!("{} write errors; first: {}", errs.len(), errs[0]))
    }
}

/// Fetch and verify a single piece from one specific seed.
fn fetch_piece_from(
    seed: &WebSeed,
    torrent: &Torrent,
    piece_index: usize,
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    let piece_len = torrent.piece_length;
    let start = piece_index as u64 * piece_len;
    let end_inclusive = (start + piece_len - 1).min(torrent.total_length - 1);
    let want_len = (end_inclusive - start + 1) as usize;

    let path = file_path_for(seed, torrent)?;
    let body = http_get_range(seed, &path, start, end_inclusive, timeout)?;
    if body.len() != want_len {
        return Err(format!(
            "short read from {} ({} of {} bytes)",
            seed.host_port,
            body.len(),
            want_len
        ));
    }
    let digest = crate::sha1::sha1(&body);
    if digest != torrent.pieces[piece_index] {
        return Err(format!("hash mismatch from {}", seed.host_port));
    }
    Ok(body)
}

/// Re-export for use by main: assemble blocks fetched from a web seed
/// through the same PieceAssembler used for peers.
pub fn assembler_for(torrent: &Torrent, piece_index: usize) -> PieceAssembler {
    let piece_len = if piece_index + 1 < torrent.pieces.len() {
        torrent.piece_length as usize
    } else {
        let rem = (torrent.total_length % torrent.piece_length) as usize;
        if rem == 0 {
            torrent.piece_length as usize
        } else {
            rem
        }
    };
    PieceAssembler::new(piece_index, piece_len, torrent.pieces[piece_index])
}
