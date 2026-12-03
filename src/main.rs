mod bencode;
mod dht;
mod magnet;
mod metainfo;
mod peer;
mod sha1;
mod storage;
mod tracker;
mod webseed;

use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::fs;
use std::net::{SocketAddr, SocketAddrV4};
use std::process;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use crate::bencode::find_dict_value_span;
use crate::metainfo::Torrent;
use crate::peer::{BLOCK_SIZE, PeerConn, PeerMessage, PeerReadError};
use crate::sha1::hex_encode;
use crate::storage::{DiskWriter, PieceAssembler};
use crate::tracker::{announce_http, generate_peer_id};

const MAX_PIPELINE: usize = 8;
const BLOCK_TIMEOUT: Duration = Duration::from_secs(10);
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PEER_READ_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq, Eq)]
enum BlockSlot {
    Free,
    Requested(Instant),
    Done,
}

struct SharedState {
    have_piece: Vec<bool>,
    piece_blocks: HashMap<usize, Vec<BlockSlot>>,
    assemblers: HashMap<usize, PieceAssembler>,
}

impl SharedState {
    fn new(torrent: &Torrent) -> Self {
        Self {
            have_piece: vec![false; torrent.pieces.len()],
            piece_blocks: HashMap::new(),
            assemblers: HashMap::new(),
        }
    }

    fn all_done(&self) -> bool {
        self.have_piece.iter().all(|&h| h)
    }

    fn completed_count(&self) -> usize {
        self.have_piece.iter().filter(|&&h| h).count()
    }

    fn piece_len(torrent: &Torrent, idx: usize) -> usize {
        let last = torrent.pieces.len() - 1;
        if idx < last {
            torrent.piece_length as usize
        } else {
            let rem = torrent.total_length % torrent.piece_length;
            if rem == 0 {
                torrent.piece_length as usize
            } else {
                rem as usize
            }
        }
    }

    fn claim_requests(
        &mut self,
        torrent: &Torrent,
        peer: &PeerConn,
        max_reqs: usize,
    ) -> Vec<(u32, u32, u32)> {
        if max_reqs == 0 {
            return Vec::new();
        }

        let now = Instant::now();
        let block_sz = BLOCK_SIZE as usize;
        let mut out = Vec::with_capacity(max_reqs);

        // 1. Finish or reclaim timed-out blocks on pieces already in progress
        for (&p_idx, slots) in self.piece_blocks.iter_mut() {
            if self.have_piece[p_idx] || !peer.has_piece(p_idx) {
                continue;
            }

            let p_len = SharedState::piece_len(torrent, p_idx);
            for (b_idx, slot) in slots.iter_mut().enumerate() {
                if out.len() >= max_reqs {
                    return out;
                }
                let take = match *slot {
                    BlockSlot::Free => true,
                    BlockSlot::Requested(t) if now.duration_since(t) > BLOCK_TIMEOUT => true,
                    _ => false,
                };
                if take {
                    let begin = b_idx * block_sz;
                    let len = (p_len - begin).min(block_sz);
                    *slot = BlockSlot::Requested(now);
                    out.push((p_idx as u32, begin as u32, len as u32));
                }
            }
        }

        // 2. Claim blocks from new pieces this peer has
        for p_idx in 0..torrent.pieces.len() {
            if out.len() >= max_reqs {
                break;
            }
            if self.have_piece[p_idx]
                || self.piece_blocks.contains_key(&p_idx)
                || !peer.has_piece(p_idx)
            {
                continue;
            }

            let p_len = SharedState::piece_len(torrent, p_idx);
            let num_blocks = p_len.div_ceil(block_sz);
            let mut slots = vec![BlockSlot::Free; num_blocks];

            self.assemblers.insert(
                p_idx,
                PieceAssembler::new(p_idx, p_len, torrent.pieces[p_idx]),
            );

            for (b_idx, slot) in slots.iter_mut().enumerate() {
                if out.len() >= max_reqs {
                    break;
                }
                let begin = b_idx * block_sz;
                let len = (p_len - begin).min(block_sz);
                *slot = BlockSlot::Requested(now);
                out.push((p_idx as u32, begin as u32, len as u32));
            }
            self.piece_blocks.insert(p_idx, slots);
        }

        out
    }

    fn release_blocks(&mut self, blocks: &HashSet<(usize, usize)>) {
        for &(p_idx, b_idx) in blocks {
            if self.have_piece[p_idx] {
                continue;
            }

            if let Some(slots) = self.piece_blocks.get_mut(&p_idx) {
                if let Some(slot @ BlockSlot::Requested(_)) = slots.get_mut(b_idx) {
                    *slot = BlockSlot::Free;
                }
            }
        }
    }
}
struct VerifiedPiece {
    index: usize,
    data: Vec<u8>,
}

/// Ensures any in-flight blocks held by a worker are freed if the thread returns or errors early.
struct InFlightGuard {
    state: Arc<Mutex<SharedState>>,
    blocks: HashSet<(usize, usize)>,
}

impl InFlightGuard {
    fn new(state: Arc<Mutex<SharedState>>) -> Self {
        Self {
            state,
            blocks: HashSet::new(),
        }
    }

    fn insert(&mut self, piece: usize, block: usize) {
        self.blocks.insert((piece, block));
    }

    fn remove(&mut self, piece: usize, block: usize) {
        self.blocks.remove(&(piece, block));
    }

    fn len(&self) -> usize {
        self.blocks.len()
    }

    fn release_all(&mut self) {
        if !self.blocks.is_empty() {
            if let Ok(mut s) = self.state.lock() {
                s.release_blocks(&self.blocks);
            }
            self.blocks.clear();
        }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.release_all();
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!(
            "Usage: {} <path/to/file.torrent|magnet-url> [output_dir]",
            args[0]
        );
        process::exit(1);
    }

    let torrent_path = &args[1];
    let out_dir = args.get(2).map(String::as_str).unwrap_or("./downloads");

    if let Err(err) = run_client(torrent_path, out_dir) {
        eprintln!("Error: {err}");
        process::exit(1);
    }
}

fn run_client(input: &str, out_dir: &str) -> Result<(), String> {
    let peer_id = generate_peer_id();
    let (torrent, magnet_peers) = if input.starts_with("magnet:") {
        let magnet = crate::magnet::MagnetLink::parse(input)?;
        println!(
            "Resolving magnet metadata for {}",
            hex_encode(&magnet.info_hash)
        );
        let resolved = crate::magnet::resolve(&magnet, &peer_id)?;
        (resolved.torrent, Some(resolved.peers))
    } else {
        let raw = fs::read(input).map_err(|e| format!("read torrent failed: {e}"))?;
        let info_span = find_dict_value_span(&raw, b"info")?;
        (Torrent::from_bytes(&raw, info_span)?, None)
    };

    println!(
        "Name: {}\nInfoHash: {}\nPieces: {} ({} bytes each)\nTotal: {} bytes",
        torrent.name,
        hex_encode(&torrent.info_hash),
        torrent.pieces.len(),
        torrent.piece_length,
        torrent.total_length,
    );

    let tracker_res = if let Some(peers) = magnet_peers {
        println!("Magnet resolution returned {} peers", peers.len());
        crate::tracker::TrackerResponse { interval: 0, peers }
    } else {
        match announce_http(&torrent, &peer_id, 6881) {
            Ok(res) => {
                println!("Tracker returned {} peers", res.peers.len());
                res
            }
            Err(e) => {
                println!("Tracker announce failed: {e}");
                crate::tracker::TrackerResponse {
                    interval: 0,
                    peers: Vec::new(),
                }
            }
        }
    };

    if tracker_res.peers.is_empty() {
        // Web-seed fallback (BEP 19): download directly over HTTP from the
        // torrent's `url-list` when no tracker peers are available.
        let seeds: Vec<crate::webseed::WebSeed> = torrent
            .url_list
            .iter()
            .filter_map(|u| crate::webseed::WebSeed::from_url(u))
            .collect();
        println!(
            "No peers available; trying web seeds ({} usable HTTP seeds of {} listed)",
            seeds.len(),
            torrent.url_list.len()
        );
        if seeds.is_empty() {
            return Err(
                "no peers returned by tracker and no usable http:// web seeds in url-list".into(),
            );
        }

        let disk = std::sync::Arc::new(std::sync::Mutex::new(DiskWriter::new(&torrent, out_dir)?));
        let piece_len = torrent.piece_length;
        let total_pieces = torrent.pieces.len();
        let done = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let result = crate::webseed::download_all(&seeds, &torrent, move |idx, data| {
            let mut disk = disk.lock().unwrap();
            disk.write_piece(idx, piece_len, &data)?;
            drop(disk);
            let n = done.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if n.is_multiple_of(50) || n == total_pieces {
                println!("Progress: {n}/{total_pieces} pieces");
            }
            Ok(())
        });
        match result {
            Ok(()) => {
                println!("Download complete!");
                return Ok(());
            }
            Err(e) => return Err(format!("web-seed download failed: {e}")),
        }
    }

    let mut disk = DiskWriter::new(&torrent, out_dir)?;
    let piece_len = torrent.piece_length;
    let (tx, rx) = mpsc::channel::<VerifiedPiece>();

    let writer_handle = thread::spawn(move || {
        for vp in rx {
            if let Err(e) = disk.write_piece(vp.index, piece_len, &vp.data) {
                eprintln!("disk write error on piece {}: {e}", vp.index);
            }
        }
    });

    let total_pieces = torrent.pieces.len();
    let state = Arc::new(Mutex::new(SharedState::new(&torrent)));
    let peer_queue = Arc::new(Mutex::new(VecDeque::from(tracker_res.peers)));
    let torrent_arc = Arc::new(torrent);

    let num_workers = 16usize.min(peer_queue.lock().unwrap().len()).max(1);
    let active_workers = Arc::new(AtomicUsize::new(num_workers));
    let mut workers = Vec::with_capacity(num_workers);

    for w_id in 0..num_workers {
        let state = Arc::clone(&state);
        let peer_queue = Arc::clone(&peer_queue);
        let torrent = Arc::clone(&torrent_arc);
        let active_workers = Arc::clone(&active_workers);
        let tx = tx.clone();

        workers.push(thread::spawn(move || {
            loop {
                if state.lock().unwrap().all_done() {
                    break;
                }
                let addr: Option<SocketAddrV4> = {
                    let mut q = peer_queue.lock().unwrap();
                    q.pop_front()
                };
                let Some(addr) = addr else {
                    break;
                };

                if let Err(err) = handle_peer(
                    w_id,
                    addr.into(),
                    &torrent,
                    &peer_id,
                    Arc::clone(&state),
                    tx.clone(),
                ) {
                    eprintln!("[w{w_id}] {addr}: {err}");
                }
            }
            active_workers.fetch_sub(1, Ordering::SeqCst);
        }));
    }

    drop(tx);

    let result = loop {
        thread::sleep(Duration::from_secs(2));
        let (done, finished) = {
            let s = state.lock().unwrap();
            (s.completed_count(), s.all_done())
        };
        let alive = active_workers.load(Ordering::SeqCst);
        println!("Progress: {done}/{total_pieces} pieces (active workers: {alive})");

        if finished {
            break Ok(());
        }
        if alive == 0 {
            break Err(format!(
                "all peer connections exhausted at {done}/{total_pieces} pieces"
            ));
        }
    };

    for h in workers {
        let _ = h.join();
    }
    let _ = writer_handle.join();

    result?;
    println!("Download complete!");
    Ok(())
}

fn handle_peer(
    w_id: usize,
    addr: SocketAddr,
    torrent: &Torrent,
    peer_id: &[u8; 20],
    state: Arc<Mutex<SharedState>>,
    tx: mpsc::Sender<VerifiedPiece>,
) -> Result<(), String> {
    let mut conn = PeerConn::connect_and_handshake(
        addr,
        &torrent.info_hash,
        peer_id,
        torrent.pieces.len(),
        PEER_CONNECT_TIMEOUT,
    )?;
    // A peer may legitimately be quiet for a while (keep-alives are sent every
    // two minutes), so don't tear it down just because the handshake timeout
    // is short.
    conn.set_read_timeout(PEER_READ_TIMEOUT)?;

    conn.send_interested()?;
    let mut inflight = InFlightGuard::new(Arc::clone(&state));

    loop {
        if state.lock().unwrap().all_done() {
            return Ok(());
        }

        if !conn.peer_choking && inflight.len() < MAX_PIPELINE {
            let needed = MAX_PIPELINE - inflight.len();
            let reqs = {
                let mut s = state.lock().unwrap();
                s.claim_requests(torrent, &conn, needed)
            };
            for (idx, begin, len) in reqs {
                conn.send_request(idx, begin, len)?;
                inflight.insert(idx as usize, (begin / BLOCK_SIZE) as usize);
            }
        }

        match conn.read_message_classified() {
            Ok(PeerMessage::Piece { index, begin, data }) => {
                let p_idx = index as usize;
                let block_idx = (begin / BLOCK_SIZE) as usize;
                inflight.remove(p_idx, block_idx);

                let verified_opt = {
                    let mut s = state.lock().unwrap();
                    if s.have_piece[p_idx] {
                        None
                    } else {
                        if let Some(slots) = s.piece_blocks.get_mut(&p_idx) {
                            if let Some(slot) = slots.get_mut(block_idx) {
                                *slot = BlockSlot::Done;
                            }
                        }
                        if let Some(asm) = s.assemblers.get_mut(&p_idx) {
                            match asm.push_block(begin as usize, &data) {
                                Ok(Some(full_piece)) => {
                                    s.have_piece[p_idx] = true;
                                    s.assemblers.remove(&p_idx);
                                    s.piece_blocks.remove(&p_idx);
                                    Some(full_piece)
                                }
                                Ok(None) => None,
                                Err(e) => {
                                    eprintln!("[w{w_id}] {e}");
                                    if let Some(slots) = s.piece_blocks.get_mut(&p_idx) {
                                        slots.fill(BlockSlot::Free);
                                    }
                                    None
                                }
                            }
                        } else {
                            None
                        }
                    }
                };

                if let Some(full_piece) = verified_opt {
                    let _ = tx.send(VerifiedPiece {
                        index: p_idx,
                        data: full_piece,
                    });
                }
            }
            Ok(PeerMessage::Choke) => {
                inflight.release_all();
            }
            Ok(PeerMessage::Unchoke)
            | Ok(PeerMessage::KeepAlive)
            | Ok(PeerMessage::Have(_))
            | Ok(PeerMessage::Bitfield(_)) => {}
            Ok(_) => {}
            // An idle read timeout or a clean disconnect is not a source
            // failure: quietly move on to the next peer.
            Err(PeerReadError::Timeout | PeerReadError::Disconnected) => return Ok(()),
            Err(PeerReadError::Other(e)) => return Err(e),
        }
    }
}
