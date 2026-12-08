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

const DEFAULT_MAX_PEERS: u8 = 16;
const MAX_PIPELINE: usize = 8;
const BLOCK_TIMEOUT: Duration = Duration::from_secs(10);
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PEER_READ_TIMEOUT: Duration = Duration::from_secs(30);

struct CliArgs {
    input: String,
    out_dir: String,
    max_peers: u8,
}

enum Invocation {
    Run(CliArgs),
    Help,
}

fn usage(program: &str) -> String {
    format!(
        "Usage: {program} [--max-peers <N>] <path/to/file.torrent|magnet-url> [output_dir]\n\
         \n\
         Arguments:\n\
         \x20 <path/to/file.torrent|magnet-url>  Torrent file or magnet URL to download\n\
         \x20 [output_dir]                       Output directory (default: ./downloads)\n\
         \n\
         Options:\n\
         \x20 --max-peers <N>  Maximum number of peers to connect to at once (1-255, default: {DEFAULT_MAX_PEERS})\n\
         \x20 -h, --help       Show this help"
    )
}

fn parse_max_peers(value: &str) -> Result<u8, String> {
    let peers = value.parse::<u8>().map_err(|_| {
        format!("invalid --max-peers value '{value}': expected an integer between 1 and 255")
    })?;
    if peers == 0 {
        return Err("--max-peers must be at least 1".into());
    }
    Ok(peers)
}

fn parse_args(args: &[String]) -> Result<Invocation, String> {
    let mut positionals = Vec::new();
    let mut max_peers = DEFAULT_MAX_PEERS;
    let mut iter = args.iter().skip(1);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(Invocation::Help),
            "--max-peers" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--max-peers requires a value".to_string())?;
                max_peers = parse_max_peers(value)?;
            }
            _ if arg.starts_with("--max-peers=") => {
                max_peers = parse_max_peers(&arg["--max-peers=".len()..])?;
            }
            _ if arg.starts_with('-') => {
                return Err(format!("unknown option: {arg}"));
            }
            _ => {
                if positionals.len() >= 2 {
                    return Err(format!("unexpected argument: {arg}"));
                }
                positionals.push(arg.as_str());
            }
        }
    }

    let input = positionals
        .first()
        .ok_or_else(|| "missing torrent path or magnet URL".to_string())?;
    let out_dir = positionals.get(1).copied().unwrap_or("./downloads");

    Ok(Invocation::Run(CliArgs {
        input: (*input).to_string(),
        out_dir: out_dir.to_string(),
        max_peers,
    }))
}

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
    let program = &args[0];
    let cli = match parse_args(&args) {
        Ok(Invocation::Help) => {
            println!("{}", usage(program));
            return;
        }
        Ok(Invocation::Run(cli)) => cli,
        Err(err) => {
            eprintln!("Error: {err}\n\n{}", usage(program));
            process::exit(1);
        }
    };

    if let Err(err) = run_client(&cli.input, &cli.out_dir, cli.max_peers) {
        eprintln!("Error: {err}");
        process::exit(1);
    }
}

fn run_client(input: &str, out_dir: &str, max_peers: u8) -> Result<(), String> {
    let peer_id = generate_peer_id();
    let (torrent, magnet_peers) = if input.starts_with("magnet:") {
        let magnet = crate::magnet::MagnetLink::parse(input)?;
        println!(
            "Resolving magnet metadata for {}",
            hex_encode(&magnet.info_hash)
        );
        let resolved = crate::magnet::resolve(&magnet, &peer_id, usize::from(max_peers))?;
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

    let num_workers = usize::from(max_peers).min(peer_queue.lock().unwrap().len());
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

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    fn run_args(values: &[&str]) -> CliArgs {
        match parse_args(&args(values)).unwrap() {
            Invocation::Run(cli) => cli,
            Invocation::Help => panic!("expected a run invocation"),
        }
    }

    #[test]
    fn parses_default_arguments() {
        let cli = run_args(&["bitorr", "file.torrent"]);

        assert_eq!(cli.input, "file.torrent");
        assert_eq!(cli.out_dir, "./downloads");
        assert_eq!(cli.max_peers, DEFAULT_MAX_PEERS);
    }

    #[test]
    fn parses_max_peers_in_any_position() {
        let before = run_args(&["bitorr", "--max-peers", "64", "file.torrent", "out"]);
        assert_eq!(before.max_peers, 64);
        assert_eq!(before.input, "file.torrent");
        assert_eq!(before.out_dir, "out");

        let after = run_args(&["bitorr", "file.torrent", "out", "--max-peers=255"]);
        assert_eq!(after.max_peers, 255);
        assert_eq!(after.input, "file.torrent");
        assert_eq!(after.out_dir, "out");
    }

    #[test]
    fn rejects_invalid_max_peers() {
        for value in ["0", "256", "-1", "plenty"] {
            assert!(
                parse_args(&args(&["bitorr", "--max-peers", value, "file.torrent"])).is_err(),
                "accepted invalid --max-peers value {value}"
            );
        }

        assert!(parse_args(&args(&["bitorr", "--max-peers"])).is_err());
        assert!(parse_args(&args(&["bitorr", "--max-peers=", "file.torrent"])).is_err());
    }

    #[test]
    fn recognizes_help() {
        assert!(matches!(
            parse_args(&args(&["bitorr", "--help"])).unwrap(),
            Invocation::Help
        ));
        assert!(matches!(
            parse_args(&args(&["bitorr", "-h"])).unwrap(),
            Invocation::Help
        ));
    }

    #[test]
    fn rejects_unknown_options_and_extra_arguments() {
        assert!(parse_args(&args(&["bitorr", "--bogus", "file.torrent"])).is_err());
        assert!(parse_args(&args(&["bitorr"])).is_err());
        assert!(parse_args(&args(&["bitorr", "file.torrent", "out", "extra"])).is_err());
    }
}
