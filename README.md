<p align="center">
  <strong>BitTorrent, from scratch.</strong><br>
  A small, dependency-free BitTorrent client in Rust.<br>
  Give it a <code>.torrent</code> file or a magnet link — it finds peers, verifies every piece, and writes the files.
</p>

<p align="center">
  <a href="https://www.rust-lang.org/"><img alt="Rust 2024" src="https://img.shields.io/badge/rust-2024-000000?style=flat-square&amp;logo=rust&amp;logoColor=white" /></a>
  <img alt="Zero dependencies" src="https://img.shields.io/badge/dependencies-0-0f766e?style=flat-square" />
  <img alt="BEP 3, 5, 9, 15, and 19" src="https://img.shields.io/badge/protocol-BEP%203%20%C2%B7%205%20%C2%B7%209%20%C2%B7%2015%20%C2%B7%2019-6d28d9?style=flat-square" />
</p>

---

## What it is

`bitorr` is a BitTorrent client written from scratch in Rust — no async runtime, no HTTP library, no crypto crate, no third-party dependencies at all. Bencoding, SHA-1, tracker announces, DHT lookups, the peer wire protocol, and BEP 9 metadata exchange are implemented directly against `std`.

Point it at a torrent or magnet link and it will:

- discover peers over HTTP trackers, magnet tracker hints (HTTP or UDP), or the DHT;
- fetch the info dictionary from peers when starting from a magnet link;
- pipeline 16 KiB blocks across a configurable number of peer connections (16 by default);
- SHA-1 verify each piece before writing it; and
- fall back to HTTP web seeds when a torrent has `url-list` and the tracker returns no peers.

It is intentionally small: **under 3,000 lines of Rust**, zero crates, and a codebase you can read end to end.

## Features

| Capability | Details |
| :--- | :--- |
| **`.torrent` files** | Bencode parser with byte-span tracking for exact info-hash calculation; single- and multi-file layouts. |
| **Magnet links** | Hex and base32 infohashes, tracker hints, and DHT fallback for trackerless magnets. |
| **Trackers** | HTTP announces for torrent files, plus HTTP/UDP tracker announces when resolving magnets; compact peer lists. |
| **DHT** | One-shot BEP 5 `get_peers` walk over bootstrap nodes; no routing table required. |
| **Metadata exchange** | BEP 9 `ut_metadata` over BEP 10, with SHA-1 validation of the fetched info dictionary. |
| **Peer wire protocol** | Handshake, bitfield, choke/unchoke, keep-alive, and pipelined block requests. |
| **Peer concurrency** | `--max-peers <N>` controls concurrent peer connections from 1 to 255 (default 16). |
| **Web seeds** | BEP 19 HTTP range fallback when a torrent has `url-list` and no tracker peers are returned. |
| **Piece verification** | Every piece is SHA-1 checked; corrupt pieces are discarded and re-fetched. |
| **Multi-file output** | Global torrent offsets are mapped across files, including pieces that cross boundaries. |
| **Zero dependencies** | SHA-1, bencode, HTTP, DHT, and the wire protocol are all implemented in-tree. |

## Quick start

**Requires Rust 1.85+** (edition 2024).

```bash
git clone https://github.com/Jatinchd777/bitorr.git
cd bitorr
cargo build --release
```

The binary is at `target/release/bitorr`. To install it into your Cargo bin directory:

```bash
cargo install --path .
```

### Usage

```text
bitorr [--max-peers <N>] <path/to/file.torrent|magnet-url> [output_dir]
```

`output_dir` defaults to `./downloads`. `--max-peers` sets how many peers the
client connects to at once; it accepts 1–255 and defaults to 16.

The examples assume `bitorr` is on your `PATH`; otherwise run `./target/release/bitorr`.

```bash
# From a .torrent file
bitorr debian.torrent

# Pick an output directory
bitorr debian.torrent ~/Downloads

# Use up to 64 peers at once
bitorr --max-peers 64 debian.torrent ~/Downloads

# From a magnet link (quote it — it contains & and %)
bitorr 'magnet:?xt=urn:btih:...&tr=udp%3A%2F%2Ftracker.example%3A6969%2Fannounce'
```

A run looks like this:

```text
Name: <torrent name>
InfoHash: <40-character hex hash>
Pieces: <count> (<piece length> bytes each)
Total: <bytes> bytes
Tracker returned <n> peers
Progress: <done>/<total> pieces (active workers: <n>)
...
Download complete!
```

Single-file torrents land at `<output_dir>/<name>`; multi-file torrents are written under `<output_dir>/<name>/...`.

## How it works

```mermaid
flowchart LR
    A[".torrent / magnet"] --> B["Metainfo<br/>bencode + SHA-1"]
    B --> C["Trackers<br/>HTTP · UDP hints"]
    B --> D["DHT<br/>BEP 5 get_peers<br/>(magnet)"]
    C --> E["Peer pool<br/>up to --max-peers workers"]
    D --> E
    E --> F["Block scheduler<br/>8 requests per peer"]
    F --> G["Piece assembler<br/>SHA-1 verify"]
    G --> H[("Disk writer<br/>multi-file aware")]
    C -. "no peers + url-list" .-> W["Web seeds<br/>BEP 19"]
    W --> G
```

1. **Metainfo.** The `.torrent` is parsed into a `Torrent`: piece hashes, piece length, files, and the exact byte span of the `info` dictionary so the info-hash matches what trackers expect. Magnets skip straight to discovery.
2. **Discovery.** For a torrent file, the client announces to its HTTP tracker. For a magnet, it tries each HTTP or UDP tracker hint in order; if none work, it performs a BEP 5 `get_peers` lookup through the DHT bootstrap nodes.
3. **Metadata (magnet only).** Peers are asked for the info dictionary over BEP 9 `ut_metadata`. The response is SHA-1 checked against the magnet's info-hash before it is trusted.
4. **Scheduling.** Up to `--max-peers` workers connect to peers (16 by default). A shared scheduler hands out 16 KiB blocks, finishes in-progress pieces first, and returns blocks that time out after 10 seconds to the pool.
5. **Verification and write.** Each completed piece is SHA-1 checked. Good pieces go to a dedicated writer thread that maps global offsets onto one or more files; bad pieces are reset and fetched again.

### Design notes

- **`std` only.** No async runtime, no HTTP client, no crypto crate, no `unsafe`. The dependency tree is just the Rust standard library.
- **One shared scheduler.** Workers claim blocks from a mutex-protected pool instead of owning pieces. In-progress pieces finish first, and blocks unfulfilled after 10 seconds go back to the pool.
- **Verify before write.** A piece is hashed only after every block arrives. On a mismatch the assembler resets and the piece is retried; only verified bytes reach disk.
- **Churn is normal.** Choked peers release their in-flight blocks, idle connections time out after 30 seconds, and clean disconnects simply move a worker to the next peer.
- **Multi-file aware.** The writer maps the torrent's global byte offsets onto files, so pieces that span file boundaries are written correctly.

## Protocol support

| BEP | Area | Notes |
| :-- | :--- | :---- |
| 3 | Core peer protocol + HTTP trackers | Handshake, bitfield, choke/unchoke, request/piece |
| 5 | DHT | One-shot `get_peers`; client-side only, used for magnets |
| 9 | Metadata exchange | `ut_metadata` over BEP 10 |
| 10 | Extension protocol | Used to negotiate BEP 9 |
| 15 | UDP trackers | Used for magnet tracker hints |
| 19 | Web seeds | HTTP range requests, single-file torrents |
| 23 | Compact tracker peers | `compact=1` responses |

Protocol details follow the [BEP specifications](https://www.bittorrent.org/beps/bep_0000.html).

## Scope

`bitorr` is deliberately a downloader, not a full BitTorrent daemon.

| Works today | Not yet |
| :--- | :--- |
| `.torrent` and magnet downloads | Seeding or accepting incoming connections |
| HTTP trackers for torrent files | UDP announces for torrent files |
| DHT peer discovery for magnets | DHT `announce_peer` and a routing table |
| BEP 9 metadata exchange | PEX, Fast extension, uTP, MSE/PE |
| HTTP web seeds (single-file) | HTTPS web seeds (no TLS) |
| SHA-1 piece verification | Resume from partial downloads |
| Multi-file output | Multi-file web seeds |
| IPv4 networking | IPv6 and BitTorrent v2 |

Private torrents (BEP 27) are not treated specially. Tracker responses are used once per run; the returned interval is not used for re-announcing.

## Project layout

```text
src/
├── main.rs       CLI, shared state, peer pool, block scheduler
├── bencode.rs    Bencode parser with byte spans
├── metainfo.rs   .torrent → Torrent, info-hash, file map
├── magnet.rs     Magnet parsing + metadata resolution
├── dht.rs        BEP 5 get_peers lookup
├── tracker.rs    HTTP + UDP tracker announces
├── peer.rs       Peer wire protocol + BEP 9 metadata fetch
├── storage.rs    Piece assembly, SHA-1 check, multi-file writes
├── webseed.rs    BEP 19 HTTP range downloader
└── sha1.rs       SHA-1 from scratch
```

`testdata/` holds a small torrent fixture for local experiments.

## Testing

```bash
cargo test
```

The current suite has 19 unit tests covering SHA-1 FIPS vectors, magnet parsing (hex, base32, tracker hints, trackerless links), CLI argument parsing, DHT wire format and a local UDP round trip, UDP tracker responses, and peer error classification.

## Contributing

This is a learning-sized codebase and the protocol surface is intentionally readable. Issues and pull requests are welcome. If you add a protocol feature, include a wire-level unit test with it.

New to the code? Read the core path in this order: `bencode.rs` → `metainfo.rs` → `tracker.rs` → `peer.rs` → `storage.rs` → `main.rs`. The alternate paths live in `magnet.rs`, `dht.rs`, and `webseed.rs`.

`bitorr` is a protocol implementation, not a content source. Use it responsibly.

---

<p align="center">
  <sub>Built with Rust. Zero crates.</sub>
</p>
