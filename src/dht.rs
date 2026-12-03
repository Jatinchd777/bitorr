use crate::bencode::{BValue, parse_bencode};
use std::collections::{BTreeMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, ToSocketAddrs, UdpSocket};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const BOOTSTRAP_NODES: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
];

const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_WORKERS: usize = 8;
const MAX_QUERIES: usize = 64;
const MAX_PEERS: usize = 50;

static NEXT_TRANSACTION_ID: AtomicU16 = AtomicU16::new(0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DhtNode {
    id: [u8; 20],
    addr: SocketAddrV4,
}

struct DhtResponse {
    peers: Vec<SocketAddrV4>,
    nodes: Vec<DhtNode>,
}

/// Performs a one-shot BEP 5 lookup for peers serving `info_hash`.
///
/// This client only acts as a DHT client: it queries bootstrap nodes and then
/// walks towards the target, collecting peers. It does not maintain a routing
/// table or answer incoming DHT queries.
pub fn find_peers(info_hash: &[u8; 20]) -> Result<Vec<SocketAddrV4>, String> {
    let bootstrap = resolve_bootstrap();
    if bootstrap.is_empty() {
        return Err("could not resolve any DHT bootstrap nodes".into());
    }
    find_peers_with_bootstrap(info_hash, bootstrap)
}

fn find_peers_with_bootstrap(
    info_hash: &[u8; 20],
    bootstrap: Vec<SocketAddrV4>,
) -> Result<Vec<SocketAddrV4>, String> {
    let node_id = generate_node_id();
    let mut bootstrap_pending = bootstrap;
    let mut candidates: Vec<DhtNode> = Vec::new();
    let mut candidate_addrs: HashSet<SocketAddrV4> = HashSet::new();
    let mut queried: HashSet<SocketAddrV4> = HashSet::new();
    let mut peers = Vec::new();
    let mut peer_set = HashSet::new();
    let mut query_count = 0usize;

    loop {
        if peers.len() >= MAX_PEERS || query_count >= MAX_QUERIES {
            break;
        }

        let mut batch = Vec::with_capacity(MAX_WORKERS);
        while batch.len() < MAX_WORKERS && !bootstrap_pending.is_empty() {
            let addr = bootstrap_pending.pop().unwrap();
            if queried.insert(addr) {
                batch.push(addr);
            }
        }

        if batch.is_empty() {
            candidates.sort_by(|a, b| distance_cmp(&a.id, &b.id, info_hash));
            for node in &candidates {
                if batch.len() >= MAX_WORKERS {
                    break;
                }
                if queried.insert(node.addr) {
                    batch.push(node.addr);
                }
            }
        }

        if batch.is_empty() {
            break;
        }

        query_count += batch.len();
        for result in query_batch(&batch, &node_id, info_hash) {
            let Ok(response) = result else { continue };
            for peer in response.peers {
                if peer_set.insert(peer) {
                    peers.push(peer);
                }
            }
            for node in response.nodes {
                if !queried.contains(&node.addr) && candidate_addrs.insert(node.addr) {
                    candidates.push(node);
                }
            }
        }
    }

    if peers.is_empty() {
        Err("DHT lookup returned no peers".into())
    } else {
        Ok(peers)
    }
}

fn query_batch(
    addrs: &[SocketAddrV4],
    node_id: &[u8; 20],
    info_hash: &[u8; 20],
) -> Vec<Result<DhtResponse, String>> {
    std::thread::scope(|scope| {
        let handles: Vec<_> = addrs
            .iter()
            .copied()
            .map(|addr| scope.spawn(move || query_get_peers(addr, node_id, info_hash)))
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err("DHT query thread panicked".into()))
            })
            .collect()
    })
}

fn query_get_peers(
    addr: SocketAddrV4,
    node_id: &[u8; 20],
    info_hash: &[u8; 20],
) -> Result<DhtResponse, String> {
    let socket =
        UdpSocket::bind("0.0.0.0:0").map_err(|e| format!("failed binding DHT socket: {e}"))?;
    socket
        .connect(SocketAddr::from(addr))
        .map_err(|e| format!("failed connecting DHT socket to {addr}: {e}"))?;
    socket
        .set_read_timeout(Some(QUERY_TIMEOUT))
        .map_err(|e| format!("failed setting DHT timeout: {e}"))?;

    let transaction_id = next_transaction_id();
    let query = encode_get_peers(node_id, info_hash, &transaction_id);
    socket
        .send(&query)
        .map_err(|e| format!("failed sending DHT query to {addr}: {e}"))?;

    let mut buffer = [0u8; 65_536];
    loop {
        let len = socket
            .recv(&mut buffer)
            .map_err(|e| format!("DHT query to {addr} failed: {e}"))?;
        let parsed = match parse_bencode(&buffer[..len]) {
            Ok(parsed) => parsed,
            Err(_) => continue,
        };
        let BValue::Dict(dict) = parsed.value else {
            continue;
        };
        let Some(BValue::Bytes(response_tid)) = dict.get(b"t".as_slice()) else {
            continue;
        };
        if response_tid.as_slice() != &transaction_id[..] {
            continue;
        }
        let Some(BValue::Bytes(response_type)) = dict.get(b"y".as_slice()) else {
            continue;
        };
        if response_type == b"e" {
            return Err(format!("DHT node {addr} returned an error"));
        }
        if response_type != b"r" {
            continue;
        }
        let Some(BValue::Dict(response)) = dict.get(b"r".as_slice()) else {
            continue;
        };
        return parse_dht_response(response);
    }
}

fn encode_get_peers(node_id: &[u8; 20], info_hash: &[u8; 20], transaction_id: &[u8; 2]) -> Vec<u8> {
    let mut out = Vec::with_capacity(100);
    out.extend_from_slice(b"d1:ad2:id20:");
    out.extend_from_slice(node_id);
    out.extend_from_slice(b"9:info_hash20:");
    out.extend_from_slice(info_hash);
    out.extend_from_slice(b"e1:q9:get_peers1:t2:");
    out.extend_from_slice(transaction_id);
    out.extend_from_slice(b"1:y1:qe");
    out
}

fn parse_dht_response(response: &BTreeMap<Vec<u8>, BValue>) -> Result<DhtResponse, String> {
    let mut peers = Vec::new();
    if let Some(BValue::List(values)) = response.get(b"values".as_slice()) {
        for value in values {
            if let BValue::Bytes(bytes) = value {
                if let Some(peer) = parse_compact_peer(bytes) {
                    peers.push(peer);
                }
            }
        }
    }

    let mut nodes = Vec::new();
    if let Some(BValue::Bytes(bytes)) = response.get(b"nodes".as_slice()) {
        nodes = parse_compact_nodes(bytes);
    }

    Ok(DhtResponse { peers, nodes })
}

fn parse_compact_peer(bytes: &[u8]) -> Option<SocketAddrV4> {
    if bytes.len() != 6 {
        return None;
    }
    let ip = Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
    let port = u16::from_be_bytes([bytes[4], bytes[5]]);
    if port == 0 {
        return None;
    }
    Some(SocketAddrV4::new(ip, port))
}

fn parse_compact_nodes(bytes: &[u8]) -> Vec<DhtNode> {
    bytes
        .chunks_exact(26)
        .filter_map(|chunk| {
            let mut id = [0u8; 20];
            id.copy_from_slice(&chunk[..20]);
            let ip = Ipv4Addr::new(chunk[20], chunk[21], chunk[22], chunk[23]);
            let port = u16::from_be_bytes([chunk[24], chunk[25]]);
            if port == 0 {
                return None;
            }
            Some(DhtNode {
                id,
                addr: SocketAddrV4::new(ip, port),
            })
        })
        .collect()
}

fn distance_cmp(a: &[u8; 20], b: &[u8; 20], target: &[u8; 20]) -> std::cmp::Ordering {
    for index in 0..20 {
        let a_distance = a[index] ^ target[index];
        let b_distance = b[index] ^ target[index];
        match a_distance.cmp(&b_distance) {
            std::cmp::Ordering::Equal => {}
            ordering => return ordering,
        }
    }
    std::cmp::Ordering::Equal
}

fn resolve_bootstrap() -> Vec<SocketAddrV4> {
    let mut addrs = Vec::new();
    for host in BOOTSTRAP_NODES {
        let Ok(resolved) = host.to_socket_addrs() else {
            continue;
        };
        for addr in resolved {
            if let SocketAddr::V4(addr) = addr {
                if !addrs.contains(&addr) {
                    addrs.push(addr);
                }
            }
        }
    }
    addrs
}

fn next_transaction_id() -> [u8; 2] {
    NEXT_TRANSACTION_ID
        .fetch_add(1, Ordering::Relaxed)
        .to_be_bytes()
}

fn generate_node_id() -> [u8; 20] {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let pid = u128::from(std::process::id());
    let mut state = nanos ^ (pid << 64) ^ 0x9e3779b97f4a7c15;
    let mut id = [0u8; 20];
    for byte in &mut id {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let value = state.wrapping_mul(0x2545F4914F6CDD1D);
        *byte = (value & 0xff) as u8;
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_get_peers_query() {
        let node_id = [1u8; 20];
        let info_hash = [2u8; 20];
        let transaction_id = [0x12, 0x34];
        let query = encode_get_peers(&node_id, &info_hash, &transaction_id);

        let BValue::Dict(dict) = parse_bencode(&query).unwrap().value else {
            panic!("query was not a dict");
        };
        assert_eq!(
            dict.get(b"y".as_slice()),
            Some(&BValue::Bytes(b"q".to_vec()))
        );
        assert_eq!(
            dict.get(b"q".as_slice()),
            Some(&BValue::Bytes(b"get_peers".to_vec()))
        );
        let Some(BValue::Dict(args)) = dict.get(b"a".as_slice()) else {
            panic!("query args were not a dict");
        };
        assert_eq!(
            args.get(b"id".as_slice()),
            Some(&BValue::Bytes(node_id.to_vec()))
        );
        assert_eq!(
            args.get(b"info_hash".as_slice()),
            Some(&BValue::Bytes(info_hash.to_vec()))
        );
    }

    #[test]
    fn parses_compact_nodes_and_peers() {
        let mut encoded_nodes = Vec::new();
        encoded_nodes.extend_from_slice(&[9u8; 20]);
        encoded_nodes.extend_from_slice(&[127, 0, 0, 1]);
        encoded_nodes.extend_from_slice(&6881u16.to_be_bytes());

        let nodes = parse_compact_nodes(&encoded_nodes);
        assert_eq!(nodes.len(), 1);
        assert_eq!(
            nodes[0].addr,
            SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 6881)
        );

        let peer = parse_compact_peer(&[127, 0, 0, 1, 0x1a, 0xe1]).unwrap();
        assert_eq!(peer, SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 6881));
    }

    #[test]
    fn queries_a_local_dht_node() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        let server_addr = match server.local_addr().unwrap() {
            SocketAddr::V4(addr) => addr,
            _ => panic!("expected an IPv4 test socket"),
        };

        let handle = std::thread::spawn(move || {
            let mut buffer = [0u8; 4096];
            let (len, from) = server.recv_from(&mut buffer).unwrap();
            let BValue::Dict(dict) = parse_bencode(&buffer[..len]).unwrap().value else {
                panic!("query was not a dict");
            };
            let Some(BValue::Bytes(transaction_id)) = dict.get(b"t".as_slice()) else {
                panic!("query had no transaction id");
            };

            let mut response = Vec::new();
            response.extend_from_slice(b"d1:rd2:id20:");
            response.extend_from_slice(&[7u8; 20]);
            response.extend_from_slice(b"6:valuesl6:");
            response.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe1]);
            response.extend_from_slice(b"ee1:t2:");
            response.extend_from_slice(transaction_id);
            response.extend_from_slice(b"1:y1:re");
            server.send_to(&response, from).unwrap();
        });

        let peers = find_peers_with_bootstrap(&[3u8; 20], vec![server_addr]).unwrap();
        handle.join().unwrap();
        assert_eq!(
            peers,
            vec![SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 6881)]
        );
    }
}
