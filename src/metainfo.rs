use crate::bencode::{BValue, parse_bencode};
use crate::sha1::sha1;
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct FileEntry {
    pub path: Vec<String>,
    pub length: u64,
}

#[derive(Debug, Clone)]
pub struct Torrent {
    pub announce: String,
    pub url_list: Vec<String>,
    pub info_hash: [u8; 20],
    pub piece_length: u64,
    pub pieces: Vec<[u8; 20]>,
    pub name: String,
    pub files: Vec<FileEntry>,
    pub total_length: u64,
}

fn extract_first_announce_list(dict: &BTreeMap<Vec<u8>, BValue>) -> Option<String> {
    let BValue::List(tiers) = dict.get(b"announce-list".as_slice())? else {
        return None;
    };
    for tier in tiers {
        let BValue::List(urls) = tier else {
            continue;
        };
        for url_val in urls {
            if let BValue::Bytes(raw_url) = url_val {
                if let Ok(s) = std::str::from_utf8(raw_url) {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        return Some(trimmed.to_string());
                    }
                }
            }
        }
    }
    None
}

impl Torrent {
    pub fn from_bytes(raw: &[u8], info_span: (usize, usize)) -> Result<Self, String> {
        let root = parse_bencode(raw)?.value;
        let root_dict = match root {
            BValue::Dict(d) => d,
            _ => return Err("torrent root must be a dict".into()),
        };

        let url_list = extract_url_list(&root_dict);
        let announce = match get_str(&root_dict, b"announce") {
            Ok(url) if !url.trim().is_empty() => Some(url.trim().to_string()),
            _ => extract_first_announce_list(&root_dict),
        };

        if announce.is_none() && url_list.is_empty() {
            return Err("missing 'announce', 'announce-list', and 'url-list'".into());
        }

        let announce = match get_str(&root_dict, b"announce") {
            Ok(url) if !url.is_empty() => url,
            _ => extract_first_announce_list(&root_dict).ok_or_else(|| {
                let keys: Vec<String> = root_dict
                    .keys()
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .collect();
                format!("missing both 'announce' and 'announce-list'; top-level keys: {keys:?}")
            })?,
        };

        let info_hash = sha1(&raw[info_span.0..info_span.1]);

        let info_dict = match root_dict.get(b"info".as_slice()) {
            Some(BValue::Dict(d)) => d,
            _ => return Err("missing or invalid 'info' dict".into()),
        };

        let piece_length = get_u64(info_dict, b"piece length")?;
        let name = get_str(info_dict, b"name")?;

        let pieces_raw = match info_dict.get(b"pieces".as_slice()) {
            Some(BValue::Bytes(b)) => b,
            _ => return Err("missing 'pieces'".into()),
        };
        if pieces_raw.len() % 20 != 0 {
            return Err("pieces byte length is not a multiple of 20".into());
        }
        let pieces: Vec<[u8; 20]> = pieces_raw
            .chunks_exact(20)
            .map(|c| {
                let mut arr = [0u8; 20];
                arr.copy_from_slice(c);
                arr
            })
            .collect();

        // Single-file vs Multi-file mode
        let (files, total_length) =
            if let Some(BValue::Int(len)) = info_dict.get(b"length".as_slice()) {
                let len = u64::try_from(*len).map_err(|_| "negative file length")?;
                (
                    vec![FileEntry {
                        path: vec![name.clone()],
                        length: len,
                    }],
                    len,
                )
            } else if let Some(BValue::List(file_list)) = info_dict.get(b"files".as_slice()) {
                let mut entries = Vec::with_capacity(file_list.len());
                let mut total = 0u64;
                for item in file_list {
                    let fdict = match item {
                        BValue::Dict(d) => d,
                        _ => return Err("file entry must be dict".into()),
                    };
                    let len = get_u64(fdict, b"length")?;
                    let path_list = match fdict.get(b"path".as_slice()) {
                        Some(BValue::List(l)) => l,
                        _ => return Err("missing file 'path' list".into()),
                    };
                    let mut path = Vec::with_capacity(path_list.len());
                    for seg in path_list {
                        match seg {
                            BValue::Bytes(b) => path.push(String::from_utf8_lossy(b).into_owned()),
                            _ => return Err("path segment must be bytes".into()),
                        }
                    }
                    total += len;
                    entries.push(FileEntry { path, length: len });
                }
                (entries, total)
            } else {
                return Err("info dict has neither 'length' nor 'files'".into());
            };

        Ok(Torrent {
            announce,
            info_hash,
            piece_length,
            pieces,
            name,
            files,
            total_length,
        })
    }
}

fn get_str(dict: &BTreeMap<Vec<u8>, BValue>, key: &[u8]) -> Result<String, String> {
    match dict.get(key) {
        Some(BValue::Bytes(b)) => String::from_utf8(b.clone()).map_err(|_| "invalid utf8".into()),
        _ => Err(format!(
            "missing string key {:?}",
            String::from_utf8_lossy(key)
        )),
    }
}

fn extract_url_list(dict: &BTreeMap<Vec<u8>, BValue>) -> Vec<String> {
    let mut out = Vec::new();
    match dict.get(b"url-list".as_slice()) {
        Some(BValue::Bytes(b)) => {
            if let Ok(s) = std::str::from_utf8(b) {
                let t = s.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
            }
        }
        Some(BValue::List(items)) => {
            for item in items {
                if let BValue::Bytes(b) = item {
                    if let Ok(s) = std::str::from_utf8(b) {
                        let t = s.trim();
                        if !t.is_empty() {
                            out.push(t.to_string());
                        }
                    }
                }
            }
        }
        _ => {}
    }
    out
}

fn extract_url_list(dict: &BTreeMap<Vec<u8>, BValue>) -> Vec<String> {
    let mut out = Vec::new();
    match dict.get(b"url-list".as_slice()) {
        Some(BValue::Bytes(b)) => {
            if let Ok(s) = std::str::from_utf8(b) {
                let t = s.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
            }
        }
        Some(BValue::List(items)) => {
            for item in items {
                if let BValue::Bytes(b) = item {
                    if let Ok(s) = std::str::from_utf8(b) {
                        let t = s.trim();
                        if !t.is_empty() {
                            out.push(t.to_string());
                        }
                    }
                }
            }
        }
        _ => {}
    }
    out
}

fn get_u64(dict: &BTreeMap<Vec<u8>, BValue>, key: &[u8]) -> Result<u64, String> {
    match dict.get(key) {
        Some(BValue::Int(n)) => u64::try_from(*n).map_err(|_| "negative integer".into()),
        _ => Err(format!(
            "missing int key {:?}",
            String::from_utf8_lossy(key)
        )),
    }
}
