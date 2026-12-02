#![allow(dead_code, unused_variables)]
use crate::metainfo::Torrent;
use crate::peer::BLOCK_SIZE;
use crate::sha1::sha1;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub struct PieceAssembler {
    pub index: usize,
    pub expected_len: usize,
    pub expected_hash: [u8; 20],
    buf: Vec<u8>,
    received_blocks: Vec<bool>,
    num_blocks: usize,
    completed_blocks: usize,
}

impl PieceAssembler {
    pub fn new(index: usize, expected_len: usize, expected_hash: [u8; 20]) -> Self {
        let block_sz = BLOCK_SIZE as usize;
        let num_blocks = expected_len.div_ceil(block_sz);
        Self {
            index,
            expected_len,
            expected_hash,
            buf: vec![0u8; expected_len],
            received_blocks: vec![false; num_blocks],
            num_blocks,
            completed_blocks: 0,
        }
    }

    pub fn is_complete(&self) -> bool {
        self.completed_blocks == self.num_blocks
    }

    pub fn next_unrequested_block(&self, requested: &[bool]) -> Option<(u32, u32)> {
        let block_sz = BLOCK_SIZE as usize;
        for b in 0..self.num_blocks {
            if !self.received_blocks[b] && !requested.get(b).copied().unwrap_or(false) {
                let begin = b * block_sz;
                let len = (self.expected_len - begin).min(block_sz);
                return Some((begin as u32, len as u32));
            }
        }
        None
    }

    pub fn push_block(&mut self, begin: usize, data: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let block_sz = BLOCK_SIZE as usize;
        //if begin % block_sz != 0 {

        if !begin.is_multiple_of(block_sz) {
            return Err(format!("misaligned block begin {begin}"));
        }
        let b_idx = begin / block_sz;
        if b_idx >= self.num_blocks {
            return Err(format!("block index {b_idx} out of range"));
        }
        let end = begin.checked_add(data.len()).ok_or("block end overflow")?;
        if end > self.expected_len {
            return Err("block exceeds piece length".into());
        }

        if !self.received_blocks[b_idx] {
            self.buf[begin..end].copy_from_slice(data);
            self.received_blocks[b_idx] = true;
            self.completed_blocks += 1;
        }

        if self.is_complete() {
            let digest = sha1(&self.buf);
            if digest == self.expected_hash {
                Ok(Some(std::mem::take(&mut self.buf)))
            } else {
                // Reset on hash mismatch so bad blocks get re-fetched
                self.buf = vec![0u8; self.expected_len];
                self.received_blocks.fill(false);
                self.completed_blocks = 0;
                Err(format!("piece {} SHA-1 hash mismatch", self.index))
            }
        } else {
            Ok(None)
        }
    }
}

pub struct DiskWriter {
    base_dir: PathBuf,
    files: Vec<(u64, u64, PathBuf)>, // (start_global_offset, len, full_path)
    open_files: HashMap<PathBuf, File>,
}

impl DiskWriter {
    pub fn new(torrent: &Torrent, out_dir: impl AsRef<Path>) -> Result<Self, String> {
        let base_dir = out_dir.as_ref().to_path_buf();
        let mut cursor = 0u64;
        let mut files = Vec::with_capacity(torrent.files.len());

        for entry in &torrent.files {
            let mut path = base_dir.clone();
            // If multi-file, put under <out_dir>/<torrent.name>/...; if single-file, <out_dir>/<name>
            if torrent.files.len() > 1 {
                path.push(&torrent.name);
            }
            for part in &entry.path {
                path.push(part);
            }
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).map_err(|e| format!("create_dir_all failed: {e}"))?;
            }
            files.push((cursor, entry.length, path));
            cursor += entry.length;
        }

        Ok(Self {
            base_dir,
            files,
            open_files: HashMap::new(),
        })
    }

    fn get_or_open(&mut self, path: &Path) -> Result<&mut File, String> {
        if !self.open_files.contains_key(path) {
            let f = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(path)
                .map_err(|e| format!("open {} failed: {e}", path.display()))?;
            self.open_files.insert(path.to_path_buf(), f);
        }
        Ok(self.open_files.get_mut(path).unwrap())
    }

    pub fn write_piece(
        &mut self,
        piece_index: usize,
        piece_length: u64,
        data: &[u8],
    ) -> Result<(), String> {
        let mut global_pos = (piece_index as u64) * piece_length;
        let mut data_pos = 0usize;

        while data_pos < data.len() {
            let file_entry = self
                .files
                .iter()
                .find(|(start, len, _)| global_pos >= *start && global_pos < *start + *len)
                .ok_or_else(|| format!("global offset {global_pos} outside torrent files"))?
                .clone();

            let (f_start, f_len, f_path) = file_entry;
            let file_offset = global_pos - f_start;
            let avail_in_file = (f_len - file_offset) as usize;
            let to_write = avail_in_file.min(data.len() - data_pos);

            let file = self.get_or_open(&f_path)?;
            file.seek(SeekFrom::Start(file_offset))
                .map_err(|e| format!("seek failed: {e}"))?;
            file.write_all(&data[data_pos..data_pos + to_write])
                .map_err(|e| format!("write_all failed: {e}"))?;

            global_pos += to_write as u64;
            data_pos += to_write;
        }

        Ok(())
    }
}
