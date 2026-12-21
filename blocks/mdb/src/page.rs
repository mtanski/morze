//! 4 KiB CoW B+Tree page encoding/decoding (`MZPG`).

use std::io;

use crate::PAGE_SIZE;

/// Magic header for B+Tree pages.
pub const PAGE_MAGIC: &[u8; 4] = b"MZPG";

/// Fixed B+Tree page header size in bytes.
pub const PAGE_HEADER_LEN: usize = 24;

/// Usable byte capacity inside a page body.
pub const PAGE_BODY_CAPACITY: usize = PAGE_SIZE - PAGE_HEADER_LEN;

/// Maximum serialized byte size of a single leaf entry (`6 + key.len() + val.len()`),
/// chosen so splitting a full leaf always produces two valid pages.
pub const MAX_LEAF_ENTRY_BYTES: usize = PAGE_BODY_CAPACITY / 2;

/// Maximum allowed key length in bytes.
pub const MAX_KEY_LEN: usize = 512;

const KIND_LEAF: u8 = 1;
const KIND_INTERNAL: u8 = 2;

/// Decoded contents of a B+Tree node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeKind {
    Leaf {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    },
    Internal {
        /// Child page IDs; invariant: `children.len() == keys.len() + 1`.
        children: Vec<u32>,
        /// Separator keys; `children[i + 1]` holds keys `>= keys[i]`.
        keys: Vec<Vec<u8>>,
    },
}

/// An in-memory B+Tree page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub page_id: u32,
    pub page_gen: u64,
    pub kind: NodeKind,
}

impl Page {
    /// Returns the serialized body size of a leaf's entries.
    #[inline]
    pub fn leaf_body_bytes(entries: &[(Vec<u8>, Vec<u8>)]) -> usize {
        entries.iter().map(|(k, v)| 6 + k.len() + v.len()).sum()
    }

    /// Returns the serialized body size of an internal node.
    #[inline]
    pub fn internal_body_bytes(keys: &[Vec<u8>]) -> usize {
        4 + keys.iter().map(|k| 6 + k.len()).sum::<usize>()
    }

    /// Encodes this page into a 4 KiB buffer with CRC32.
    ///
    /// Header (24 bytes, little-endian):
    /// - `[0..4]`   magic `b"MZPG"`
    /// - `[4..8]`   `page_id` (`u32`)
    /// - `[8..16]`  `page_gen` (`u64`)
    /// - `[16]`     kind (`1` = Leaf, `2` = Internal)
    /// - `[17]`     reserved (`0`)
    /// - `[18..20]` `num_entries` (`u16`)
    /// - `[20..24]` `crc32` (`u32`, CRC32 over `[0..20]` + `[24..4096]`)
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; PAGE_SIZE];
        buf[0..4].copy_from_slice(PAGE_MAGIC);
        buf[4..8].copy_from_slice(&self.page_id.to_le_bytes());
        buf[8..16].copy_from_slice(&self.page_gen.to_le_bytes());

        let mut pos = PAGE_HEADER_LEN;
        match &self.kind {
            NodeKind::Leaf { entries } => {
                if entries.len() > u16::MAX as usize {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "leaf entry count exceeds u16::MAX",
                    ));
                }
                buf[16] = KIND_LEAF;
                buf[18..20].copy_from_slice(&(entries.len() as u16).to_le_bytes());

                for (k, v) in entries {
                    let entry_len = 6 + k.len() + v.len();
                    if pos + entry_len > PAGE_SIZE {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "leaf page overflow",
                        ));
                    }
                    buf[pos..pos + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
                    pos += 2;
                    buf[pos..pos + 4].copy_from_slice(&(v.len() as u32).to_le_bytes());
                    pos += 4;
                    buf[pos..pos + k.len()].copy_from_slice(k);
                    pos += k.len();
                    buf[pos..pos + v.len()].copy_from_slice(v);
                    pos += v.len();
                }
            }
            NodeKind::Internal { children, keys } => {
                if children.len() != keys.len() + 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "internal node invariant violated: children.len() != keys.len() + 1",
                    ));
                }
                if keys.len() > u16::MAX as usize {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "internal key count exceeds u16::MAX",
                    ));
                }
                buf[16] = KIND_INTERNAL;
                buf[18..20].copy_from_slice(&(keys.len() as u16).to_le_bytes());

                buf[pos..pos + 4].copy_from_slice(&children[0].to_le_bytes());
                pos += 4;

                for (sep, &child) in keys.iter().zip(children[1..].iter()) {
                    let entry_len = 6 + sep.len();
                    if pos + entry_len > PAGE_SIZE {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "internal page overflow",
                        ));
                    }
                    buf[pos..pos + 4].copy_from_slice(&child.to_le_bytes());
                    pos += 4;
                    buf[pos..pos + 2].copy_from_slice(&(sep.len() as u16).to_le_bytes());
                    pos += 2;
                    buf[pos..pos + sep.len()].copy_from_slice(sep);
                    pos += sep.len();
                }
            }
        }

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[0..20]);
        hasher.update(&buf[PAGE_HEADER_LEN..PAGE_SIZE]);
        let crc = hasher.finalize();
        buf[20..24].copy_from_slice(&crc.to_le_bytes());

        Ok(buf)
    }

    /// Decodes and verifies a 4 KiB page buffer against its CRC32 and expected `page_id`.
    pub fn decode(expected_page_id: u32, buf: &[u8]) -> io::Result<Self> {
        if buf.len() != PAGE_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("page length {} != {}", buf.len(), PAGE_SIZE),
            ));
        }
        if &buf[0..4] != PAGE_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid page magic",
            ));
        }

        let stored_crc = u32::from_le_bytes(buf[20..24].try_into().unwrap());
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[0..20]);
        hasher.update(&buf[PAGE_HEADER_LEN..PAGE_SIZE]);
        if hasher.finalize() != stored_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("page {expected_page_id} CRC mismatch"),
            ));
        }

        let page_id = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        if page_id != expected_page_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("page ID mismatch: expected {expected_page_id}, got {page_id}"),
            ));
        }
        let page_gen = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let kind_byte = buf[16];
        let num_entries = u16::from_le_bytes(buf[18..20].try_into().unwrap()) as usize;

        let mut pos = PAGE_HEADER_LEN;
        let kind = match kind_byte {
            KIND_LEAF => {
                let mut entries = Vec::with_capacity(num_entries);
                for _ in 0..num_entries {
                    if pos + 6 > PAGE_SIZE {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "truncated leaf entry header",
                        ));
                    }
                    let klen = u16::from_le_bytes(buf[pos..pos + 2].try_into().unwrap()) as usize;
                    let vlen = u32::from_le_bytes(buf[pos + 2..pos + 6].try_into().unwrap()) as usize;
                    pos += 6;
                    if pos + klen + vlen > PAGE_SIZE {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "truncated leaf entry body",
                        ));
                    }
                    let k = buf[pos..pos + klen].to_vec();
                    pos += klen;
                    let v = buf[pos..pos + vlen].to_vec();
                    pos += vlen;
                    entries.push((k, v));
                }
                NodeKind::Leaf { entries }
            }
            KIND_INTERNAL => {
                if pos + 4 > PAGE_SIZE {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "truncated internal first child",
                    ));
                }
                let mut children = Vec::with_capacity(num_entries + 1);
                let mut keys = Vec::with_capacity(num_entries);
                children.push(u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()));
                pos += 4;
                for _ in 0..num_entries {
                    if pos + 6 > PAGE_SIZE {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "truncated internal entry header",
                        ));
                    }
                    let child = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
                    let klen = u16::from_le_bytes(buf[pos + 4..pos + 6].try_into().unwrap()) as usize;
                    pos += 6;
                    if pos + klen > PAGE_SIZE {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "truncated internal separator key",
                        ));
                    }
                    let sep = buf[pos..pos + klen].to_vec();
                    pos += klen;
                    children.push(child);
                    keys.push(sep);
                }
                NodeKind::Internal { children, keys }
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown page kind {kind_byte}"),
                ));
            }
        };

        Ok(Self {
            page_id,
            page_gen,
            kind,
        })
    }
}
