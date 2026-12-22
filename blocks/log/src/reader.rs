//! Sans-IO log reader (`LogReader`).

use crate::codec::decode_stream;
use crate::model::{LogError, LogManifest};
use crate::traits::{LogChunkStore, LogManifestStore};

pub struct LogReader {
    log_name: String,
    manifest: Option<LogManifest>,
    max_rpc_bytes: usize,
}

impl LogReader {
    pub fn open<M: LogManifestStore + ?Sized>(
        log_name: &str,
        max_rpc_bytes: usize,
        manifest_store: &M,
    ) -> Result<Self, LogError> {
        if log_name.is_empty() {
            return Err(LogError::InvalidArg("log_name must not be empty".to_owned()));
        }
        if max_rpc_bytes == 0 {
            return Err(LogError::InvalidArg("max_rpc_bytes must be > 0".to_owned()));
        }
        let manifest = manifest_store.load_manifest(log_name)?;
        Ok(Self {
            log_name: log_name.to_owned(),
            manifest,
            max_rpc_bytes,
        })
    }

    pub fn refresh<M: LogManifestStore + ?Sized>(
        &mut self,
        manifest_store: &M,
    ) -> Result<(), LogError> {
        self.manifest = manifest_store.load_manifest(&self.log_name)?;
        Ok(())
    }

    pub fn manifest(&self) -> Option<&LogManifest> {
        self.manifest.as_ref()
    }

    /// Read up to `max_records` starting at `start_lsn`.
    ///
    /// Performs zero metadata RPCs (reads strictly from the cached manifest).
    pub fn read_from<C: LogChunkStore + ?Sized>(
        &self,
        start_lsn: u64,
        max_records: usize,
        chunk_store: &C,
    ) -> Result<Vec<crate::codec::LogRecord>, LogError> {
        if max_records == 0 {
            return Ok(Vec::new());
        }
        let Some(manifest) = self.manifest.as_ref() else {
            return Ok(Vec::new());
        };
        if start_lsn < manifest.trimmed_lsn {
            return Err(LogError::Trimmed {
                requested: start_lsn,
                trimmed_lsn: manifest.trimmed_lsn,
            });
        }

        let mut out = Vec::new();
        let mut buf = Vec::new();
        let mut last_lsn: Option<u64> = None;
        let seg_count = manifest.segments.len();

        for (idx, seg) in manifest.segments.iter().enumerate() {
            if out.len() >= max_records {
                break;
            }
            if seg.sealed && seg.end_lsn.is_some_and(|e| e < start_lsn) {
                continue;
            }

            let is_unwritten_tail =
                !seg.sealed && seg.byte_len == 0 && seg.end_lsn.is_none() && idx + 1 == seg_count;

            buf.clear();
            let mut offset = 0u64;
            loop {
                let to_read = if seg.sealed {
                    if offset >= seg.byte_len {
                        break;
                    }
                    (seg.byte_len - offset).min(self.max_rpc_bytes as u64) as usize
                } else {
                    self.max_rpc_bytes
                };

                let part = match chunk_store.get_range(seg.pool_id, seg.chunk_id, offset, to_read) {
                    Ok(bytes) => bytes,
                    Err(LogError::MissingSegment { .. }) => {
                        if is_unwritten_tail && offset == 0 {
                            break;
                        }
                        return Err(LogError::MissingSegment {
                            seg_id: seg.seg_id,
                            chunk_id: seg.chunk_id,
                        });
                    }
                    Err(e) => return Err(e),
                };
                if part.is_empty() {
                    if (seg.sealed && seg.byte_len > 0) || (offset == 0 && !is_unwritten_tail) {
                        return Err(LogError::MissingSegment {
                            seg_id: seg.seg_id,
                            chunk_id: seg.chunk_id,
                        });
                    }
                    break;
                }
                offset += part.len() as u64;
                buf.extend_from_slice(&part);
            }

            let (records, _) = decode_stream(&buf);
            for rec in records {
                if rec.lsn >= start_lsn {
                    if last_lsn.is_some_and(|prev| rec.lsn <= prev) {
                        continue;
                    }
                    last_lsn = Some(rec.lsn);
                    out.push(rec);
                    if out.len() >= max_records {
                        break;
                    }
                }
            }
        }

        Ok(out)
    }
}
