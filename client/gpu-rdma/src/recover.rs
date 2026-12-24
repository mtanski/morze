//! Partial CPU recovery helpers for EC and Uniform LRC direct GPU reads.

use cnode::map::ProtectionSpec;
use morze_ec::{
    decode_stripe, reconstruct_ulrc_local_shard, EcCodec, RsCodec, UniformCauchyLrcCodec,
    MZEC_HEADER_LEN,
};
use morze_snode_client::SnodeClientError;

use crate::GpuRdmaError;

/// Describes a single data-shard span mapped into a caller-owned destination buffer
/// (typically a GPU VRAM allocation registered for direct RDMA).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardSpan {
    pub shard_idx: usize,
    pub remote_offset: u64,
    pub dst_offset: usize,
    pub len: usize,
}

/// CPU-reconstructed byte slice for a single failed shard span, ready to be
/// copied into `dev_ptr + dst_offset` via `cudaMemcpyHtoDAsync`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveredSpan {
    pub shard_idx: usize,
    pub dst_offset: usize,
    pub data: Vec<u8>,
}

/// Reconstruct ONLY the failed shard spans on the CPU while leaving healthy
/// shards untouched in GPU VRAM.
///
/// - When every span in `spans` has `healthy_mask[i] == true`, returns an empty
///   `Vec` with zero shard fetches and zero CPU decoding.
/// - For `ProtectionSpec::UniformLrc`, attempts pure-XOR local-group recovery
///   (`reconstruct_ulrc_local_shard`) per failed span before falling back to
///   full global decode.
/// - For `ProtectionSpec::Ec`, fetches available shards up to quorum and decodes
///   with `RsCodec`, returning only the byte ranges corresponding to failed spans.
pub fn recover_missing_spans_on_cpu<F>(
    protection: &ProtectionSpec,
    orig_len: u64,
    spans: &[ShardSpan],
    healthy_mask: &[bool],
    mut fetch_shard: F,
) -> Result<Vec<RecoveredSpan>, GpuRdmaError>
where
    F: FnMut(usize) -> Result<Vec<u8>, SnodeClientError>,
{
    if spans.len() != healthy_mask.len() {
        return Err(GpuRdmaError::InvalidArgument(format!(
            "spans len {} != healthy_mask len {}",
            spans.len(),
            healthy_mask.len()
        )));
    }
    let orig_len_usize = usize::try_from(orig_len).map_err(|_| {
        GpuRdmaError::InvalidArgument(format!("orig_len {orig_len} overflows usize"))
    })?;
    for span in spans {
        if span.remote_offset < MZEC_HEADER_LEN as u64 {
            return Err(GpuRdmaError::InvalidArgument(format!(
                "span for shard {} remote_offset {} < MZEC_HEADER_LEN {}",
                span.shard_idx, span.remote_offset, MZEC_HEADER_LEN
            )));
        }
        let remote_off = usize::try_from(span.remote_offset).map_err(|_| {
            GpuRdmaError::InvalidArgument(format!(
                "span remote_offset {} overflows usize",
                span.remote_offset
            ))
        })?;
        remote_off.checked_add(span.len).ok_or_else(|| {
            GpuRdmaError::InvalidArgument("span remote range overflows usize".into())
        })?;
    }
    let missing_positions: Vec<usize> = healthy_mask
        .iter()
        .enumerate()
        .filter_map(|(pos, &ok)| if ok { None } else { Some(pos) })
        .collect();
    if missing_positions.is_empty() {
        return Ok(Vec::new());
    }

    match *protection {
        ProtectionSpec::UniformLrc { k, l, g, .. } => {
            let codec = UniformCauchyLrcCodec::new(k, l, g).map_err(SnodeClientError::Ec)?;
            let total = codec.total_shards();
            let shard_len = orig_len_usize.div_ceil(k as usize);
            for span in spans {
                if span.shard_idx >= total {
                    return Err(GpuRdmaError::InvalidArgument(format!(
                        "span shard_idx {} >= total ULRC shards {}",
                        span.shard_idx, total
                    )));
                }
                let payload_off = (span.remote_offset as usize) - MZEC_HEADER_LEN;
                if payload_off
                    .checked_add(span.len)
                    .map_or(true, |end| end > shard_len)
                {
                    return Err(GpuRdmaError::InvalidArgument(format!(
                        "span for shard {} [{payload_off}, +{len}) exceeds shard_len {shard_len}",
                        span.shard_idx,
                        len = span.len
                    )));
                }
            }
            let mut shard_cache: Vec<Option<Vec<u8>>> = vec![None; total];
            let mut recovered = Vec::with_capacity(missing_positions.len());
            let mut need_global: Vec<usize> = Vec::new();

            for &pos in &missing_positions {
                let span = spans[pos];
                let helper_indices = codec.local_helpers_for(span.shard_idx);
                let mut all_ok = true;
                for &h in &helper_indices {
                    if shard_cache[h].is_none() {
                        match fetch_shard(h) {
                            Ok(bytes) => shard_cache[h] = Some(bytes),
                            Err(_) => {
                                all_ok = false;
                                break;
                            }
                        }
                    }
                }
                if all_ok {
                    let helpers: Vec<(usize, &[u8])> = helper_indices
                        .iter()
                        .map(|&h| (h, shard_cache[h].as_deref().unwrap()))
                        .collect();
                    if let Ok(full_shard) =
                        reconstruct_ulrc_local_shard(&codec, span.shard_idx, &helpers)
                    {
                        let start = usize::try_from(span.remote_offset).map_err(|_| {
                            GpuRdmaError::InvalidArgument("recovered span offset overflow".into())
                        })?;
                        let end = start.checked_add(span.len).ok_or_else(|| {
                            GpuRdmaError::InvalidArgument("recovered span range overflow".into())
                        })?;
                        if end > full_shard.len() {
                            return Err(GpuRdmaError::InvalidArgument(format!(
                                "recovered shard {} len {} < span end {}",
                                span.shard_idx,
                                full_shard.len(),
                                end
                            )));
                        }
                        recovered.push(RecoveredSpan {
                            shard_idx: span.shard_idx,
                            dst_offset: span.dst_offset,
                            data: full_shard[start..end].to_vec(),
                        });
                        continue;
                    }
                }
                need_global.push(pos);
            }

            if !need_global.is_empty() {
                for &pos in &need_global {
                    let shard_idx = spans[pos].shard_idx;
                    if shard_idx >= k as usize {
                        return Err(GpuRdmaError::InvalidArgument(format!(
                            "global ULRC decode span shard_idx {} >= data shards {}",
                            shard_idx, k
                        )));
                    }
                }
                for idx in 0..total {
                    if shard_cache[idx].is_none() {
                        if let Ok(bytes) = fetch_shard(idx) {
                            shard_cache[idx] = Some(bytes);
                        }
                    }
                }
                let decoded = decode_stripe(&codec, &shard_cache).map_err(SnodeClientError::Ec)?;
                for pos in need_global {
                    let span = spans[pos];
                    let payload_off = (span.remote_offset as usize) - MZEC_HEADER_LEN;
                    let start = span
                        .shard_idx
                        .checked_mul(shard_len)
                        .and_then(|base| base.checked_add(payload_off))
                        .ok_or_else(|| {
                            GpuRdmaError::InvalidArgument("global recovered span overflow".into())
                        })?;
                    let end = start.checked_add(span.len).ok_or_else(|| {
                        GpuRdmaError::InvalidArgument("global recovered span overflow".into())
                    })?;
                    if end > decoded.len() {
                        return Err(GpuRdmaError::InvalidArgument(format!(
                            "decoded stripe len {} < span end {}",
                            decoded.len(),
                            end
                        )));
                    }
                    recovered.push(RecoveredSpan {
                        shard_idx: span.shard_idx,
                        dst_offset: span.dst_offset,
                        data: decoded[start..end].to_vec(),
                    });
                }
            }
            Ok(recovered)
        }
        ProtectionSpec::Ec { k, m, .. } => {
            let codec = RsCodec::new(k, m).map_err(SnodeClientError::Ec)?;
            let total = k as usize + m as usize;
            let shard_len = orig_len_usize.div_ceil(k as usize);
            for span in spans {
                if span.shard_idx >= k as usize {
                    return Err(GpuRdmaError::InvalidArgument(format!(
                        "span shard_idx {} >= EC data shards {}",
                        span.shard_idx, k
                    )));
                }
                let payload_off = (span.remote_offset as usize) - MZEC_HEADER_LEN;
                if payload_off
                    .checked_add(span.len)
                    .map_or(true, |end| end > shard_len)
                {
                    return Err(GpuRdmaError::InvalidArgument(format!(
                        "span for shard {} [{payload_off}, +{len}) exceeds shard_len {shard_len}",
                        span.shard_idx,
                        len = span.len
                    )));
                }
            }
            let mut shard_cache: Vec<Option<Vec<u8>>> = vec![None; total];
            let mut have = 0usize;
            for idx in 0..total {
                if have >= k as usize {
                    break;
                }
                if let Ok(bytes) = fetch_shard(idx) {
                    shard_cache[idx] = Some(bytes);
                    have += 1;
                }
            }
            let decoded = decode_stripe(&codec, &shard_cache).map_err(SnodeClientError::Ec)?;
            let mut recovered = Vec::with_capacity(missing_positions.len());
            for pos in missing_positions {
                let span = spans[pos];
                let payload_off = (span.remote_offset as usize) - MZEC_HEADER_LEN;
                let start = span
                    .shard_idx
                    .checked_mul(shard_len)
                    .and_then(|base| base.checked_add(payload_off))
                    .ok_or_else(|| {
                        GpuRdmaError::InvalidArgument("RS recovered span overflow".into())
                    })?;
                let end = start.checked_add(span.len).ok_or_else(|| {
                    GpuRdmaError::InvalidArgument("RS recovered span overflow".into())
                })?;
                if end > decoded.len() {
                    return Err(GpuRdmaError::InvalidArgument(format!(
                        "decoded RS stripe len {} < span end {}",
                        decoded.len(),
                        end
                    )));
                }
                recovered.push(RecoveredSpan {
                    shard_idx: span.shard_idx,
                    dst_offset: span.dst_offset,
                    data: decoded[start..end].to_vec(),
                });
            }
            Ok(recovered)
        }
        ProtectionSpec::Replicate { .. } => Err(GpuRdmaError::InvalidArgument(
            "recover_missing_spans_on_cpu is only valid for EC/ULRC protection".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_cpu_recovery_ulrc_local_xor_copies_only_missing_span() {
        let prot = ProtectionSpec::UniformLrc {
            k: 4,
            l: 2,
            g: 1,
            stripe_unit: 4096,
        };
        let codec = UniformCauchyLrcCodec::new(4, 2, 1).unwrap();
        let payload: Vec<u8> = (0..100u8).collect();
        let encoded = morze_ec::encode_stripe(&codec, &payload).unwrap();

        let spans = [
            ShardSpan {
                shard_idx: 0,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 0,
                len: 25,
            },
            ShardSpan {
                shard_idx: 1,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 25,
                len: 25,
            },
            ShardSpan {
                shard_idx: 2,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 50,
                len: 25,
            },
            ShardSpan {
                shard_idx: 3,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 75,
                len: 25,
            },
        ];

        // All healthy: zero fetches, zero copies.
        let mut fetches = 0usize;
        let none = recover_missing_spans_on_cpu(&prot, 100, &spans, &[true; 4], |_| {
            fetches += 1;
            unreachable!("healthy spans must not fetch shards");
        })
        .unwrap();
        assert!(none.is_empty());
        assert_eq!(fetches, 0);

        // Simulate GPU buffer where healthy spans [0, 2, 3] are already in VRAM and
        // ONLY span 1 failed during direct RDMA.
        let mut gpu_buf = vec![0u8; 100];
        gpu_buf[0..25].copy_from_slice(&payload[0..25]);
        gpu_buf[50..75].copy_from_slice(&payload[50..75]);
        gpu_buf[75..100].copy_from_slice(&payload[75..100]);

        let mut fetched_indices = Vec::new();
        let recovered =
            recover_missing_spans_on_cpu(&prot, 100, &spans, &[true, false, true, true], |idx| {
                fetched_indices.push(idx);
                Ok(encoded[idx].clone())
            })
            .unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].shard_idx, 1);
        assert_eq!(recovered[0].dst_offset, 25);
        // Local XOR for group 0 ([0, 1, 4, 5]) must NOT touch group 1 ([2, 3]) or global parity.
        assert!(!fetched_indices.contains(&2));
        assert!(!fetched_indices.contains(&3));

        for r in &recovered {
            gpu_buf[r.dst_offset..r.dst_offset + r.data.len()].copy_from_slice(&r.data);
        }
        assert_eq!(gpu_buf, payload);
    }

    #[test]
    fn partial_cpu_recovery_ec_rs_recovers_only_failed_spans() {
        let prot = ProtectionSpec::Ec {
            k: 3,
            m: 2,
            stripe_unit: 4096,
        };
        let codec = RsCodec::new(3, 2).unwrap();
        let payload: Vec<u8> = (0..60u8).map(|i| i.wrapping_mul(3)).collect();
        let encoded = morze_ec::encode_stripe(&codec, &payload).unwrap();

        let spans = [
            ShardSpan {
                shard_idx: 0,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 0,
                len: 20,
            },
            ShardSpan {
                shard_idx: 1,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 20,
                len: 20,
            },
            ShardSpan {
                shard_idx: 2,
                remote_offset: MZEC_HEADER_LEN as u64,
                dst_offset: 40,
                len: 20,
            },
        ];

        // Simulate shard 0 and shard 2 failing; shard 1 already resides in VRAM.
        let mut gpu_buf = vec![0xAAu8; 60];
        gpu_buf[20..40].copy_from_slice(&payload[20..40]);

        let recovered =
            recover_missing_spans_on_cpu(&prot, 60, &spans, &[false, true, false], |idx| {
                if idx == 0 || idx == 2 {
                    Err(SnodeClientError::Timeout(50))
                } else {
                    Ok(encoded[idx].clone())
                }
            })
            .unwrap();
        assert_eq!(recovered.len(), 2);
        for r in &recovered {
            gpu_buf[r.dst_offset..r.dst_offset + r.data.len()].copy_from_slice(&r.data);
        }
        assert_eq!(gpu_buf, payload);
    }

    #[test]
    fn partial_cpu_recovery_rejects_oob_shard_and_cross_shard_span() {
        let ulrc = ProtectionSpec::UniformLrc {
            k: 4,
            l: 2,
            g: 1,
            stripe_unit: 4096,
        };
        let oob_span = [ShardSpan {
            shard_idx: 99,
            remote_offset: MZEC_HEADER_LEN as u64,
            dst_offset: 0,
            len: 4,
        }];
        let err = recover_missing_spans_on_cpu(&ulrc, 100, &oob_span, &[false], |_| {
            unreachable!("must fail before fetching shards");
        })
        .expect_err("shard_idx >= total must fail");
        assert!(matches!(err, GpuRdmaError::InvalidArgument(_)));

        let cross_shard = [ShardSpan {
            shard_idx: 0,
            remote_offset: MZEC_HEADER_LEN as u64 + 10,
            dst_offset: 0,
            len: 20, // 10 + 20 > shard_len (25)
        }];
        let err2 = recover_missing_spans_on_cpu(&ulrc, 100, &cross_shard, &[false], |_| {
            unreachable!("must fail before fetching shards");
        })
        .expect_err("cross-shard span must fail");
        assert!(matches!(err2, GpuRdmaError::InvalidArgument(_)));

        let ec = ProtectionSpec::Ec {
            k: 3,
            m: 2,
            stripe_unit: 4096,
        };
        let ec_oob = [ShardSpan {
            shard_idx: 3,
            remote_offset: MZEC_HEADER_LEN as u64,
            dst_offset: 0,
            len: 4,
        }];
        let err3 = recover_missing_spans_on_cpu(&ec, 60, &ec_oob, &[false], |_| {
            unreachable!("must fail before fetching shards");
        })
        .expect_err("EC data shard_idx >= k must fail");
        assert!(matches!(err3, GpuRdmaError::InvalidArgument(_)));
    }
}
