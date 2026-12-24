//! Dense (packed) Cap'n Proto codec for `rnode` repair jobs stored in `cnode` KV.

use capnp::message::{Builder, ReaderOptions};
use capnp::serialize_packed;
use cnode::{ChunkId, ProtectionSpec};

use crate::model::{RepairJob, RepairStatus, RepairTarget};
use crate::repair_capnp as cp;

pub const PACKED_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(64 * 1024),
    nesting_limit: 64,
};

const MAX_JOB_DEVICES: usize = 4096;
const MAX_TEXT_BYTES: usize = 16 * 1024;

fn read_chunk_id(bytes: &[u8]) -> Result<ChunkId, String> {
    if bytes.len() != 16 {
        return Err(format!("expected 16-byte ChunkId, got {}", bytes.len()));
    }
    let mut arr = [0u8; 16];
    arr.copy_from_slice(bytes);
    Ok(u128::from_le_bytes(arr))
}

fn write_protection(p: &ProtectionSpec, b: cp::protection_spec::Builder<'_>) {
    match *p {
        ProtectionSpec::Replicate { n, w } => {
            let mut r = b.init_replicate();
            r.set_n(n);
            r.set_w(w);
        }
        ProtectionSpec::Ec { k, m, stripe_unit } => {
            let mut e = b.init_ec();
            e.set_k(k);
            e.set_m(m);
            e.set_stripe_unit(stripe_unit);
        }
        ProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => {
            let mut u = b.init_uniform_lrc();
            u.set_k(k);
            u.set_l(l);
            u.set_g(g);
            u.set_stripe_unit(stripe_unit);
        }
    }
}

fn read_protection(r: cp::protection_spec::Reader<'_>) -> Result<ProtectionSpec, String> {
    match r.which().map_err(|e| format!("protection which: {e}"))? {
        cp::protection_spec::Replicate(rep) => {
            let rep = rep.map_err(|e| format!("protection replicate: {e}"))?;
            Ok(ProtectionSpec::Replicate {
                n: rep.get_n(),
                w: rep.get_w(),
            })
        }
        cp::protection_spec::Ec(ec) => {
            let ec = ec.map_err(|e| format!("protection ec: {e}"))?;
            Ok(ProtectionSpec::Ec {
                k: ec.get_k(),
                m: ec.get_m(),
                stripe_unit: ec.get_stripe_unit(),
            })
        }
        cp::protection_spec::UniformLrc(u) => {
            let u = u.map_err(|e| format!("protection uniform_lrc: {e}"))?;
            Ok(ProtectionSpec::UniformLrc {
                k: u.get_k(),
                l: u.get_l(),
                g: u.get_g(),
                stripe_unit: u.get_stripe_unit(),
            })
        }
    }
}

fn write_status(s: RepairStatus) -> cp::RepairStatus {
    match s {
        RepairStatus::Pending => cp::RepairStatus::Pending,
        RepairStatus::InProgress => cp::RepairStatus::InProgress,
        RepairStatus::Completed => cp::RepairStatus::Completed,
        RepairStatus::Unrecoverable => cp::RepairStatus::Unrecoverable,
    }
}

fn read_status(s: cp::RepairStatus) -> RepairStatus {
    match s {
        cp::RepairStatus::Pending => RepairStatus::Pending,
        cp::RepairStatus::InProgress => RepairStatus::InProgress,
        cp::RepairStatus::Completed => RepairStatus::Completed,
        cp::RepairStatus::Unrecoverable => RepairStatus::Unrecoverable,
    }
}

/// Encodes a [`RepairJob`] using packed Cap'n Proto framing.
pub fn encode_repair_job(job: &RepairJob) -> Result<Vec<u8>, String> {
    let mut msg = Builder::new_default();
    {
        let mut b = msg.init_root::<cp::repair_job::Builder<'_>>();
        b.set_job_id(&job.job_id);
        match &job.target {
            RepairTarget::Pg {
                pool_id,
                pg_id,
                failed_devices,
                protection,
            } => {
                let mut pg = b.reborrow().init_target().init_pg();
                pg.set_pool_id(*pool_id);
                pg.set_pg_id(*pg_id);
                let mut devs = pg.reborrow().init_failed_devices(failed_devices.len() as u32);
                for (i, &d) in failed_devices.iter().enumerate() {
                    devs.set(i as u32, d);
                }
                write_protection(protection, pg.init_protection());
            }
            RepairTarget::Chunk {
                pool_id,
                chunk_id,
                pg_id,
                bad_devices,
                protection,
            } => {
                let mut ch = b.reborrow().init_target().init_chunk();
                ch.set_pool_id(*pool_id);
                ch.set_chunk_id(&chunk_id.to_le_bytes());
                ch.set_pg_id(*pg_id);
                let mut devs = ch.reborrow().init_bad_devices(bad_devices.len() as u32);
                for (i, &d) in bad_devices.iter().enumerate() {
                    devs.set(i as u32, d);
                }
                write_protection(protection, ch.init_protection());
            }
        }
        b.set_surviving_shards(job.surviving_shards);
        b.set_domain_risk_bps(job.domain_risk_bps);
        b.set_is_meta_pool(job.is_meta_pool);
        b.set_created_at_ms(job.created_at_ms);
        b.set_status(write_status(job.status));
        if let Some(worker) = job.assigned_worker {
            b.set_has_assigned_worker(true);
            b.set_assigned_worker(worker);
        } else {
            b.set_has_assigned_worker(false);
        }
        b.set_lease_epoch(job.lease_epoch);
        b.set_repaired_chunks(job.repaired_chunks);
        if let Some(ref err) = job.last_error {
            b.set_has_last_error(true);
            b.set_last_error(err);
        } else {
            b.set_has_last_error(false);
        }
    }
    let mut out = Vec::new();
    serialize_packed::write_message(&mut out, &msg).map_err(|e| format!("capnp pack: {e}"))?;
    Ok(out)
}

/// Decodes a [`RepairJob`] from packed Cap'n Proto bytes.
pub fn decode_repair_job(mut bytes: &[u8]) -> Result<RepairJob, String> {
    let reader = serialize_packed::read_message(&mut bytes, PACKED_READER_OPTIONS)
        .map_err(|e| format!("capnp unpack: {e}"))?;
    let r = reader
        .get_root::<cp::repair_job::Reader<'_>>()
        .map_err(|e| format!("repair_job root: {e}"))?;

    let job_id_raw = r.get_job_id().map_err(|e| format!("job_id: {e}"))?;
    if job_id_raw.len() > MAX_TEXT_BYTES {
        return Err(format!(
            "job_id length {} exceeds MAX_TEXT_BYTES ({MAX_TEXT_BYTES})",
            job_id_raw.len()
        ));
    }
    let job_id = job_id_raw
        .to_str()
        .map_err(|e| format!("job_id utf8: {e}"))?
        .to_owned();

    let target_r = r.get_target().map_err(|e| format!("target: {e}"))?;
    let target = match target_r.which().map_err(|e| format!("target which: {e}"))? {
        cp::repair_target::Pg(pg) => {
            let pg = pg.map_err(|e| format!("target pg: {e}"))?;
            let dev_list = pg
                .get_failed_devices()
                .map_err(|e| format!("failed_devices: {e}"))?;
            let dev_len = dev_list.len() as usize;
            if dev_len > MAX_JOB_DEVICES {
                return Err(format!(
                    "failed_devices length {dev_len} exceeds MAX_JOB_DEVICES ({MAX_JOB_DEVICES})"
                ));
            }
            let mut failed_devices = Vec::with_capacity(dev_len.min(256));
            for i in 0..dev_list.len() {
                failed_devices.push(dev_list.get(i));
            }
            let prot_r = pg
                .get_protection()
                .map_err(|e| format!("pg protection: {e}"))?;
            RepairTarget::Pg {
                pool_id: pg.get_pool_id(),
                pg_id: pg.get_pg_id(),
                failed_devices,
                protection: read_protection(prot_r)?,
            }
        }
        cp::repair_target::Chunk(ch) => {
            let ch = ch.map_err(|e| format!("target chunk: {e}"))?;
            let chunk_id = read_chunk_id(ch.get_chunk_id().map_err(|e| format!("chunk_id: {e}"))?)?;
            let dev_list = ch
                .get_bad_devices()
                .map_err(|e| format!("bad_devices: {e}"))?;
            let dev_len = dev_list.len() as usize;
            if dev_len > MAX_JOB_DEVICES {
                return Err(format!(
                    "bad_devices length {dev_len} exceeds MAX_JOB_DEVICES ({MAX_JOB_DEVICES})"
                ));
            }
            let mut bad_devices = Vec::with_capacity(dev_len.min(256));
            for i in 0..dev_list.len() {
                bad_devices.push(dev_list.get(i));
            }
            let prot_r = ch
                .get_protection()
                .map_err(|e| format!("chunk protection: {e}"))?;
            RepairTarget::Chunk {
                pool_id: ch.get_pool_id(),
                chunk_id,
                pg_id: ch.get_pg_id(),
                bad_devices,
                protection: read_protection(prot_r)?,
            }
        }
    };

    let status = read_status(r.get_status().map_err(|e| format!("status: {e}"))?);
    let assigned_worker = if r.get_has_assigned_worker() {
        Some(r.get_assigned_worker())
    } else {
        None
    };
    let last_error = if r.get_has_last_error() {
        let err_raw = r.get_last_error().map_err(|e| format!("last_error: {e}"))?;
        if err_raw.len() > MAX_TEXT_BYTES {
            return Err(format!(
                "last_error length {} exceeds MAX_TEXT_BYTES ({MAX_TEXT_BYTES})",
                err_raw.len()
            ));
        }
        Some(
            err_raw
                .to_str()
                .map_err(|e| format!("last_error utf8: {e}"))?
                .to_owned(),
        )
    } else {
        None
    };

    Ok(RepairJob {
        job_id,
        target,
        surviving_shards: r.get_surviving_shards(),
        domain_risk_bps: r.get_domain_risk_bps(),
        is_meta_pool: r.get_is_meta_pool(),
        created_at_ms: r.get_created_at_ms(),
        status,
        assigned_worker,
        lease_epoch: r.get_lease_epoch(),
        repaired_chunks: r.get_repaired_chunks(),
        last_error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_pg_replicate_job() {
        let job = RepairJob {
            job_id: "pg-1-0-42".to_string(),
            target: RepairTarget::Pg {
                pool_id: 1,
                pg_id: 42,
                failed_devices: vec![2, 5, 9],
                protection: ProtectionSpec::Replicate { n: 3, w: 2 },
            },
            surviving_shards: 2,
            domain_risk_bps: 3333,
            is_meta_pool: true,
            created_at_ms: 1_700_000_000_123,
            status: RepairStatus::InProgress,
            assigned_worker: Some(7),
            lease_epoch: 11,
            repaired_chunks: 99,
            last_error: None,
        };
        let bytes = encode_repair_job(&job).unwrap();
        let decoded = decode_repair_job(&bytes).unwrap();
        assert_eq!(decoded, job);
    }

    #[test]
    fn roundtrip_chunk_ec_job_with_error() {
        let job = RepairJob {
            job_id: "chunk-9-abc".to_string(),
            target: RepairTarget::Chunk {
                pool_id: 9,
                chunk_id: 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210,
                pg_id: 17,
                bad_devices: vec![4, 8],
                protection: ProtectionSpec::Ec {
                    k: 4,
                    m: 2,
                    stripe_unit: 4096,
                },
            },
            surviving_shards: 3,
            domain_risk_bps: 5000,
            is_meta_pool: false,
            created_at_ms: 42,
            status: RepairStatus::Unrecoverable,
            assigned_worker: None,
            lease_epoch: 3,
            repaired_chunks: 0,
            last_error: Some("only 3/4 shards available".to_string()),
        };
        let bytes = encode_repair_job(&job).unwrap();
        let decoded = decode_repair_job(&bytes).unwrap();
        assert_eq!(decoded, job);
    }

    #[test]
    fn roundtrip_ulrc_job() {
        let job = RepairJob {
            job_id: "pg-3-2-7".to_string(),
            target: RepairTarget::Pg {
                pool_id: 3,
                pg_id: 7,
                failed_devices: vec![1],
                protection: ProtectionSpec::UniformLrc {
                    k: 6,
                    l: 2,
                    g: 2,
                    stripe_unit: 4096,
                },
            },
            surviving_shards: 9,
            domain_risk_bps: 1000,
            is_meta_pool: false,
            created_at_ms: 123,
            status: RepairStatus::Pending,
            assigned_worker: None,
            lease_epoch: 0,
            repaired_chunks: 0,
            last_error: None,
        };
        let bytes = encode_repair_job(&job).unwrap();
        let decoded = decode_repair_job(&bytes).unwrap();
        assert_eq!(decoded, job);
    }

    #[test]
    fn decode_rejects_corrupt_bytes() {
        assert!(decode_repair_job(&[]).is_err());
        assert!(decode_repair_job(b"not capnp").is_err());
    }

    #[test]
    fn decode_rejects_huge_segment_header() {
        let huge_segment = [0x40u8, 0x10];
        assert!(decode_repair_job(&huge_segment).is_err());

        let huge_count = [0x08u8, 0x01];
        assert!(decode_repair_job(&huge_count).is_err());
    }
}
