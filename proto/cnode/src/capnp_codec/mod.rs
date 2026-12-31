//! Cap'n Proto wire and durable codecs for `cnode`.
//!
//! - RPC messages use UNPACKED framing (`to_capnp` / `from_capnp` via
//!   `capnp::serialize::write_message_to_words` and `read_message_from_flat_slice`).
//! - Durable Raft snapshots (`CnodeState`) and Raft log entries (`CnodeCommand` /
//!   `ProposeEnvelope`) use PACKED framing (`to_capnp_packed` / `from_capnp_packed`
//!   via `capnp::serialize_packed`).

use capnp::message::{Builder, HeapAllocator, ReaderOptions};
use capnp::serialize;
use capnp::serialize_packed;

use crate::map::MapError;

pub mod map;
pub mod rpc;
pub mod state;

pub use rpc::{
    GetMapBody, GetMapReq, GetMapResp, KvGetReq, KvGetResp, KvListReq, KvListResp, LeaseGetReq,
    LeaseGetResp, LeaseListReq, LeaseListResp,
};

pub const DEFAULT_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(4 * 1024 * 1024),
    nesting_limit: 64,
};

pub const PACKED_READER_OPTIONS: ReaderOptions = ReaderOptions {
    traversal_limit_in_words: Some(4 * 1024 * 1024),
    nesting_limit: 64,
};

/// Explicit upper bound for small/medium Cap'n Proto lists before allocating.
pub const MAX_LIST_LEN: usize = 4096;
/// Explicit upper bound for nodes in a `ClusterMap` or `MapDelta`.
pub const MAX_NODES: usize = 65_536;
/// Explicit upper bound for devices per node.
pub const MAX_DEVICES_PER_NODE: usize = 1024;
/// Explicit upper bound for pools in a `ClusterMap` or `MapDelta`.
pub const MAX_POOLS: usize = 65_536;
/// Explicit upper bound for acting overrides in a `ClusterMap` or `MapDelta`.
pub const MAX_ACTING_OVERRIDES: usize = 65_536;
/// Explicit upper bound for KV entries in a `CnodeState` snapshot.
pub const MAX_KV_ENTRIES: usize = 1_048_576;
/// Explicit upper bound for lease records in a `CnodeState` snapshot.
pub const MAX_LEASES: usize = 262_144;

pub(crate) fn capnp_err(msg: impl Into<String>) -> MapError {
    MapError::ProtoDecode(msg.into())
}

pub(crate) fn check_list_len(len: u32, max: usize, field: &str) -> Result<usize, MapError> {
    let n = len as usize;
    if n > max {
        return Err(capnp_err(format!(
            "{field} list length {n} exceeds limit {max}"
        )));
    }
    Ok(n)
}

pub(crate) fn encode_unpacked(msg: &Builder<HeapAllocator>) -> Vec<u8> {
    serialize::write_message_to_words(msg)
}

pub(crate) fn read_unpacked(
    mut bytes: &[u8],
) -> Result<capnp::message::Reader<capnp::serialize::BufferSegments<&[u8]>>, MapError> {
    serialize::read_message_from_flat_slice(&mut bytes, DEFAULT_READER_OPTIONS)
        .map_err(|e| capnp_err(format!("capnp read: {e}")))
}

pub(crate) fn encode_packed(msg: &Builder<HeapAllocator>) -> Vec<u8> {
    let mut out = Vec::new();
    serialize_packed::write_message(&mut out, msg)
        .expect("capnp serialize_packed::write_message to Vec cannot fail");
    out
}

pub(crate) fn read_packed(
    mut bytes: &[u8],
) -> Result<capnp::message::Reader<capnp::serialize::OwnedSegments>, MapError> {
    serialize_packed::read_message(&mut bytes, PACKED_READER_OPTIONS)
        .map_err(|e| capnp_err(format!("capnp unpack: {e}")))
}

pub(crate) fn read_text(res: Result<capnp::text::Reader<'_>, capnp::Error>) -> Result<String, MapError> {
    res.map_err(|e| capnp_err(e.to_string()))?
        .to_str()
        .map(|s| s.to_owned())
        .map_err(|e| capnp_err(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cnode_capnp as cp;
    use crate::kv::{KvCompare, KvEntry, KvOp, LeaseRecord};
    use crate::map::{
        ClusterMap, CnodeCommand, DeviceRecord, DeviceState, DriveCaps, FailureDomain, NodeState,
        PoolPolicy, ProtectionSpec, RdmaCaps, RdmaTransport, MAX_POOL_PG_COUNT,
    };
    use crate::state::{CnodeState, ProposeEnvelope, MAX_APPLIED_PROPOSALS};
    use crate::wire::{CnodeStatus, ConfChangeReq, MORZE_PROTOCOL_VERSION};
    use morze_placement::{DeviceClass, DomainConstraint, FlushPolicy};

    fn sample_policy() -> PoolPolicy {
        PoolPolicy {
            device_class: Some(DeviceClass::Nvme),
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::Durable { commit_ms: 10 },
            default_protection: ProtectionSpec::Replicate { n: 3, w: 2 },
            allowed_protections: vec![ProtectionSpec::Replicate { n: 3, w: 2 }],
            max_bytes: Some(1 << 40),
            domain_constraints: vec![DomainConstraint::max_one("rack")],
            is_meta: true,
        }
    }

    fn sample_state() -> CnodeState {
        let mut st = CnodeState::new(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
        st.apply_envelope(ProposeEnvelope {
            client_id: 0x1010_2020_3030_4040_5050_6060_7070_8080,
            proposal_seq: 1,
            command: CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "10.0.0.1:8000".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
                devices: vec![DeviceRecord {
                    device_id: 10,
                    udp_port: 9010,
                    caps: DriveCaps {
                        device_class: DeviceClass::Nvme,
                        alloc_unit_bytes: 4 * 1024 * 1024,
                        lanes: 4,
                    },
                    shard_count: 8,
                    capacity_bytes: 1024 * 1024 * 1024,
                    used_bytes: 4096,
                    state: DeviceState::In,
                    rdma: Some(RdmaCaps {
                        transport: RdmaTransport::RoceV2,
                        gid: [1; 16],
                        lid: 7,
                        mtu: 4096,
                        max_mr_bytes: 1 << 30,
                        device_name: "rxe0".to_string(),
                    }),
                }],
                lease_until_ms: 5000,
            },
        })
        .unwrap();
        st.apply_envelope(ProposeEnvelope {
            client_id: 0x1010_2020_3030_4040_5050_6060_7070_8080,
            proposal_seq: 2,
            command: CnodeCommand::CreatePool {
                pool_id: 1,
                name: "meta".to_string(),
                policy: sample_policy(),
                pg_count: 16,
            },
        })
        .unwrap();
        st.apply(CnodeCommand::SetActingOverride {
            pool_id: 1,
            pg_id: 3,
            devices: vec![10],
        })
        .unwrap();
        st.apply(CnodeCommand::AcquireLease {
            key: "l/1".to_string(),
            owner: 1,
            lease_until_ms: 9000,
            now_ms: 1000,
            ttl_ms: 0,
        })
        .unwrap();
        st.apply(CnodeCommand::KvTxn {
            compares: vec![],
            ops: vec![KvOp::Put {
                key: "k/1".to_string(),
                value: vec![0, 1, 2, 255],
                lease_key: Some("l/1".to_string()),
            }],
            now_ms: 1000,
        })
        .unwrap();
        st
    }

    #[test]
    fn state_and_map_capnp_roundtrip() {
        let st = sample_state();
        let st_bytes = st.to_capnp_packed();
        let st_dec = CnodeState::from_capnp_packed(&st_bytes).unwrap();
        assert_eq!(st_dec, st);

        let map_bytes = st.map.to_capnp();
        let map_dec = ClusterMap::from_capnp(&map_bytes).unwrap();
        assert_eq!(map_dec, st.map);
    }

    #[test]
    fn propose_envelope_capnp_roundtrip() {
        let env = ProposeEnvelope {
            client_id: 0xfedc_ba98_7654_3210_0123_4567_89ab_cdef,
            proposal_seq: 42,
            command: CnodeCommand::CreatePool {
                pool_id: 5,
                name: "data".to_string(),
                policy: sample_policy(),
                pg_count: 64,
            },
        };
        assert_eq!(ProposeEnvelope::from_capnp(&env.to_capnp()).unwrap(), env);
        assert_eq!(
            ProposeEnvelope::from_capnp_packed(&env.to_capnp_packed()).unwrap(),
            env
        );
    }

    #[test]
    fn decode_rejects_invalid_pg_count_in_pool_and_create_pool() {
        for bad in [0u64, 10, MAX_POOL_PG_COUNT * 2] {
            // ClusterMap containing a Pool with invalid pg_count.
            let mut map = ClusterMap::new(1);
            map.pools.insert(
                1,
                crate::map::Pool {
                    pool_id: 1,
                    name: "bad".to_string(),
                    policy: sample_policy(),
                    pg_count: bad,
                },
            );
            let err = ClusterMap::from_capnp(&map.to_capnp()).unwrap_err();
            assert!(
                matches!(err, MapError::InvalidPgCount(v) if v == bad),
                "expected InvalidPgCount({bad}), got {err:?}"
            );

            // CnodeCommand::CreatePool with invalid pg_count.
            let cmd = CnodeCommand::CreatePool {
                pool_id: 1,
                name: "bad".to_string(),
                policy: sample_policy(),
                pg_count: bad,
            };
            assert!(matches!(
                CnodeCommand::from_capnp(&cmd.to_capnp()),
                Err(MapError::InvalidPgCount(v)) if v == bad
            ));
            assert!(matches!(
                CnodeCommand::from_capnp_packed(&cmd.to_capnp_packed()),
                Err(MapError::InvalidPgCount(v)) if v == bad
            ));
        }
    }

    #[test]
    fn decode_rejects_oversized_lists_and_malformed_frames() {
        // Oversized acting_overrides.devices list (> MAX_LIST_LEN).
        let mut msg = Builder::new_default();
        let root = msg.init_root::<cp::cnode_command::Builder<'_>>();
        let mut so = root.init_set_acting_override();
        so.set_pool_id(1);
        so.set_pg_id(0);
        so.init_devices((MAX_LIST_LEN + 1) as u32);
        let bytes = encode_unpacked(&msg);
        assert!(matches!(
            CnodeCommand::from_capnp(&bytes),
            Err(MapError::ProtoDecode(_))
        ));

        // Oversized appliedProposals list in CnodeState snapshot.
        let mut smsg = Builder::new_default();
        let mut sroot = smsg.init_root::<cp::cnode_state::Builder<'_>>();
        let mut m = sroot.reborrow().init_map();
        m.set_cluster_uuid(&[0u8; 16]);
        sroot.init_applied_proposals((MAX_APPLIED_PROPOSALS + 1) as u32);
        let sbytes = encode_packed(&smsg);
        assert!(matches!(
            CnodeState::from_capnp_packed(&sbytes),
            Err(MapError::ProtoDecode(_))
        ));

        // Truncated / garbage frames.
        assert!(ClusterMap::from_capnp(&[]).is_err());
        assert!(ClusterMap::from_capnp(b"not-capnp").is_err());
        assert!(CnodeCommand::from_capnp(&[]).is_err());
        assert!(ProposeEnvelope::from_capnp(&[]).is_err());
        assert!(CnodeState::from_capnp_packed(&[]).is_err());
    }

    #[test]
    fn commands_and_wire_capnp_roundtrip() {
        let cmds = vec![
            CnodeCommand::RegisterNode {
                node_id: 7,
                addr: "10.0.0.7:8000".to_string(),
                failure_domain: FailureDomain(vec![("zone".to_string(), "z1".to_string())]),
                devices: vec![DeviceRecord {
                    device_id: 42,
                    udp_port: 9042,
                    caps: DriveCaps {
                        device_class: DeviceClass::Zns,
                        alloc_unit_bytes: 2 * 1024 * 1024,
                        lanes: 2,
                    },
                    shard_count: 4,
                    capacity_bytes: 1 << 32,
                    used_bytes: 8192,
                    state: DeviceState::Degraded,
                    rdma: None,
                }],
                lease_until_ms: 12345,
            },
            CnodeCommand::Heartbeat {
                node_id: 7,
                lease_until_ms: 23456,
                device_used: vec![(42, 16384)],
            },
            CnodeCommand::ExpireLeases {
                now_ms: 1234,
                down_out_grace_ms: 300_000,
            },
            CnodeCommand::SetNodeState {
                node_id: 7,
                state: NodeState::Draining,
            },
            CnodeCommand::SetDeviceState {
                node_id: 7,
                device_id: 42,
                state: DeviceState::Out,
            },
            CnodeCommand::CreatePool {
                pool_id: 2,
                name: "ec-pool".to_string(),
                policy: PoolPolicy {
                    device_class: None,
                    failure_domain_level: "host".to_string(),
                    flush_policy: FlushPolicy::Delayed { max_ms: 50 },
                    default_protection: ProtectionSpec::Ec {
                        k: 4,
                        m: 2,
                        stripe_unit: 65536,
                    },
                    allowed_protections: vec![ProtectionSpec::Ec {
                        k: 4,
                        m: 2,
                        stripe_unit: 65536,
                    }],
                    max_bytes: None,
                    domain_constraints: vec![],
                    is_meta: false,
                },
                pg_count: 32,
            },
            CnodeCommand::SetActingOverride {
                pool_id: 2,
                pg_id: 1,
                devices: vec![42, 43],
            },
            CnodeCommand::ClearActingOverride {
                pool_id: 2,
                pg_id: 1,
            },
            CnodeCommand::AcquireLease {
                key: "l/1".to_string(),
                owner: 7,
                lease_until_ms: 9999,
                now_ms: 1000,
                ttl_ms: 8999,
            },
            CnodeCommand::RenewLease {
                key: "l/1".to_string(),
                owner: 7,
                expected_epoch: 1,
                lease_until_ms: 12000,
                now_ms: 2000,
                ttl_ms: 10000,
            },
            CnodeCommand::ReleaseLease {
                key: "l/1".to_string(),
                owner: 1,
                lease_epoch: 2,
            },
            CnodeCommand::KvTxn {
                compares: vec![
                    KvCompare::Exists("a".to_string()),
                    KvCompare::NotExists("b".to_string()),
                    KvCompare::VersionEq {
                        key: "c".to_string(),
                        version: 3,
                    },
                    KvCompare::LeaseEpochEq {
                        lease_key: "l/1".to_string(),
                        epoch: 2,
                    },
                ],
                ops: vec![
                    KvOp::Put {
                        key: "a".to_string(),
                        value: vec![1, 2, 3],
                        lease_key: Some("l/1".to_string()),
                    },
                    KvOp::Delete {
                        key: "k/1".to_string(),
                    },
                ],
                now_ms: 1234,
            },
            CnodeCommand::NoOp,
        ];
        for cmd in cmds {
            assert_eq!(CnodeCommand::from_capnp(&cmd.to_capnp()).unwrap(), cmd);
            assert_eq!(
                CnodeCommand::from_capnp_packed(&cmd.to_capnp_packed()).unwrap(),
                cmd
            );
        }

        let status = CnodeStatus {
            node_id: 1,
            role: "Leader".to_string(),
            leader_id: 1,
            leader_addr: Some("127.0.0.1:7000".to_string()),
            term: 3,
            commit_index: 10,
            applied_index: 10,
            map_epoch: 4,
            nodes: 3,
            pools: 2,
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        assert_eq!(CnodeStatus::from_capnp(&status.to_capnp()).unwrap(), status);

        let cc_add = ConfChangeReq::AddVoter {
            id: 4,
            addr: "127.0.0.1:7004".to_string(),
        };
        assert_eq!(
            ConfChangeReq::from_capnp(&cc_add.to_capnp()).unwrap(),
            cc_add
        );
        let cc_rm = ConfChangeReq::RemoveVoter { id: 4 };
        assert_eq!(
            ConfChangeReq::from_capnp(&cc_rm.to_capnp()).unwrap(),
            cc_rm
        );

        let gm = GetMapReq {
            since_epoch: 42,
            chunk_offset: 1024,
            max_chunk_bytes: 512 * 1024,
            expected_epoch: 43,
        };
        assert_eq!(GetMapReq::from_capnp(&gm.to_capnp()).unwrap(), gm);

        let gmr_unchanged = GetMapResp {
            map_epoch: 42,
            body: GetMapBody::Unchanged,
        };
        assert_eq!(
            GetMapResp::from_capnp(&gmr_unchanged.to_capnp()).unwrap(),
            gmr_unchanged
        );

        let gmr_chunk = GetMapResp {
            map_epoch: 43,
            body: GetMapBody::Chunk {
                offset: 512,
                total_bytes: 2048,
                has_more: true,
                data: vec![7, 8, 9, 10],
            },
        };
        assert_eq!(
            GetMapResp::from_capnp(&gmr_chunk.to_capnp()).unwrap(),
            gmr_chunk
        );

        let mut delta_st = CnodeState::new(99);
        let (_, d1) = delta_st
            .apply_with_delta(CnodeCommand::RegisterNode {
                node_id: 1,
                addr: "10.0.0.1:8000".to_string(),
                failure_domain: FailureDomain(vec![("rack".to_string(), "r1".to_string())]),
                devices: vec![DeviceRecord {
                    device_id: 10,
                    udp_port: 9010,
                    caps: DriveCaps {
                        device_class: DeviceClass::Nvme,
                        alloc_unit_bytes: 4 * 1024 * 1024,
                        lanes: 4,
                    },
                    shard_count: 8,
                    capacity_bytes: 1024 * 1024 * 1024,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                }],
                lease_until_ms: 5000,
            })
            .unwrap();
        let d1 = d1.expect("register node produces delta");
        let base_map = delta_st.map.clone();
        let (_, d2) = delta_st
            .apply_with_delta(CnodeCommand::SetDeviceState {
                node_id: 1,
                device_id: 10,
                state: DeviceState::Out,
            })
            .unwrap();
        let d2 = d2.expect("set device state produces delta");
        let gmr_deltas = GetMapResp {
            map_epoch: delta_st.map.map_epoch,
            body: GetMapBody::Deltas(vec![d1.clone(), d2.clone()]),
        };
        assert_eq!(
            GetMapResp::from_capnp(&gmr_deltas.to_capnp()).unwrap(),
            gmr_deltas
        );

        let mut rebuilt = ClusterMap::new(99);
        rebuilt.apply_delta(&d1).unwrap();
        assert_eq!(rebuilt, base_map);
        rebuilt.apply_delta(&d2).unwrap();
        assert_eq!(rebuilt, delta_st.map);
        assert!(rebuilt.apply_delta(&d1).is_err());

        let kg = KvGetReq {
            key: "k/1".to_string(),
        };
        assert_eq!(KvGetReq::from_capnp(&kg.to_capnp()).unwrap(), kg);

        let kv_entry = (
            "k/1".to_string(),
            KvEntry {
                value: vec![1, 2, 3],
                version: 5,
                lease_key: Some("l/1".to_string()),
            },
        );
        let kgr_some = KvGetResp {
            entry: Some(kv_entry.clone()),
        };
        assert_eq!(KvGetResp::from_capnp(&kgr_some.to_capnp()).unwrap(), kgr_some);
        let kgr_none = KvGetResp { entry: None };
        assert_eq!(KvGetResp::from_capnp(&kgr_none.to_capnp()).unwrap(), kgr_none);

        let kl = KvListReq {
            prefix: "k/".to_string(),
            cursor: "k/0".to_string(),
            limit: 128,
        };
        assert_eq!(KvListReq::from_capnp(&kl.to_capnp()).unwrap(), kl);
        let klr = KvListResp {
            entries: vec![kv_entry],
            has_more: true,
            next_cursor: "k/1".to_string(),
        };
        assert_eq!(KvListResp::from_capnp(&klr.to_capnp()).unwrap(), klr);

        let lg = LeaseGetReq {
            key: "l/1".to_string(),
        };
        assert_eq!(LeaseGetReq::from_capnp(&lg.to_capnp()).unwrap(), lg);
        let lease_rec = LeaseRecord {
            key: "l/1".to_string(),
            owner: Some(9),
            lease_epoch: 3,
            lease_until_ms: 9999,
        };
        let lgr_some = LeaseGetResp {
            record: Some(lease_rec.clone()),
        };
        assert_eq!(
            LeaseGetResp::from_capnp(&lgr_some.to_capnp()).unwrap(),
            lgr_some
        );
        let lgr_none = LeaseGetResp { record: None };
        assert_eq!(
            LeaseGetResp::from_capnp(&lgr_none.to_capnp()).unwrap(),
            lgr_none
        );

        let ll = LeaseListReq {
            prefix: "l/".to_string(),
            cursor: "l/0".to_string(),
            limit: 64,
        };
        assert_eq!(LeaseListReq::from_capnp(&ll.to_capnp()).unwrap(), ll);
        let llr = LeaseListResp {
            records: vec![lease_rec],
            has_more: true,
            next_cursor: "l/1".to_string(),
        };
        assert_eq!(LeaseListResp::from_capnp(&llr.to_capnp()).unwrap(), llr);
    }

    #[test]
    fn check_protocol_version() {
        let status = CnodeStatus {
            node_id: 1,
            role: "leader".to_string(),
            leader_id: 1,
            leader_addr: None,
            term: 1,
            commit_index: 0,
            applied_index: 0,
            map_epoch: 0,
            nodes: 1,
            pools: 0,
            protocol_version: MORZE_PROTOCOL_VERSION,
        };
        assert_eq!(
            CnodeStatus::from_capnp(&status.to_capnp())
                .unwrap()
                .protocol_version,
            MORZE_PROTOCOL_VERSION
        );

        let legacy = CnodeStatus {
            protocol_version: 0,
            ..status.clone()
        };
        assert_eq!(
            CnodeStatus::from_capnp(&legacy.to_capnp())
                .unwrap()
                .protocol_version,
            MORZE_PROTOCOL_VERSION
        );

        let future = CnodeStatus {
            protocol_version: 42,
            ..status
        };
        assert_eq!(
            CnodeStatus::from_capnp(&future.to_capnp())
                .unwrap()
                .protocol_version,
            42
        );
    }

    #[test]
    fn packed_read_rejects_huge_segment_header() {
        let huge_segment = [0x80u8, 0x10];
        assert!(matches!(
            read_packed(&huge_segment),
            Err(MapError::ProtoDecode(_))
        ));
        let huge_count = [0x08u8, 0x01];
        assert!(matches!(
            read_packed(&huge_count),
            Err(MapError::ProtoDecode(_))
        ));
    }
}
