//! End-to-end mixed-encoding re-encoding tests on real `ExtentFs` (`snode --device`) processes.

mod common;

use cnode::map::ProtectionSpec;
use common::TestCluster;
use lfsnode_server::model::FsProtectionSpec;
use lfsnode_server::{check_cluster, CnodeCoordClient, SnodeShardStore};
use morze_fs_client::PENDING_GC_PREFIX;

#[test]
fn e2e_mixed_pool_reencode_rep_to_ec42_and_ulrc321() {
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };

    // 6 real ExtentFs snodes support Replicate(3,2), EC(4,2), and ULRC(3,2,1).
    let mut c = TestCluster::spawn("ec-ulrc", 6, 1, 10_000, vec![rep32, ec42, ulrc321]);
    c.fs.init_root(1).expect("init_root");

    // 1. Write /cold.ec under default Replicate(3,2) and re-encode to EC(4,2).
    c.fs.create("/cold.ec", None).expect("create /cold.ec");
    let ec_payload: Vec<u8> = (0..(50 * 1024))
        .map(|i| ((i * 31 + 7) & 0xFF) as u8)
        .collect();
    assert_eq!(
        c.fs.write_append("/cold.ec", &ec_payload).unwrap(),
        ec_payload.len() as u64
    );
    let ec_before = c.fs.stat("/cold.ec").expect("stat /cold.ec before");
    let old_ec_cid = ec_before.extents[0].chunk_id;

    c.fs.reencode_file("/cold.ec", ec42)
        .expect("reencode /cold.ec to ec42");
    let ec_after = c.fs.stat("/cold.ec").expect("stat /cold.ec after");
    assert_eq!(ec_after.extents.len(), 1);
    assert_eq!(
        ec_after.extents[0].protection,
        FsProtectionSpec::Ec {
            k: 4,
            m: 2,
            stripe_unit: 4096,
        }
    );
    assert_ne!(ec_after.extents[0].chunk_id, old_ec_cid);
    assert_eq!(
        cnode::chunk_kind(ec_after.extents[0].chunk_id),
        cnode::ChunkKind::ColdPack
    );
    assert!(
        c.fs.snode_mut()
            .get_protected(1, old_ec_cid, &rep32)
            .is_err(),
        "old replicated chunk for /cold.ec must be deleted"
    );

    // 2. Write /cold.ulrc under default Replicate(3,2) and re-encode to ULRC(3,2,1).
    c.fs.create("/cold.ulrc", None).expect("create /cold.ulrc");
    let ulrc_payload: Vec<u8> = (0..(64 * 1024 + 13))
        .map(|i| ((i * 29 + 5) & 0xFF) as u8)
        .collect();
    assert_eq!(
        c.fs.write_append("/cold.ulrc", &ulrc_payload).unwrap(),
        ulrc_payload.len() as u64
    );
    let ulrc_before = c.fs.stat("/cold.ulrc").expect("stat /cold.ulrc before");
    let old_ulrc_cid = ulrc_before.extents[0].chunk_id;

    c.fs.reencode_file("/cold.ulrc", ulrc321)
        .expect("reencode /cold.ulrc to ulrc321");
    let ulrc_after = c.fs.stat("/cold.ulrc").expect("stat /cold.ulrc after");
    assert_eq!(ulrc_after.extents.len(), 1);
    assert_eq!(
        ulrc_after.extents[0].protection,
        FsProtectionSpec::UniformLrc {
            k: 3,
            l: 2,
            g: 1,
            stripe_unit: 4096,
        }
    );
    assert_ne!(ulrc_after.extents[0].chunk_id, old_ulrc_cid);
    assert_eq!(
        cnode::chunk_kind(ulrc_after.extents[0].chunk_id),
        cnode::ChunkKind::ColdPack
    );
    assert!(
        c.fs.snode_mut()
            .get_protected(1, old_ulrc_cid, &rep32)
            .is_err(),
        "old replicated chunk for /cold.ulrc must be deleted"
    );

    // 3. Exercise resume_pending_gc idempotency with absent EC and ULRC tombstones.
    for (absent_cid, prot) in [
        (
            0x0EC0_0000_0000_0001_u128,
            FsProtectionSpec::Ec {
                k: 4,
                m: 2,
                stripe_unit: 4096,
            },
        ),
        (
            0x01C0_0000_0000_0002_u128,
            FsProtectionSpec::UniformLrc {
                k: 3,
                l: 2,
                g: 1,
                stripe_unit: 4096,
            },
        ),
    ] {
        let val = serde_json::to_vec(&serde_json::json!({
            "pool_id": 1,
            "chunk_id": absent_cid,
            "protection": prot,
        }))
        .unwrap();
        c.fs.put_kv(&format!("{PENDING_GC_PREFIX}1/{absent_cid:032x}"), &val)
            .expect("seed absent coded pending_gc");
    }
    assert_eq!(c.fs.resume_pending_gc().expect("resume coded pending_gc"), 2);
    assert!(c.cnode_client.kv_list(PENDING_GC_PREFIX).unwrap().is_empty());

    // 4. Verify fsck is clean while all 6 snodes are healthy.
    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck reported issues: {report:?}");

    // 5. Kill 2 snodes: EC(4,2) tolerates any 2 losses and ULRC(3,2,1) tolerates t_min = g+1 = 2.
    c.snodes.kill_index(5);
    c.snodes.kill_index(4);

    assert_eq!(
        c.fs.read_file("/cold.ec")
            .expect("read /cold.ec with 2 snodes down"),
        ec_payload
    );
    assert_eq!(
        c.fs.read_file("/cold.ulrc")
            .expect("read /cold.ulrc with 2 snodes down"),
        ulrc_payload
    );
}
