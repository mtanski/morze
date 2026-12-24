//! End-to-end tests for [`FiberFsReactor`] / [`FiberFsClient`] and [`TokioFsClient`]
//! against real `ExtentFs` (`snode --device`) + `lfsnode` + `cnode` processes.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use cnode::map::ProtectionSpec;
use common::{now_ms, TestCluster};
use morze_fs_client::{FiberFsReactor, FsClientError};
use morze_lfs_proto::model::{DirSettings, FsProtectionSpec};

fn drive_until_done<R: 'static>(
    reactor: &mut FiberFsReactor<R>,
    expected: usize,
    timeout: Duration,
) -> Vec<R> {
    let deadline = Instant::now() + timeout;
    let mut results = Vec::with_capacity(expected);
    while results.len() < expected {
        reactor.drive_once(now_ms());
        reactor.drain_finished(&mut results);
        if results.len() < expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for fibers: got {}/{expected}, pending={}",
                results.len(),
                reactor.pending_count()
            );
            std::thread::yield_now();
        }
    }
    assert_eq!(reactor.pending_count(), 0);
    results
}

#[test]
fn e2e_fiber_fs_crud_reflink_and_ec42_degraded_read() {
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let mut c = TestCluster::spawn("fiber-fs", 6, 1, 10_000, vec![rep32, ec42]);
    c.fs.init_root(1).expect("init_root");
    let map = c.cnode_client.get_map(0).expect("get_map");

    // Share one laneio::Ring across cnode, snode, and lfsnode inside FiberFsReactor.
    let ring = Arc::new(laneio::Ring::new(512, 2048).expect("create shared ring"));
    let mut reactor: FiberFsReactor<Result<(), FsClientError>> =
        FiberFsReactor::on_ring(&c.anchor, map, ring)
            .expect("FiberFsReactor::on_ring")
            .with_timeout_ms(5_000);

    let ec_payload: Vec<u8> = (0..(48 * 1024 + 17))
        .map(|i| ((i * 37 + 11) & 0xFF) as u8)
        .collect();
    let ec_payload_for_write = ec_payload.clone();
    let ec_payload_for_check = ec_payload.clone();

    reactor.spawn(
        move |fs| {
            // Replicated directory + CRUD + reflink + readdir + unlink.
            fs.mkdir("/fib", None)?;
            fs.create("/fib/a.bin", None)?;
            let data = b"hello from FiberFsClient!".to_vec();
            let written = fs.write_file("/fib/a.bin", &data)?;
            assert_eq!(written, data.len() as u64);
            assert_eq!(fs.read_file("/fib/a.bin")?, data);
            assert_eq!(fs.read_range("/fib/a.bin", 6, 4)?, b"from");

            // Reflink full + slice.
            fs.reflink("/fib/a.bin", "/fib/a-clone.bin", 0, None)?;
            fs.reflink("/fib/a.bin", "/fib/a-slice.bin", 11, Some(13))?;
            assert_eq!(fs.read_file("/fib/a-clone.bin")?, data);
            assert_eq!(fs.read_file("/fib/a-slice.bin")?, b"FiberFsClient");

            // Readdir must contain all three entries.
            let entries = fs.readdir("/fib")?;
            let names: Vec<&str> = entries.iter().map(|(n, _)| n.as_str()).collect();
            assert!(names.contains(&"a.bin"));
            assert!(names.contains(&"a-clone.bin"));
            assert!(names.contains(&"a-slice.bin"));

            // Unlink original; reflinks remain readable.
            fs.unlink("/fib/a.bin")?;
            assert_eq!(fs.read_file("/fib/a-clone.bin")?, data);
            assert_eq!(fs.read_file("/fib/a-slice.bin")?, b"FiberFsClient");

            // EC (4,2) directory: write directly via FiberFsClient.
            fs.mkdir(
                "/ec",
                Some(DirSettings {
                    pool_id: Some(1),
                    default_protection: Some(FsProtectionSpec::Ec {
                        k: 4,
                        m: 2,
                        stripe_unit: 4096,
                    }),
                    ..Default::default()
                }),
            )?;
            fs.create("/ec/blob.bin", None)?;
            let ec_written = fs.write_file("/ec/blob.bin", &ec_payload_for_write)?;
            assert_eq!(ec_written, ec_payload_for_write.len() as u64);
            assert_eq!(fs.read_file("/ec/blob.bin")?, ec_payload_for_write);
            assert_eq!(
                fs.read_range("/ec/blob.bin", 4090, 32)?,
                &ec_payload_for_write[4090..4122]
            );
            Ok(())
        },
        now_ms(),
    );

    let res = drive_until_done(&mut reactor, 1, Duration::from_secs(20));
    assert!(res[0].is_ok(), "fiber CRUD/write failed: {:?}", res[0]);

    // Kill 2 snodes: EC(4,2) must recover transparently inside FiberFsClient!
    c.snodes.kill_index(5);
    c.snodes.kill_index(4);

    reactor.spawn(
        move |fs| {
            let full = fs.read_file("/ec/blob.bin")?;
            assert_eq!(full, ec_payload_for_check);
            let slice = fs.read_range("/ec/blob.bin", 12_345, 5_000)?;
            assert_eq!(slice, &ec_payload_for_check[12_345..17_345]);
            Ok(())
        },
        now_ms(),
    );

    let res2 = drive_until_done(&mut reactor, 1, Duration::from_secs(20));
    assert!(
        res2[0].is_ok(),
        "fiber EC(4,2) degraded read failed: {:?}",
        res2[0]
    );
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn e2e_tokio_fs_crud_reflink_and_seal() {
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let mut c = TestCluster::spawn("tokio-fs", 3, 1, 10_000, vec![rep32]);
    c.fs.init_root(1).expect("init_root");

    let tfs = morze_fs_client::TokioFsClient::from_anchor(&c.anchor)
        .await
        .expect("TokioFsClient::from_anchor");

    tfs.mkdir("/tk", None).await.expect("mkdir /tk");
    tfs.mkdir("/tk/empty", None).await.expect("mkdir /tk/empty");
    tfs.create("/tk/item.bin", None).await.expect("create");
    let data = b"hello from TokioFsClient!".to_vec();
    assert_eq!(tfs.write_file("/tk/item.bin", &data).await.unwrap(), data.len() as u64);
    assert_eq!(tfs.read_file("/tk/item.bin").await.unwrap(), data);
    assert_eq!(tfs.read_range("/tk/item.bin", 11, 13).await.unwrap(), b"TokioFsClient");
    tfs.seal_file("/tk/item.bin").await.expect("seal_file");
    assert!(tfs.lookup("/tk/item.bin").await.unwrap().is_some());
    assert_eq!(tfs.stat("/tk/item.bin").await.unwrap().meta.size, data.len() as u64);

    tfs.reflink("/tk/item.bin", "/tk/clone.bin", 0, None)
        .await
        .expect("reflink");
    assert_eq!(tfs.read_file("/tk/clone.bin").await.unwrap(), data);

    let names: Vec<String> = tfs
        .readdir("/tk")
        .await
        .expect("readdir")
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert!(names.contains(&"item.bin".to_string()));
    assert!(names.contains(&"clone.bin".to_string()));

    tfs.unlink("/tk/item.bin").await.expect("unlink");
    assert_eq!(tfs.read_file("/tk/clone.bin").await.unwrap(), data);
    tfs.rmdir("/tk/empty").await.expect("rmdir");
}
