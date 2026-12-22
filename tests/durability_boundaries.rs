//! Gate G7 durability fault-injection tests for `hypercore-storage-rs`.
//!
//! Covers rust-storage #1 at the `Store` adapter layer:
//! - Under `tinyrocks-backend`, injects real file/sync/dir/unlink faults through
//!   `tinyrocks::fault_injection` beneath `Store`, verifying physical sync-before-unlink
//!   ordering, power-loss crash-image replay, write poisoning after real WAL sync failure,
//!   fallible `Store::flush()` error propagation, and best-effort `Store::close()` syncing
//!   WAL and waking waiters.
//! - Under both `tinyrocks-backend` and `rocksdb-backend`, verifies `Store::flush()` and
//!   `Store::suspend()` error propagation, best-effort `Store::close()` WAL sync and waiter
//!   wakeups, and `CoreStorage::flush()` / `Store::compact()` fault boundaries via
//!   `durability_hook`.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use bytes::Bytes;
use hypercore_storage::durability_hook::{BackendEvent, FaultAction, install_hook};
use hypercore_storage::{CoreHead, CreateCore, Error, Node, Store};
use tempfile::tempdir;

fn make_core(seed: u8) -> CreateCore {
    CreateCore {
        key: [seed; 32],
        discovery_key: [seed.wrapping_add(100); 32],
        ..Default::default()
    }
}

#[cfg(feature = "tinyrocks-backend")]
mod tinyrocks_real_io {
    use std::cell::RefCell;
    use std::collections::{BTreeMap, HashSet};
    use std::fs;
    use std::io::ErrorKind;
    use std::path::{Path, PathBuf};
    use std::rc::Rc;

    use bytes::Bytes;
    use hypercore_storage::{CoreHead, Node, Store, StoreOptions};
    use tempfile::tempdir;
    use tinyrocks::fault_injection::{
        FaultAction as IoFault, IoEvent, IoOp, IoTarget, install_hook as install_io_hook,
    };

    use super::make_core;

    /// Power-loss crash image model tracking `SyncData` file contents, `SyncDir` directory
    /// entries, and immediate `RemoveFile` persistence on the underlying TinyRocks directory.
    struct StorePowerLossModel {
        db_dir: PathBuf,
        durable_files: BTreeMap<String, Vec<u8>>,
        pending_dir_entries: HashSet<String>,
        durable_dir_entries: HashSet<String>,
        snapshots: Vec<(String, BTreeMap<String, Vec<u8>>)>,
    }

    impl StorePowerLossModel {
        fn new(store_dir: &Path) -> Self {
            let mut model = Self {
                db_dir: store_dir.join("db"),
                durable_files: BTreeMap::new(),
                pending_dir_entries: HashSet::new(),
                durable_dir_entries: HashSet::new(),
                snapshots: Vec::new(),
            };
            model.seed_existing_durable();
            model
        }

        fn seed_existing_durable(&mut self) {
            if let Ok(entries) = fs::read_dir(&self.db_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_file()
                        && let Some(name) = path.file_name().and_then(|n| n.to_str())
                        && name != "LOCK"
                        && let Ok(bytes) = fs::read(&path)
                    {
                        self.durable_dir_entries.insert(name.to_string());
                        self.durable_files.insert(name.to_string(), bytes);
                    }
                }
            }
        }

        fn scan_new_entries(&mut self) {
            if let Ok(entries) = fs::read_dir(&self.db_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_file()
                        && let Some(name) = path.file_name().and_then(|n| n.to_str())
                        && name != "LOCK"
                        && !self.durable_dir_entries.contains(name)
                    {
                        self.pending_dir_entries.insert(name.to_string());
                    }
                }
            }
        }

        fn on_event(&mut self, ev: &IoEvent) {
            self.scan_new_entries();
            let name = ev
                .path
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string);
            match ev.op {
                IoOp::SyncData => {
                    if let Some(fname) = name
                        && let Ok(bytes) = fs::read(&ev.path)
                    {
                        self.durable_files.insert(fname.clone(), bytes);
                        if ev.target == IoTarget::Manifest {
                            self.capture_snapshot(&format!("after_manifest_sync:{fname}"));
                        }
                    }
                }
                IoOp::SyncDir => {
                    for fname in self.pending_dir_entries.drain() {
                        self.durable_dir_entries.insert(fname);
                    }
                }
                IoOp::Rename => {
                    if let Some(fname) = name {
                        if let Ok(bytes) = fs::read(self.db_dir.join("CURRENT.tmp")) {
                            self.durable_files.insert(fname.clone(), bytes);
                        }
                        self.pending_dir_entries.insert(fname);
                    }
                }
                IoOp::RemoveFile => {
                    if let Some(fname) = name {
                        self.durable_dir_entries.remove(&fname);
                        self.pending_dir_entries.remove(&fname);
                        self.durable_files.remove(&fname);
                        self.capture_snapshot(&format!("after_unlink:{fname}"));
                    }
                }
                IoOp::Write | IoOp::SetLen => {}
            }
        }

        fn capture_snapshot(&mut self, label: &str) {
            let mut image = BTreeMap::new();
            for fname in &self.durable_dir_entries {
                if let Some(bytes) = self.durable_files.get(fname) {
                    image.insert(fname.clone(), bytes.clone());
                }
            }
            self.snapshots.push((label.to_string(), image));
        }
    }

    fn verify_crash_image(
        image: &BTreeMap<String, Vec<u8>>,
        label: &str,
        dk: &[u8; 32],
        expected_blocks: &[(u64, &[u8])],
        expected_len: u64,
    ) {
        let crash_root = tempdir().expect("crash tempdir");
        let crash_db = crash_root.path().join("db");
        fs::create_dir_all(&crash_db).expect("mkdir db");
        for (fname, bytes) in image {
            fs::write(crash_db.join(fname), bytes).expect("write crash file");
        }
        let reopened = Store::open(crash_root.path())
            .unwrap_or_else(|e| panic!("Store::open failed on crash image {label}: {e}"));
        let core = reopened
            .resume_core(dk)
            .unwrap_or_else(|e| panic!("resume_core failed on {label}: {e}"))
            .unwrap_or_else(|| panic!("core missing in crash image {label}"));
        for &(idx, expected) in expected_blocks {
            assert_eq!(
                core.get_block(idx).expect("get_block").as_deref(),
                Some(expected),
                "crash image {label} lost block {idx}"
            );
        }
        assert_eq!(
            core.get_head().expect("get_head").expect("head").length,
            expected_len,
            "crash image {label} lost head length"
        );
        reopened.close();
    }

    #[test]
    fn bug1_durable_store_flush_and_compact_survive_real_io_power_loss_and_wal_off_stays_relaxed() {
        // 1. Default durable store (wal=true): real TinyRocks I/O during Store::flush and
        //    Store::compact must sync outputs + dir + MANIFEST before unlinking old WAL/SSTs,
        //    and every crash image must preserve acknowledged core blocks and head.
        let dir = tempdir().expect("durable tempdir");
        let store = Store::open(dir.path()).expect("open durable store");
        let create = make_core(10);
        let dk = create.discovery_key;
        let core = store.create_core(create).expect("create_core");

        let blob0 = vec![0xA1u8; 8192];
        let mut tx = core.write();
        tx.put_block(0, Bytes::from(blob0.clone()));
        tx.put_block(1, Bytes::from_static(b"small-1"));
        tx.put_tree_node(Node {
            index: 0,
            size: blob0.len() as u64,
            hash: [0x10; 32],
        });
        tx.set_head(&CoreHead {
            fork: 0,
            length: 2,
            root_hash: [0x10; 32],
            signature: None,
            timestamp: 1000,
        });
        core.flush(tx).expect("flush tx");

        let events: Rc<RefCell<Vec<IoEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let model = Rc::new(RefCell::new(StorePowerLossModel::new(dir.path())));
        {
            let evs = Rc::clone(&events);
            let m = Rc::clone(&model);
            let _guard = install_io_hook(move |ev| {
                evs.borrow_mut().push(ev.clone());
                m.borrow_mut().on_event(ev);
                IoFault::Continue
            });
            store.flush().expect("store.flush");
        }

        let evs = events.borrow();
        let idx_sst_sync = evs
            .iter()
            .position(|e| e.op == IoOp::SyncData && e.target == IoTarget::Sst)
            .expect("durable Store::flush must actually sync SST via TinyRocks");
        let idx_manifest_write = evs
            .iter()
            .position(|e| e.op == IoOp::Write && e.target == IoTarget::Manifest)
            .expect("durable Store::flush must write MANIFEST");
        let idx_manifest_sync = evs
            .iter()
            .enumerate()
            .find(|(i, e)| {
                *i > idx_manifest_write && e.op == IoOp::SyncData && e.target == IoTarget::Manifest
            })
            .map(|(i, _)| i)
            .expect("durable Store::flush must sync MANIFEST");
        let idx_wal_unlink = evs
            .iter()
            .position(|e| e.op == IoOp::RemoveFile && e.target == IoTarget::Wal)
            .expect("durable Store::flush must unlink superseded WAL after MANIFEST sync");
        assert!(idx_sst_sync < idx_manifest_write);
        assert!(idx_manifest_write < idx_manifest_sync);
        assert!(idx_manifest_sync < idx_wal_unlink);
        drop(evs);

        let flush_snaps = std::mem::take(&mut model.borrow_mut().snapshots);
        assert!(!flush_snaps.is_empty());
        for (label, image) in &flush_snaps {
            verify_crash_image(image, label, &dk, &[(0, &blob0), (1, b"small-1")], 2);
        }

        // Write a second batch, flush, and run Store::compact(true) under the power-loss model.
        let blob2 = vec![0xB2u8; 8192];
        let mut tx2 = core.write();
        tx2.put_block(2, Bytes::from(blob2.clone()));
        tx2.set_head(&CoreHead {
            fork: 0,
            length: 3,
            root_hash: [0x20; 32],
            signature: None,
            timestamp: 2000,
        });
        core.flush(tx2).expect("flush tx2");
        model.borrow_mut().seed_existing_durable();
        {
            let m = Rc::clone(&model);
            let _guard = install_io_hook(move |ev| {
                m.borrow_mut().on_event(ev);
                IoFault::Continue
            });
            store.flush().expect("store.flush 2");
            store.compact(true).expect("store.compact");
        }
        let compact_snaps = std::mem::take(&mut model.borrow_mut().snapshots);
        assert!(!compact_snaps.is_empty());
        for (label, image) in &compact_snaps {
            verify_crash_image(
                image,
                label,
                &dk,
                &[(0, &blob0), (1, b"small-1"), (2, &blob2)],
                3,
            );
        }
        store.close();

        // 2. Explicit wal=false cache store keeps relaxed flush ordering (no per-flush sync_data).
        let cache_dir = tempdir().expect("cache tempdir");
        let cache = Store::open_with_options(
            cache_dir.path(),
            StoreOptions {
                wal: false,
                memory: false,
                extra_column_families: Vec::new(),
            },
        )
        .expect("open cache store");
        let c_core = cache.create_core(make_core(11)).expect("create cache core");
        let mut ctx = c_core.write();
        ctx.put_block(0, Bytes::from_static(b"cache-block"));
        c_core.flush(ctx).expect("cache flush tx");

        let cache_syncs: Rc<RefCell<usize>> = Rc::new(RefCell::new(0));
        {
            let syncs = Rc::clone(&cache_syncs);
            let _guard = install_io_hook(move |ev| {
                if matches!(ev.op, IoOp::SyncData | IoOp::SyncDir) {
                    *syncs.borrow_mut() += 1;
                }
                IoFault::Continue
            });
            cache.flush().expect("cache store.flush");
        }
        assert_eq!(
            *cache_syncs.borrow(),
            0,
            "explicit wal=false cache store should skip per-flush fsyncs"
        );
        cache.close();
    }

    #[test]
    fn bug1_store_flush_boundary_and_best_effort_close_sync_wal() {
        // 1. Clean close invokes real WAL SyncData on best-effort shutdown and survives a
        //    power-loss image replay.
        let dir = tempdir().expect("tempdir");
        let store = Store::open(dir.path()).expect("open");
        let create = make_core(12);
        let dk = create.discovery_key;
        let core = store.create_core(create).expect("create_core");

        let mut tx = core.write();
        tx.put_block(0, Bytes::from_static(b"durable-on-close"));
        tx.set_head(&CoreHead {
            fork: 0,
            length: 1,
            root_hash: [0x12; 32],
            signature: None,
            timestamp: 1200,
        });
        core.flush(tx).expect("flush tx");

        let wal_synced = Rc::new(RefCell::new(false));
        let model = Rc::new(RefCell::new(StorePowerLossModel::new(dir.path())));
        {
            let synced = Rc::clone(&wal_synced);
            let m = Rc::clone(&model);
            let _guard = install_io_hook(move |ev| {
                if ev.op == IoOp::SyncData && ev.target == IoTarget::Wal {
                    *synced.borrow_mut() = true;
                }
                m.borrow_mut().on_event(ev);
                IoFault::Continue
            });
            store.close();
        }
        assert!(
            *wal_synced.borrow(),
            "durable Store::close must actually invoke WAL sync_data"
        );
        model.borrow_mut().capture_snapshot("after_close");
        let snaps = std::mem::take(&mut model.borrow_mut().snapshots);
        verify_crash_image(
            &snaps[0].1,
            "after_close",
            &dk,
            &[(0, b"durable-on-close")],
            1,
        );
        drop(store);

        // 2. Callers needing a fallible durable close use Store::flush() first: a real WAL
        //    SyncData failure during flush must return Err and poison subsequent writes, and
        //    best-effort Store::close must still mark the store closed and notify waiters.
        let err_dir = tempdir().expect("err tempdir");
        let err_store = Store::open(err_dir.path()).expect("open err store");
        let mut closed_rx = err_store.closed();
        let err_core = err_store.create_core(make_core(13)).expect("create");
        let mut etx = err_core.write();
        etx.put_block(0, Bytes::from_static(b"fail-close"));
        err_core.flush(etx).expect("flush etx");

        let flush_res = {
            let _guard = install_io_hook(|ev| {
                if ev.op == IoOp::SyncData && ev.target == IoTarget::Wal {
                    return IoFault::Fail(ErrorKind::Other);
                }
                IoFault::Continue
            });
            err_store.flush()
        };
        assert!(
            flush_res.is_err(),
            "Store::flush() must return Err when outgoing WAL sync_data fails"
        );
        let mut post_fail_tx = err_core.write();
        post_fail_tx.put_block(1, Bytes::from_static(b"must-not-land"));
        assert!(
            err_core.flush(post_fail_tx).is_err(),
            "Store must reject writes after Store::flush() WAL sync failure until reopen"
        );
        err_store.close();
        assert!(
            err_store.is_closed(),
            "Store must be marked closed even on sync error"
        );
        assert!(
            *closed_rx.borrow_and_update(),
            "closed() waiters must be notified"
        );
    }

    #[test]
    fn bug1_and_bug2_real_suspend_sync_failure_poisons_store_writes_and_preserves_data() {
        let dir = tempdir().expect("tempdir");
        let store = Store::open(dir.path()).expect("open");
        let create = make_core(14);
        let dk = create.discovery_key;
        let core = store.create_core(create).expect("create_core");

        let mut tx1 = core.write();
        tx1.put_block(0, Bytes::from(vec![0x55u8; 8192]));
        tx1.set_head(&CoreHead {
            fork: 0,
            length: 1,
            root_hash: [0x14; 32],
            signature: None,
            timestamp: 1400,
        });
        core.flush(tx1).expect("flush tx1");

        // Inject real TinyRocks WAL SyncData failure during Store::suspend().
        let suspend_res = {
            let _guard = install_io_hook(|ev| {
                if ev.op == IoOp::SyncData && ev.target == IoTarget::Wal {
                    return IoFault::Fail(ErrorKind::Other);
                }
                IoFault::Continue
            });
            store.suspend()
        };
        assert!(
            suspend_res.is_err(),
            "suspend must fail on real WAL sync error"
        );

        // With the fault cleared, TinyRocks's poisoned write path must reject subsequent writes
        // through Store rather than silently writing without a WAL.
        let mut tx2 = core.write();
        tx2.put_block(1, Bytes::from_static(b"must-not-be-accepted"));
        assert!(
            core.flush(tx2).is_err(),
            "Store must reject writes after a real WAL sync failure until reopen"
        );

        // Fallible Store::flush() still reports the poisoned state; close releases the lock.
        assert!(store.flush().is_err());
        store.close();
        drop(store);

        // Fresh reopen recovers tx1 cleanly and never saw tx2.
        let reopened = Store::open(dir.path()).expect("reopen after poisoned handle");
        let core = reopened.resume_core(&dk).expect("resume").expect("core");
        assert_eq!(
            core.get_block(0).expect("block 0").as_deref(),
            Some(vec![0x55u8; 8192].as_slice())
        );
        assert_eq!(core.get_block(1).expect("block 1"), None);
        reopened.close();
    }

    #[test]
    fn bug1_real_suspend_manifest_sync_failure_preserves_old_wal_and_data() {
        let dir = tempdir().expect("tempdir");
        let store = Store::open(dir.path()).expect("open");
        let create = make_core(15);
        let dk = create.discovery_key;
        let core = store.create_core(create).expect("create_core");

        let mut tx = core.write();
        tx.put_block(0, Bytes::from(vec![0x77u8; 8192]));
        tx.set_head(&CoreHead {
            fork: 0,
            length: 1,
            root_hash: [0x15; 32],
            signature: None,
            timestamp: 1500,
        });
        core.flush(tx).expect("flush tx");

        // During suspend(), flush_wal(true) succeeds, then flush() fails on MANIFEST SyncData.
        let unlinked_wal = Rc::new(RefCell::new(false));
        let res = {
            let unlinked = Rc::clone(&unlinked_wal);
            let _guard = install_io_hook(move |ev| {
                if ev.op == IoOp::RemoveFile && ev.target == IoTarget::Wal {
                    *unlinked.borrow_mut() = true;
                }
                if ev.op == IoOp::SyncData && ev.target == IoTarget::Manifest {
                    return IoFault::Fail(ErrorKind::Other);
                }
                IoFault::Continue
            });
            store.suspend()
        };
        assert!(res.is_err(), "suspend must fail on MANIFEST sync error");
        assert!(
            !*unlinked_wal.borrow(),
            "suspend must not unlink old WAL when MANIFEST sync fails"
        );
        assert!(store.flush().is_err());
        store.close();
        drop(store);

        let reopened = Store::open(dir.path()).expect("reopen after failed suspend flush");
        let core = reopened.resume_core(&dk).expect("resume").expect("core");
        assert_eq!(
            core.get_block(0).expect("block 0").as_deref(),
            Some(vec![0x77u8; 8192].as_slice())
        );
        reopened.close();
    }
}

#[test]
fn adapter_flush_surfaces_errors_and_close_syncs_and_wakes_waiters() {
    let dir = tempdir().expect("tempdir");
    let store = Arc::new(Store::open(dir.path()).expect("open"));
    let create = make_core(1);
    let dk = create.discovery_key;
    let core = store.create_core(create).expect("create_core");

    let mut tx = core.write();
    tx.put_block(0, Bytes::from_static(b"durable-block-0"));
    tx.set_head(&CoreHead {
        fork: 0,
        length: 1,
        root_hash: [0x11; 32],
        signature: None,
        timestamp: 100,
    });
    core.flush(tx).expect("flush tx");

    let flush_res = {
        let _guard = install_hook(|ev| {
            if matches!(ev, BackendEvent::Flush) {
                return FaultAction::Fail;
            }
            FaultAction::Continue
        });
        store.flush()
    };
    assert!(
        flush_res.is_err(),
        "Store::flush() must return flush errors"
    );

    let close_events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&close_events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            if matches!(ev, BackendEvent::FlushWal { sync: true }) {
                return FaultAction::Fail;
            }
            FaultAction::Continue
        });
        store.close();
    }
    assert!(
        close_events
            .borrow()
            .contains(&BackendEvent::FlushWal { sync: true }),
        "Store::close must invoke flush_wal(true) on durable writable stores"
    );
    assert!(store.is_closed());
    drop(store);

    // Reopen read-only and verify data is intact, and read-only close does not call flush_wal.
    let reopened = Store::open_read_only(dir.path()).expect("reopen ro");
    let core = reopened
        .resume_core(&dk)
        .expect("resume_core")
        .expect("core present");
    assert_eq!(
        core.get_block(0).expect("get_block").as_deref(),
        Some(b"durable-block-0".as_slice())
    );
    let ro_events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&ro_events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            FaultAction::Continue
        });
        reopened.close();
    }
    assert!(
        !ro_events
            .borrow()
            .contains(&BackendEvent::FlushWal { sync: true }),
        "read-only Store::close should not call flush_wal(true)"
    );

    // Suspended reader wakes with Error::Closed when Store::close runs.
    let dir2 = tempdir().expect("tempdir 2");
    let store2 = Arc::new(Store::open(dir2.path()).expect("open 2"));
    store2.suspend().expect("suspend");
    let waiting = store2.clone();
    let (tx_done, rx_done) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        tx_done.send(waiting.seed()).expect("send");
    });
    assert!(rx_done.recv_timeout(Duration::from_millis(50)).is_err());
    store2.close();
    assert!(matches!(
        rx_done.recv_timeout(Duration::from_secs(5)).expect("recv"),
        Err(Error::Closed)
    ));
    reader.join().expect("join");
}

#[test]
fn write_batch_and_compact_faults_preserve_acknowledged_state_and_tree_cache() {
    let dir = tempdir().expect("tempdir");
    let store = Store::open(dir.path()).expect("open");
    let create = make_core(3);
    let dk = create.discovery_key;
    let core = store.create_core(create).expect("create_core");

    let node0 = Node {
        index: 0,
        size: 5,
        hash: [0x31; 32],
    };
    let mut tx1 = core.write();
    tx1.put_block(0, Bytes::from_static(b"hello"));
    tx1.put_tree_node(node0);
    tx1.set_head(&CoreHead {
        fork: 0,
        length: 1,
        root_hash: [0x31; 32],
        signature: None,
        timestamp: 301,
    });
    core.flush(tx1).expect("flush tx1");

    // Inject fault on second write_batch -> must fail without polluting tree_cache.
    let node1 = Node {
        index: 2,
        size: 5,
        hash: [0x32; 32],
    };
    let mut tx2 = core.write();
    tx2.put_block(1, Bytes::from_static(b"world"));
    tx2.put_tree_node(node1);
    tx2.set_head(&CoreHead {
        fork: 0,
        length: 2,
        root_hash: [0x32; 32],
        signature: None,
        timestamp: 302,
    });
    let flush2_res = {
        let _guard = install_hook(|ev| {
            if matches!(ev, BackendEvent::WriteBatch) {
                return FaultAction::Fail;
            }
            FaultAction::Continue
        });
        core.flush(tx2)
    };
    assert!(
        flush2_res.is_err(),
        "injected WriteBatch fault must return Err"
    );
    assert_eq!(core.get_tree_node(0).expect("node 0"), Some(node0));
    assert_eq!(
        core.get_tree_node(2).expect("node 2"),
        None,
        "failed WriteBatch must not populate tree_cache"
    );

    // Inject fault on compact -> must return Err without losing tx1.
    let compact_res = {
        let _guard = install_hook(|ev| {
            if matches!(ev, BackendEvent::Compact { .. }) {
                return FaultAction::Fail;
            }
            FaultAction::Continue
        });
        store.compact(true)
    };
    assert!(
        compact_res.is_err(),
        "injected Compact fault must return Err"
    );

    store.close();
    drop(store);

    let reopened = Store::open(dir.path()).expect("reopen");
    let core = reopened
        .resume_core(&dk)
        .expect("resume_core")
        .expect("core");
    assert_eq!(
        core.get_block(0).expect("block 0").as_deref(),
        Some(b"hello".as_slice())
    );
    assert_eq!(core.get_block(1).expect("block 1"), None);
    assert_eq!(core.get_tree_node(0).expect("node 0"), Some(node0));
    assert_eq!(core.get_tree_node(2).expect("node 2"), None);
    assert_eq!(core.get_head().expect("head").expect("some").length, 1);
    reopened.close();
}

#[test]
fn store_sync_wal_invokes_flush_wal_and_propagates_fault() {
    let dir = tempdir().expect("tempdir");
    let store = Store::open(dir.path()).expect("open");
    store.set_seed([33; 32]).expect("set_seed");

    let events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            FaultAction::Continue
        });
        store.sync_wal().expect("sync_wal");
    }
    assert!(
        events
            .borrow()
            .contains(&BackendEvent::FlushWal { sync: true }),
        "Store::sync_wal must invoke BackendEvent::FlushWal {{ sync: true }}"
    );

    let err = {
        let _guard = install_hook(|ev| {
            if matches!(ev, BackendEvent::FlushWal { sync: true }) {
                return FaultAction::Fail;
            }
            FaultAction::Continue
        });
        store.sync_wal()
    };
    assert!(
        err.is_err(),
        "Store::sync_wal must propagate FlushWal errors"
    );

    // Memory store is a clean no-op and does not invoke backend flush_wal.
    let mem = Store::open_memory().expect("open_memory");
    let mem_events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&mem_events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            FaultAction::Continue
        });
        mem.sync_wal().expect("memory sync_wal");
    }
    assert!(
        mem_events.borrow().is_empty(),
        "memory Store::sync_wal must be a no-op"
    );
    mem.close();
    store.close();
}
