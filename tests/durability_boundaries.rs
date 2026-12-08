//! Gate G7 durability fault-injection tests for `hypercore-storage-rs`.
//!
//! Verifies rust-storage #1 at the `Store` adapter layer:
//! - Default durable stores (`wal: true`) keep `sync_on_flush = true`; relaxed ordering is
//!   limited to explicit `wal: false` cache stores.
//! - `Store::close()` syncs the WAL (`flush_wal(true)`) on durable writable stores before dropping.
//! - `Store::suspend()`, `CoreStorage::flush()`, `Store::flush()`, and `Store::compact()` surface
//!   faults without corrupting state or losing previously acknowledged writes on reopen.

use std::cell::RefCell;
use std::rc::Rc;

use bytes::Bytes;
use hypercore_storage::durability_hook::{BackendEvent, FaultAction, install_hook};
use hypercore_storage::{CoreHead, CreateCore, Node, Store, StoreOptions};
use tempfile::tempdir;

fn make_core(seed: u8) -> CreateCore {
    CreateCore {
        key: [seed; 32],
        discovery_key: [seed.wrapping_add(100); 32],
        ..Default::default()
    }
}

#[cfg(feature = "tinyrocks-backend")]
#[test]
fn bug1_default_durable_store_enables_sync_on_flush_and_wal_off_disables_it() {
    let durable_dir = tempdir().expect("durable tempdir");
    let events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            FaultAction::Continue
        });
        let store = Store::open(durable_dir.path()).expect("open durable store");
        store.close();
    }
    assert!(
        events
            .borrow()
            .contains(&BackendEvent::ConfigureSyncOnFlush {
                wal: true,
                sync_on_flush: true,
            }),
        "default durable store (wal=true) must configure sync_on_flush=true; observed: {:?}",
        events.borrow()
    );

    let cache_dir = tempdir().expect("cache tempdir");
    let cache_events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&cache_events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            FaultAction::Continue
        });
        let store = Store::open_with_options(
            cache_dir.path(),
            StoreOptions {
                wal: false,
                memory: false,
            },
        )
        .expect("open wal-off cache store");
        store.close();
    }
    assert!(
        cache_events
            .borrow()
            .contains(&BackendEvent::ConfigureSyncOnFlush {
                wal: false,
                sync_on_flush: false,
            }),
        "explicit wal=false cache store should use relaxed sync_on_flush=false; observed: {:?}",
        cache_events.borrow()
    );
}

#[test]
fn bug1_store_close_syncs_wal_on_durable_store() {
    let dir = tempdir().expect("tempdir");
    let store = Store::open(dir.path()).expect("open");
    let create = make_core(1);
    let dk = create.discovery_key;
    let core = store.create_core(create).expect("create_core");

    let mut tx = core.write();
    tx.put_block(0, Bytes::from_static(b"durable-block-0"));
    tx.put_tree_node(Node {
        index: 0,
        size: 15,
        hash: [0x11; 32],
    });
    tx.set_head(&CoreHead {
        fork: 0,
        length: 1,
        root_hash: [0x11; 32],
        signature: None,
        timestamp: 100,
    });
    core.flush(tx).expect("flush tx");

    let close_events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&close_events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            FaultAction::Continue
        });
        store.close();
    }
    assert!(
        close_events
            .borrow()
            .contains(&BackendEvent::FlushWal { sync: true }),
        "Store::close on a durable writable store must sync the WAL; observed: {:?}",
        close_events.borrow()
    );
    drop(store);

    // Reopen and verify all acknowledged state survived close.
    let reopened = Store::open_read_only(dir.path()).expect("reopen ro");
    let core = reopened
        .resume_core(&dk)
        .expect("resume_core")
        .expect("core present");
    assert_eq!(
        core.get_block(0).expect("get_block").as_deref(),
        Some(b"durable-block-0".as_slice())
    );
    assert_eq!(core.get_head().expect("get_head").expect("head").length, 1);

    // Closing a read-only or wal-off store must not invoke WAL sync.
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
}

#[test]
fn bug1_suspend_faults_surface_errors_and_preserve_acknowledged_writes() {
    let dir = tempdir().expect("tempdir");
    let store = Store::open(dir.path()).expect("open");
    let create = make_core(2);
    let dk = create.discovery_key;
    let core = store.create_core(create).expect("create_core");

    let mut tx = core.write();
    tx.put_block(0, Bytes::from(vec![0xABu8; 8192]));
    tx.set_head(&CoreHead {
        fork: 0,
        length: 1,
        root_hash: [0x22; 32],
        signature: None,
        timestamp: 200,
    });
    core.flush(tx).expect("flush tx");

    // 1. Fault on FlushWal during suspend -> returns Err and leaves store unsuspended.
    let res = {
        let _guard = install_hook(|ev| {
            if matches!(ev, BackendEvent::FlushWal { sync: true }) {
                return FaultAction::Fail;
            }
            FaultAction::Continue
        });
        store.suspend()
    };
    assert!(res.is_err(), "suspend must surface flush_wal failure");
    assert_eq!(
        core.get_block(0)
            .expect("read after failed suspend")
            .as_deref(),
        Some(vec![0xABu8; 8192].as_slice())
    );

    // 2. Fault on Flush during suspend -> returns Err and leaves store unsuspended.
    let res = {
        let _guard = install_hook(|ev| {
            if matches!(ev, BackendEvent::Flush) {
                return FaultAction::Fail;
            }
            FaultAction::Continue
        });
        store.suspend()
    };
    assert!(res.is_err(), "suspend must surface flush failure");

    // 3. Clean suspend -> verify FlushWal(true) precedes Flush, then resume and reopen.
    let suspend_events: Rc<RefCell<Vec<BackendEvent>>> = Rc::new(RefCell::new(Vec::new()));
    {
        let evs = Rc::clone(&suspend_events);
        let _guard = install_hook(move |ev| {
            evs.borrow_mut().push(ev.clone());
            FaultAction::Continue
        });
        store.suspend().expect("clean suspend");
    }
    let evs = suspend_events.borrow();
    let idx_wal = evs
        .iter()
        .position(|e| *e == BackendEvent::FlushWal { sync: true })
        .expect("suspend must call flush_wal(true)");
    let idx_flush = evs
        .iter()
        .position(|e| *e == BackendEvent::Flush)
        .expect("suspend must call flush");
    assert!(idx_wal < idx_flush, "flush_wal(true) must precede flush");
    drop(evs);

    store.resume().expect("resume");
    store.close();
    drop(store);

    let reopened = Store::open(dir.path()).expect("reopen");
    let core = reopened
        .resume_core(&dk)
        .expect("resume_core")
        .expect("core");
    assert_eq!(
        core.get_block(0).expect("get_block").as_deref(),
        Some(vec![0xABu8; 8192].as_slice())
    );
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
}
