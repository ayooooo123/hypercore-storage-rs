//! Row-level round trips, and the raw layout the JS side must find.

use bytes::Bytes;
use hypercore_storage::{
    Alias, Auth, Core, CoreGroup, CoreHead, CreateCore, Hints, InfoOptions, KeyPair, Node, Store,
    keys,
};
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;
use tempfile::tempdir;

fn discovery_key(n: u8) -> [u8; 32] {
    [n; 32]
}

fn core(key: u8, namespace: [u8; 32], name: &str) -> (CreateCore, Alias) {
    let alias = Alias {
        namespace,
        name: name.to_string(),
    };
    (
        CreateCore {
            key: [key; 32],
            discovery_key: discovery_key(key),
            alias: Some(alias.clone()),
            ..Default::default()
        },
        alias,
    )
}

#[test]
fn rows_are_where_js_puts_them() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let seed = [9u8; 32];
    assert_eq!(store.set_seed(seed).unwrap(), seed);

    let (create, alias) = core(1, [0; 32], "alpha");
    let storage = store.create_core(create).unwrap();
    assert_eq!(storage.core_pointer(), 0);
    assert_eq!(storage.data_pointer(), 0);

    let mut tx = storage.write();
    tx.put_block(0, Bytes::from_static(b"one"));
    tx.put_block(1, Bytes::from_static(b"two"));
    tx.put_tree_node(Node {
        index: 0,
        size: 1,
        hash: [1; 32],
    });
    tx.set_head(&CoreHead {
        fork: 0,
        length: 2,
        root_hash: [2; 32],
        signature: Some(Bytes::from_static(&[3; 64])),
        timestamp: 42,
    });
    tx.set_hints(&Hints {
        contiguous_length: 2,
        remote_contiguous_length: 2,
        recovering: 0,
    });
    tx.put_user_data("title", Some(Bytes::from_static(b"alpha core")));
    storage.flush(tx).unwrap();

    // Keys are index-encoder values: tag 0 head, tag 1 dk index, tag 2 alias,
    // tag 3 auth, tag 4 data.
    assert_eq!(keys::store_head(), vec![0]);
    let core_row = store
        .get(&keys::core_by_discovery_key(&discovery_key(1)))
        .unwrap()
        .unwrap();
    let decoded = Core::decode(core_row).unwrap();
    assert_eq!(decoded.version, 2);
    assert_eq!(decoded.alias.as_ref(), Some(&alias));

    assert_eq!(
        store.get(&keys::core_by_alias(&[0; 32], "alpha")).unwrap(),
        Some(Bytes::copy_from_slice(&discovery_key(1)))
    );
    assert_eq!(
        store
            .get(&keys::data_block(0, 1))
            .unwrap()
            .unwrap()
            .as_ref(),
        b"two"
    );

    let auth = Auth::decode(store.get(&keys::core_auth(0)).unwrap().expect("auth row")).unwrap();
    assert_eq!(auth.key, [1; 32]);
    assert_eq!(auth.discovery_key, discovery_key(1));

    // Reopen: everything is in the rows, not in memory.
    drop(store);
    let store = Store::open_read_only(dir.path()).unwrap();
    assert_eq!(store.seed().unwrap(), Some(seed));
    assert_eq!(store.cores().unwrap(), vec![discovery_key(1)]);
    let storage = store.resume_core(&discovery_key(1)).unwrap().unwrap();
    assert_eq!(storage.get_block(0).unwrap().as_deref(), Some(&b"one"[..]));
    assert_eq!(storage.get_head().unwrap().unwrap().length, 2);
    assert_eq!(storage.get_head().unwrap().unwrap().timestamp, 42);
    assert_eq!(storage.get_hints().unwrap().unwrap().contiguous_length, 2);
    assert_eq!(
        storage.get_user_data("title").unwrap().as_deref(),
        Some(&b"alpha core"[..])
    );
    assert_eq!(storage.tree_nodes().unwrap().len(), 1);

    let infos = store
        .get_infos(
            &[discovery_key(1), discovery_key(2)],
            InfoOptions::default(),
        )
        .unwrap();
    assert!(infos[0].is_some());
    assert!(infos[1].is_none());
    assert_eq!(
        infos[0].as_ref().unwrap().auth.as_ref().unwrap().key,
        [1; 32]
    );

    assert_eq!(store.get_alias(&alias).unwrap(), Some(discovery_key(1)));
    assert!(store.has_core(&discovery_key(1)).unwrap());
}

#[test]
fn counters_and_groups_follow_the_head() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let (a, _) = core(1, [0; 32], "a");
    let (b, _) = core(2, [0; 32], "b");
    store.create_core(a).unwrap();
    store.create_core(b).unwrap();

    let head = store.head().unwrap();
    assert_eq!((head.cores, head.datas), (2, 2));

    let topic = [5u8; 32];
    let group = store.create_group(&topic).unwrap();
    assert_eq!(group, 0);
    assert_eq!(store.create_group(&topic).unwrap(), 0, "allocated once");
    assert_eq!(store.head().unwrap().groups, 1);

    store.put_group_update(group, 100, 0, &[1; 32]).unwrap();
    store.put_group_update(group, 200, 1, &[2; 32]).unwrap();
    let updates = store.group_updates(group, 100).unwrap();
    assert_eq!(
        updates
            .iter()
            .map(|row| (row.timestamp, row.key))
            .collect::<Vec<_>>(),
        vec![(200, [2u8; 32]), (100, [1u8; 32])],
        "newest first, at or after since"
    );
    assert_eq!(
        updates
            .iter()
            .map(|row| row.core_pointer)
            .collect::<Vec<_>>(),
        vec![1, 0],
        "each row keeps the core pointer it was written with"
    );
    assert_eq!(store.group_updates(group, 150).unwrap().len(), 1);
}

#[test]
fn concurrent_creates_reuse_core_and_group_pointers() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let create = CreateCore {
        key: [3; 32],
        discovery_key: discovery_key(3),
        ..Default::default()
    };
    let first_store = store.clone();
    let first_barrier = barrier.clone();
    let first = std::thread::spawn(move || {
        first_barrier.wait();
        first_store.create_core(create).unwrap()
    });
    let second_store = store.clone();
    let second_barrier = barrier.clone();
    let second = std::thread::spawn(move || {
        second_barrier.wait();
        second_store
            .create_core(CreateCore {
                key: [3; 32],
                discovery_key: discovery_key(3),
                ..Default::default()
            })
            .unwrap()
    });
    barrier.wait();
    let first = first.join().unwrap();
    let second = second.join().unwrap();
    assert_eq!(
        (first.core_pointer(), first.data_pointer()),
        (second.core_pointer(), second.data_pointer())
    );

    let group_barrier = Arc::new(Barrier::new(3));
    let topic = [4; 32];
    let first_store = store.clone();
    let first_barrier = group_barrier.clone();
    let first = std::thread::spawn(move || {
        first_barrier.wait();
        first_store.create_group(&topic).unwrap()
    });
    let second_store = store.clone();
    let second_barrier = group_barrier.clone();
    let second = std::thread::spawn(move || {
        second_barrier.wait();
        second_store.create_group(&topic).unwrap()
    });
    group_barrier.wait();
    assert_eq!(first.join().unwrap(), second.join().unwrap());
}

#[test]
fn read_only_refuses_writes_and_delete_core_clears_rows() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let (create, alias) = core(1, [0; 32], "a");
    let storage = store.create_core(create).unwrap();
    let mut tx = storage.write();
    tx.put_block(0, Bytes::from_static(b"x"));
    tx.set_group(Some(CoreGroup {
        key: Some([9; 32]),
        pointer: 0,
    }));
    tx.set_head(&CoreHead {
        timestamp: 77,
        ..Default::default()
    });
    tx.put_group_update(0, 77, &[1; 32]);
    storage.flush(tx).unwrap();
    store.close();

    let read_only = Store::open_read_only(dir.path()).unwrap();
    let mut tx = read_only
        .resume_core(&discovery_key(1))
        .unwrap()
        .unwrap()
        .write();
    tx.put_block(1, Bytes::from_static(b"y"));
    assert!(
        read_only
            .resume_core(&discovery_key(1))
            .unwrap()
            .unwrap()
            .flush(tx)
            .is_err()
    );
    drop(read_only);

    let store = Store::open(dir.path()).unwrap();
    store.delete_core(&discovery_key(1)).unwrap();
    assert!(store.cores().unwrap().is_empty());
    assert_eq!(store.get_alias(&alias).unwrap(), None);
    assert!(store.get(&keys::core_auth(0)).unwrap().is_none());
    assert!(store.get(&keys::data_block(0, 0)).unwrap().is_none());
    assert!(store.group_updates(0, 0).unwrap().is_empty());
}

#[test]
fn a_key_pair_survives_and_rebuilds_the_public_half() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let mut secret = [0u8; 64];
    secret[..32].fill(7);
    secret[32..].fill(8);
    let (create, _) = core(1, [0; 32], "a");
    store
        .create_core(CreateCore {
            key_pair: Some(KeyPair {
                public_key: [8; 32],
                secret_key: Some(secret),
            }),
            ..create
        })
        .unwrap();
    let auth = store.get_auth(&discovery_key(1)).unwrap().unwrap();
    let pair = auth.key_pair.unwrap();
    assert_eq!(pair.secret_key, Some(secret));
    assert_eq!(pair.public_key, [8; 32]);
}

#[test]
fn debug_redacts_store_and_auth_secrets() {
    let head = hypercore_storage::StoreHead {
        seed: Some([173; 32]),
        ..Default::default()
    };
    let auth = Auth {
        key_pair: Some(KeyPair {
            public_key: [1; 32],
            secret_key: Some([174; 64]),
        }),
        encryption_key: Some(Bytes::from_static(&[175; 32])),
        ..Default::default()
    };
    let head_debug = format!("{head:?}");
    let auth_debug = format!("{auth:?}");
    assert!(!head_debug.contains("173"));
    assert!(!auth_debug.contains("174"));
    assert!(!auth_debug.contains("175"));
}

/// `gcStorage`'s compaction: a cache wipe must give the bytes back now, not after the next
/// size-triggered compaction. Blob rows live in `.blob` files that only a compaction unlinks.
#[test]
fn compaction_gives_back_the_bytes_a_clear_tombstoned() {
    fn dir_bytes(dir: &std::path::Path) -> u64 {
        std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() {
                    dir_bytes(&path)
                } else {
                    std::fs::metadata(&path).unwrap().len()
                }
            })
            .sum()
    }

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let (create, _) = core(1, [0; 32], "a");
    let storage = store.create_core(create).unwrap();
    let block = Bytes::from(vec![7u8; 512 * 1024]);
    let blocks = 32u64;
    let mut tx = storage.write();
    for index in 0..blocks {
        tx.put_block(index, block.clone());
    }
    tx.set_head(&CoreHead {
        fork: 0,
        length: blocks,
        root_hash: [2; 32],
        signature: None,
        timestamp: 1,
    });
    storage.flush(tx).unwrap();
    store.flush().unwrap();
    let written = dir_bytes(dir.path());
    assert!(
        written >= 16 * 1024 * 1024,
        "16 MiB of blocks must be on disk before the clear, got {written}"
    );

    let mut tx = storage.write();
    tx.delete_block_range(0, blocks);
    storage.flush(tx).unwrap();
    store.flush().unwrap();
    store.compact(false).unwrap();
    let after = dir_bytes(dir.path());
    assert!(
        written.saturating_sub(after) >= 12 * 1024 * 1024,
        "compaction reclaimed {} of {written} bytes",
        written.saturating_sub(after)
    );
}

#[test]
fn streaming_compaction_keeps_unchanged_bottommost_tables() {
    fn tables(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut paths = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                paths.extend(tables(&path));
            } else if path.extension().is_some_and(|ext| ext == "sst") {
                paths.push(path);
            }
        }
        paths.sort();
        paths
    }

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let (create, _) = core(1, [0; 32], "playing");
    let storage = store.create_core(create).unwrap();
    let mut tx = storage.write();
    for index in 0..32 {
        tx.put_block(index, Bytes::from(vec![index as u8; 512 * 1024]));
    }
    storage.flush(tx).unwrap();
    store.flush().unwrap();
    store.compact(true).unwrap();
    let before = tables(dir.path());
    assert!(!before.is_empty());
    store.compact(false).unwrap();
    assert_eq!(
        tables(dir.path()),
        before,
        "streaming GC must not force a bottommost rewrite"
    );
}

#[test]
fn cached_multi_get_tracks_commits_and_close() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let (create, _) = core(1, [0; 32], "tree");
    let storage = store.create_core(create).unwrap();
    let original = Node {
        index: 0,
        size: 1,
        hash: [1; 32],
    };
    let root = Node {
        index: 1,
        size: 2,
        hash: [2; 32],
    };
    let mut tx = storage.write();
    tx.put_tree_node(original);
    tx.put_tree_node(root);
    storage.flush(tx).unwrap();
    assert_eq!(
        storage.get_tree_nodes(&[0, 9, 1, 0]).unwrap(),
        vec![Some(original), None, Some(root), Some(original)]
    );
    assert_eq!(storage.missing_tree_nodes([9, 0]).unwrap(), 1);
    let replacement = Node {
        hash: [4; 32],
        ..original
    };
    let mut tx = storage.write();
    tx.put_tree_node(replacement);
    storage.flush(tx).unwrap();
    assert_eq!(storage.get_tree_node(0).unwrap(), Some(replacement));
    let mut tx = storage.write();
    tx.delete_tree_node(0);
    storage.flush(tx).unwrap();
    assert_eq!(
        storage.get_tree_nodes(&[0, 1]).unwrap(),
        vec![None, Some(root)]
    );
    let mut tx = storage.write();
    tx.delete_tree_range(0, 3);
    storage.flush(tx).unwrap();
    assert_eq!(storage.get_tree_node(1).unwrap(), None);
    store.close();
    let reopened = Store::open(dir.path()).unwrap();
    let storage = reopened.resume_core(&discovery_key(1)).unwrap().unwrap();
    assert_eq!(storage.missing_tree_nodes([9, 1]).unwrap(), 2);
    reopened.close();
    assert!(matches!(
        storage.get_tree_node(1),
        Err(hypercore_storage::Error::Closed)
    ));
    assert!(matches!(
        storage.get_tree_nodes(&[1]),
        Err(hypercore_storage::Error::Closed)
    ));
}

#[test]
fn write_waits_for_resume_and_survives_reopen() {
    let dir = tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    store.suspend().unwrap();
    let waiting = store.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        done_tx.send(waiting.set_seed([7; 32])).unwrap();
    });
    assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
    store.resume().unwrap();
    assert_eq!(
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap(),
        [7; 32]
    );
    writer.join().unwrap();
    store.close();
    drop(store);

    let reopened = Store::open(dir.path()).unwrap();
    assert_eq!(reopened.seed().unwrap(), Some([7; 32]));
}

#[test]
fn read_waits_for_resume() {
    let dir = tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    store.set_seed([8; 32]).unwrap();
    store.suspend().unwrap();
    let waiting = store.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        done_tx.send(waiting.seed()).unwrap();
    });
    assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
    store.resume().unwrap();
    assert_eq!(
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap(),
        Some([8; 32])
    );
    reader.join().unwrap();
}

#[test]
fn close_wakes_suspended_access_with_closed() {
    let dir = tempdir().unwrap();
    let store = Arc::new(Store::open(dir.path()).unwrap());
    store.suspend().unwrap();
    let waiting = store.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        done_tx.send(waiting.seed()).unwrap();
    });
    assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
    store.close();
    assert!(matches!(
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Err(hypercore_storage::Error::Closed)
    ));
    reader.join().unwrap();
}

#[test]
fn memory_store_creates_no_directories_and_roundtrips_blocks() {
    let parent = tempdir().unwrap();
    let nonexistent = parent.path().join("must-not-be-created").join("nested");

    // 1. Store::open_with_options with a nonexistent path creates no directory.
    let store = Store::open_with_options(
        &nonexistent,
        hypercore_storage::StoreOptions {
            wal: false,
            memory: true,
            extra_column_families: Vec::new(),
        },
    )
    .unwrap();
    assert!(
        !parent.path().join("must-not-be-created").exists(),
        "memory store must not create directories on disk"
    );

    let core = store
        .create_core(CreateCore {
            key: [11; 32],
            discovery_key: [12; 32],
            ..Default::default()
        })
        .unwrap();
    let mut tx = core.write();
    tx.put_block(0, Bytes::from_static(b"in-memory-block"));
    core.flush(tx).unwrap();
    store.sync_wal().unwrap();
    assert_eq!(
        core.get_block(0).unwrap().as_deref(),
        Some(b"in-memory-block".as_slice())
    );
    store.close();

    // 2. Store::open_memory() works with empty path and touches nothing on disk.
    let mem = Store::open_memory().unwrap();
    mem.set_seed([9; 32]).unwrap();
    assert_eq!(mem.seed().unwrap(), Some([9; 32]));
    mem.sync_wal().unwrap();
    mem.close();
    assert!(
        !std::path::Path::new("db").exists(),
        "Store::open_memory must not create ./db"
    );
}

#[test]
fn sync_wal_persists_writes_and_rejects_read_only() {
    let dir = tempdir().unwrap();
    let dk = [21; 32];
    {
        let store = Store::open(dir.path()).unwrap();
        let core = store
            .create_core(CreateCore {
                key: [20; 32],
                discovery_key: dk,
                ..Default::default()
            })
            .unwrap();
        let mut tx = core.write();
        tx.put_block(0, Bytes::from_static(b"synced-via-wal"));
        core.flush(tx).unwrap();
        store.sync_wal().unwrap();
        store.flush_wal(false).unwrap();
    }

    let ro = Store::open_read_only(dir.path()).unwrap();
    assert!(matches!(
        ro.sync_wal(),
        Err(hypercore_storage::Error::ReadOnly)
    ));
    assert!(matches!(
        ro.flush_wal(false),
        Err(hypercore_storage::Error::ReadOnly)
    ));
    let core = ro.resume_core(&dk).unwrap().unwrap();
    assert_eq!(
        core.get_block(0).unwrap().as_deref(),
        Some(b"synced-via-wal".as_slice())
    );
    ro.close();
}
