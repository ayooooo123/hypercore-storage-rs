//! The store: corestore-level rows, and per-core read/write transactions.
//!
//! The structure follows npm `hypercore-storage`'s `CorestoreStorage`,
//! `HypercoreStorage`, `CoreTX` and `CoreRX`; the naming is snake_case.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard};

use crate::core_types::{Manifest, Node};
use bytes::Bytes;
use compact_encoding::{Reader, Writer};

use crate::db::{self, Backend, Batch};
use crate::keys;
use crate::rows::{
    Alias, Auth, Core, CoreGroup, CoreHead, GroupRow, Hints, Info, Session, StoreHead,
};
use crate::{Error, Result};

/// Version this crate writes in `@corestore/core` and `@corestore/head`.
pub const STORE_VERSION: u64 = 2;

const TREE_LOCKS: usize = 32;

fn tree_lock(pointer: u64) -> usize {
    (pointer % TREE_LOCKS as u64) as usize
}
/// Runtime durability and column-family policy. Disable the WAL only for re-fetchable caches.
#[derive(Clone, Debug)]
pub struct StoreOptions {
    pub wal: bool,
    /// A fresh, process-local RocksDB filesystem; never writes cache files to disk.
    pub memory: bool,
    /// Additional column families to open alongside the default Hypercore `corestore` family.
    /// Reserved names (`"default"` and `"corestore"`) are ignored; empty names and names
    /// containing NUL are rejected with [`Error::BadArgument`].
    pub extra_column_families: Vec<String>,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            wal: true,
            memory: false,
            extra_column_families: Vec::new(),
        }
    }
}

/// Single write operation targeting an explicit column family.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CfWriteOp {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

fn validate_cf_name(cf: &str) -> Result<()> {
    if cf.is_empty() || cf.as_bytes().contains(&0) {
        return Err(Error::BadArgument(
            "column family name must not be empty or contain NUL".into(),
        ));
    }
    if cf == "default" || cf == db::COLUMN_FAMILY {
        return Err(Error::BadArgument(format!(
            "column family {cf:?} is reserved"
        )));
    }
    Ok(())
}

fn normalize_extra_column_families(extra: Vec<String>) -> Result<Vec<String>> {
    let mut out = Vec::with_capacity(extra.len());
    for name in extra {
        if name.is_empty() || name.as_bytes().contains(&0) {
            return Err(Error::BadArgument(
                "column family name must not be empty or contain NUL".into(),
            ));
        }
        if name == "default" || name == db::COLUMN_FAMILY {
            continue;
        }
        if !out.iter().any(|existing| existing == &name) {
            out.push(name);
        }
    }
    Ok(out)
}

/// A directory of cores in one RocksDB, in hypercore-storage's layout.
#[derive(Clone)]
pub struct Store {
    inner: Arc<Inner>,
}

struct Inner {
    /// An `Arc` so a compaction can drop the lock while it rewrites files, instead of
    /// blocking every read that needs the same handle.
    db: Mutex<Option<Arc<Backend>>>,
    db_path: PathBuf,
    memory: bool,
    read_only: bool,
    wal: bool,
    extra_column_families: Vec<String>,
    closed: AtomicBool,
    closed_rx: tokio::sync::watch::Sender<bool>,
    /// Database accesses hold it shared; suspend, resume and close hold it exclusively.
    access_gate: RwLock<()>,
    /// Set while the RocksDB handle is closed for suspension.
    suspended: Mutex<bool>,
    resumed: Condvar,
    /// One writer at a time: creating a core reads and bumps the store head.
    write: Mutex<()>,
    compact: Mutex<()>,
    tree_cache: Mutex<crate::tree_cache::TreeCache>,
    tree_io: [RwLock<()>; TREE_LOCKS],
}

impl Store {
    /// Opens (or creates) the store in `<dir>/db`, as JS keeps it.
    pub fn open(dir: &Path) -> Result<Store> {
        Self::open_with_options(dir, StoreOptions::default())
    }

    /// Creates a process-local in-memory store without touching the filesystem.
    pub fn open_memory() -> Result<Store> {
        Self::open_with_options(
            Path::new(""),
            StoreOptions {
                wal: false,
                memory: true,
                extra_column_families: Vec::new(),
            },
        )
    }

    pub fn open_with_options(dir: &Path, options: StoreOptions) -> Result<Store> {
        if !options.memory {
            std::fs::create_dir_all(dir)?;
        }
        let db_path = dir.join("db");
        let wal = options.wal && !options.memory;
        let extra_column_families = normalize_extra_column_families(options.extra_column_families)?;
        Self::from_db(
            db::open(&db_path, false, options.memory, wal, &extra_column_families)?,
            db_path,
            options.memory,
            false,
            wal,
            extra_column_families,
        )
    }

    pub fn open_read_only(dir: &Path) -> Result<Store> {
        let db_path = dir.join("db");
        Self::from_db(
            db::open(&db_path, true, false, true, &[])?,
            db_path,
            false,
            true,
            true,
            Vec::new(),
        )
    }

    fn from_db(
        db: Backend,
        db_path: PathBuf,
        memory: bool,
        read_only: bool,
        wal: bool,
        extra_column_families: Vec<String>,
    ) -> Result<Store> {
        Ok(Store {
            inner: Arc::new(Inner {
                db: Mutex::new(Some(Arc::new(db))),
                db_path,
                memory,
                read_only,
                wal,
                extra_column_families,
                closed: AtomicBool::new(false),
                closed_rx: tokio::sync::watch::channel(false).0,
                access_gate: RwLock::new(()),
                suspended: Mutex::new(false),
                resumed: Condvar::new(),
                write: Mutex::new(()),
                compact: Mutex::new(()),
                tree_cache: Mutex::new(Default::default()),
                tree_io: std::array::from_fn(|_| RwLock::new(())),
            }),
        })
    }

    pub fn read_only(&self) -> bool {
        self.inner.read_only
    }

    /// Whether [`Store::close`] has run.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Closes the store on a best-effort basis, attempting to flush and sync the WAL on
    /// durable writable disk stores, and wakes any suspended or closed waiters.
    ///
    /// If the final `flush_wal(true)` fails, the error is logged to stderr with the store
    /// path and the store still closes. Callers that need a fallible durable close must
    /// call [`Store::flush`] before calling `close`.
    pub fn close(&self) {
        // Publish closed state, wake parked suspended callers, and cancel any in-flight
        // compaction BEFORE waiting on `access_gate.write()`, so shutdown never deadlocks
        // behind a long compaction.
        self.inner.closed.store(true, Ordering::Release);
        let _ = self.inner.closed_rx.send(true);
        {
            let _suspended = self
                .inner
                .suspended
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            self.inner.resumed.notify_all();
        }
        if let Some(db) = self.lock_db().as_ref().cloned() {
            db.cancel_compaction();
        }

        let _access = self
            .inner
            .access_gate
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        let db = self.lock_db().take();
        if let Some(db) = db {
            if self.inner.wal
                && !self.inner.read_only
                && !self.inner.memory
                && let Err(err) = db.flush_wal(true)
            {
                eprintln!(
                    "hypercore-storage: WAL sync failed during Store::close({}): {err}",
                    self.inner.db_path.display()
                );
            }
            drop(db);
        }
    }

    /// A receiver that flips to `true` once [`Store::close`] has run.
    pub fn closed(&self) -> tokio::sync::watch::Receiver<bool> {
        self.inner.closed_rx.subscribe()
    }

    /// Flushes and closes RocksDB until [`Store::resume`]. A memory store has no
    /// files or lock to release and would lose its data on close, so it stays open.
    ///
    /// The host must call [`Store::resume`] from a thread that is not blocked in a
    /// store access.
    pub fn suspend(&self) -> Result<()> {
        if self.inner.memory {
            return Ok(());
        }
        let _access = self
            .inner
            .access_gate
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut suspended = self
            .inner
            .suspended
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if *suspended {
            return Ok(());
        }
        let db = self.handle()?;
        if !self.inner.read_only {
            db.flush_wal(true)?;
            db.flush()?;
            for cf in &self.inner.extra_column_families {
                db.cf_flush(cf)?;
            }
        }
        let closed_db = self.lock_db().take();
        *suspended = true;
        drop(db);
        drop(closed_db);
        Ok(())
    }

    /// Reopens the backend after [`Store::suspend`] and wakes waiting accesses.
    ///
    /// The host must call this from a thread that is not blocked in a store access.
    pub fn resume(&self) -> Result<()> {
        if self.inner.memory {
            return Ok(());
        }
        if self.is_closed() {
            return Err(Error::Closed);
        }
        // Fast path: an already-active store does not need to block on `access_gate.write()`
        // behind in-flight reads or compactions.
        {
            let suspended = self
                .inner
                .suspended
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if !*suspended {
                return Ok(());
            }
        }
        let _access = self
            .inner
            .access_gate
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        if self.is_closed() {
            return Err(Error::Closed);
        }
        let mut suspended = self
            .inner
            .suspended
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if !*suspended {
            return Ok(());
        }
        let db = db::open(
            &self.inner.db_path,
            self.inner.read_only,
            self.inner.memory,
            self.inner.wal,
            &self.inner.extra_column_families,
        )?;
        *self.lock_db() = Some(Arc::new(db));
        *suspended = false;
        self.inner.resumed.notify_all();
        Ok(())
    }

    /// Flushes the WAL buffer to disk, optionally syncing it (`fdatasync`/`F_FULLFSYNC`).
    /// No-op on in-memory or `wal: false` stores.
    pub fn flush_wal(&self, sync: bool) -> Result<()> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        if self.inner.memory || !self.inner.wal {
            return Ok(());
        }
        self.with_db(|db| db.flush_wal(sync))
    }

    /// Flushes and syncs the WAL to durable storage without flushing the memtable to an SST.
    /// Equivalent to [`Store::flush_wal(true)`](Store::flush_wal).
    pub fn sync_wal(&self) -> Result<()> {
        self.flush_wal(true)
    }

    /// Flushes the memtable, as JS `storage.flush()` does.
    pub fn flush(&self) -> Result<()> {
        self.with_db(|db| db.flush())
    }

    // ---- extra column families -------------------------------------------

    /// Reads a single key from `cf`.
    pub fn cf_get(&self, cf: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        validate_cf_name(cf)?;
        self.with_db(|db| db.cf_get(cf, key))
    }

    /// Writes a single key/value pair into `cf`.
    pub fn cf_put(&self, cf: &str, key: &[u8], value: &[u8]) -> Result<()> {
        validate_cf_name(cf)?;
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.with_db(|db| db.cf_put(cf, key, value))
    }

    /// Deletes a single key from `cf`.
    pub fn cf_delete(&self, cf: &str, key: &[u8]) -> Result<()> {
        validate_cf_name(cf)?;
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.with_db(|db| db.cf_delete(cf, key))
    }

    /// Atomically applies a batch of puts and deletes to `cf`.
    pub fn cf_write_batch(&self, cf: &str, ops: &[CfWriteOp]) -> Result<()> {
        validate_cf_name(cf)?;
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.with_db(|db| db.cf_write_batch(cf, ops))
    }

    /// Returns all `(key, value)` pairs in `cf` whose keys start with `prefix`, in ascending order.
    pub fn cf_scan_prefix(&self, cf: &str, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        validate_cf_name(cf)?;
        self.with_db(|db| db.cf_scan_prefix(cf, prefix))
    }

    /// Flushes the memtable of `cf` to disk.
    pub fn cf_flush(&self, cf: &str) -> Result<()> {
        validate_cf_name(cf)?;
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.with_db(|db| db.cf_flush(cf))
    }

    /// Rewrites the SSTs and `.blob` files now, as JS `coreStorage.compact(options)` does, so
    /// rows tombstoned by `delete_block_range` leave the disk instead of waiting for a
    /// size-triggered compaction.
    ///
    /// `relocate_blobs` matches JS's exclusive full-wipe compaction with forced blob GC.
    /// Streaming/ceiling passes relocate only once at least a quarter of blob bytes are garbage.
    pub fn compact(&self, relocate_blobs: bool) -> Result<()> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        let _compact = self.inner.compact.lock().unwrap_or_else(|e| e.into_inner());
        let _access = self.access_gate()?;
        let db = self.handle()?;
        match db.compact(relocate_blobs) {
            Err(_) if self.is_closed() => Err(Error::Closed),
            res => res,
        }
    }

    /// Compacts only the SSTs overlapping inclusive key bounds `[start, end]`, reclaiming
    /// tombstoned keys and dead blobs in that range without rewriting unrelated ranges.
    pub fn compact_range(&self, start: &[u8], end: &[u8], relocate_blobs: bool) -> Result<()> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        if start > end {
            return Ok(());
        }
        let _compact = self.inner.compact.lock().unwrap_or_else(|e| e.into_inner());
        let _access = self.access_gate()?;
        let db = self.handle()?;
        match db.compact_range(start, end, relocate_blobs) {
            Err(_) if self.is_closed() => Err(Error::Closed),
            res => res,
        }
    }

    /// Compacts only the block key range `[block(data_pointer, start_block), block(data_pointer, end_block)]`
    /// for one core, reclaiming cleared blocks without disturbing unrelated cores.
    pub fn compact_core_blocks(
        &self,
        data_pointer: u64,
        start_block: u64,
        end_block: u64,
        relocate_blobs: bool,
    ) -> Result<()> {
        if start_block > end_block {
            return Ok(());
        }
        let start = keys::data_block(data_pointer, start_block);
        let end = keys::data_block(data_pointer, end_block);
        self.compact_range(&start, &end, relocate_blobs)
    }

    fn lock_db(&self) -> MutexGuard<'_, Option<Arc<Backend>>> {
        self.inner
            .db
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn handle(&self) -> Result<Arc<Backend>> {
        self.lock_db().as_ref().cloned().ok_or(Error::Closed)
    }

    fn access_gate(&self) -> Result<RwLockReadGuard<'_, ()>> {
        loop {
            let mut suspended = self
                .inner
                .suspended
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            while *suspended && !self.is_closed() {
                suspended = self
                    .inner
                    .resumed
                    .wait(suspended)
                    .unwrap_or_else(|poison| poison.into_inner());
            }
            if self.is_closed() {
                return Err(Error::Closed);
            }
            drop(suspended);

            let access = self
                .inner
                .access_gate
                .read()
                .unwrap_or_else(|poison| poison.into_inner());
            let suspended = self
                .inner
                .suspended
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if !*suspended && !self.is_closed() {
                return Ok(access);
            }
            drop(suspended);
            drop(access);
        }
    }

    fn tree_cache(&self) -> MutexGuard<'_, crate::tree_cache::TreeCache> {
        self.inner
            .tree_cache
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn with_db<T>(&self, f: impl FnOnce(&Backend) -> Result<T>) -> Result<T> {
        let _access = self.access_gate()?;
        let db = self.handle()?;
        f(&db)
    }

    /// Reads one row.
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.with_db(|db| db.get(key).map(|value| value.map(Bytes::from)))
    }

    /// Reads a `[start, end)` key range in ascending order.
    pub fn range(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.with_db(|db| {
            Ok(db
                .range(start, end)?
                .into_iter()
                .map(|(k, v)| (k, Bytes::from(v)))
                .collect())
        })
    }

    /// Reads a whole tag/pointer range in descending order (group updates).
    pub fn range_reverse(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Bytes)>> {
        self.with_db(|db| {
            Ok(db
                .range_reverse(start, end)?
                .into_iter()
                .map(|(k, v)| (k, Bytes::from(v)))
                .collect())
        })
    }

    /// Applies a plan of row operations in one atomic batch.
    fn apply_ops(&self, ops: Vec<Op>) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.with_db(|db| {
            let mut batch = Batch::default();
            for op in &ops {
                match op {
                    Op::Put(key, value) => batch.put(key.clone(), value.to_vec()),
                    Op::PutTree(pointer, node) => batch.put(
                        keys::data_tree(*pointer, node.index),
                        crate::rows::encode_tree_node(node),
                    ),
                    Op::Delete(key) => batch.delete(key.clone()),
                    Op::DeleteRange(start, end) => batch.delete_range(start.clone(), end.clone()),
                    Op::DeleteTree(pointer, index) => {
                        batch.delete(keys::data_tree(*pointer, *index))
                    }
                    Op::DeleteTreeRange(pointer, start, end) => batch.delete_range(
                        keys::data_tree(*pointer, *start),
                        keys::data_tree(*pointer, *end),
                    ),
                    Op::DeleteTreeAll(pointer) => batch.delete_range(
                        keys::data_tree_start(*pointer),
                        keys::data_bitfield_start(*pointer),
                    ),
                    Op::Clear => {
                        batch.delete_range(keys::uint_key(0), keys::uint_key(keys::TL_END))
                    }
                }
            }
            let mask = ops.iter().fold(0u32, |mask, op| match op {
                Op::PutTree(pointer, _)
                | Op::DeleteTree(pointer, _)
                | Op::DeleteTreeRange(pointer, _, _)
                | Op::DeleteTreeAll(pointer) => mask | (1 << tree_lock(*pointer)),
                Op::Clear => u32::MAX,
                Op::Put(_, _) | Op::Delete(_) | Op::DeleteRange(_, _) => mask,
            });
            let _writes: [_; TREE_LOCKS] = std::array::from_fn(|i| {
                (mask & (1 << i) != 0).then(|| {
                    self.inner.tree_io[i]
                        .write()
                        .unwrap_or_else(|e| e.into_inner())
                })
            });
            db.write_batch(batch)?;
            let mut cache = self.tree_cache();
            for op in ops {
                match op {
                    Op::PutTree(pointer, node) => cache.put(pointer, node),
                    Op::DeleteTree(pointer, index) => cache.delete(pointer, index),
                    Op::DeleteTreeRange(pointer, start, end) => {
                        cache.delete_range(pointer, start, end)
                    }
                    Op::DeleteTreeAll(pointer) => cache.delete_all(pointer),
                    Op::Clear => cache.clear(),
                    Op::Put(_, _) | Op::Delete(_) | Op::DeleteRange(_, _) => {}
                }
            }
            Ok(())
        })
    }

    /// Runs a read-modify-write of store-level rows under the write lock.
    ///
    /// The closure may read (each read takes the database lock briefly) and
    /// returns the rows to write; the writes land as one batch afterwards.
    fn write_with<T>(&self, f: impl FnOnce(&Store) -> Result<(Vec<Op>, T)>) -> Result<T> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        let _writer = self
            .inner
            .write
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let (ops, out) = f(self)?;
        self.apply_ops(ops)?;
        Ok(out)
    }

    // ---- store head, seed, default discovery key -------------------------

    /// The store head, with zeroed counters when the store is new.
    pub fn head(&self) -> Result<StoreHead> {
        match self.get(&keys::store_head())? {
            Some(bytes) => StoreHead::decode(bytes),
            None => Ok(StoreHead::default()),
        }
    }

    /// Reads or creates the corestore primary key (`head.seed`), like
    /// `Corestore._getOrSetSeed`.
    pub fn seed(&self) -> Result<Option<[u8; 32]>> {
        Ok(self.head()?.seed)
    }

    /// Stores the primary key unless one is already there; returns the stored key.
    pub fn set_seed(&self, seed: [u8; 32]) -> Result<[u8; 32]> {
        self.write_with(|store| {
            let mut head = store.head()?;
            if head.seed.is_some() {
                return Ok((Vec::new(), head.seed.unwrap_or(seed)));
            }
            head.seed = Some(seed);
            Ok((vec![Op::Put(keys::store_head(), head.encode())], seed))
        })
    }

    pub fn default_discovery_key(&self) -> Result<Option<[u8; 32]>> {
        Ok(self.head()?.default_discovery_key)
    }

    pub fn set_default_discovery_key(&self, discovery_key: [u8; 32]) -> Result<[u8; 32]> {
        self.write_with(|store| {
            let mut head = store.head()?;
            if head.default_discovery_key.is_some() {
                return Ok((Vec::new(), discovery_key));
            }
            head.default_discovery_key = Some(discovery_key);
            Ok((
                vec![Op::Put(keys::store_head(), head.encode())],
                discovery_key,
            ))
        })
    }

    // ---- cores ------------------------------------------------------------

    /// A core row by discovery key.
    pub fn get_core(&self, discovery_key: &[u8; 32]) -> Result<Option<Core>> {
        match self.get(&keys::core_by_discovery_key(discovery_key))? {
            Some(bytes) => Ok(Some(Core::decode(bytes)?)),
            None => Ok(None),
        }
    }

    pub fn has_core(&self, discovery_key: &[u8; 32]) -> Result<bool> {
        Ok(self.get_core(discovery_key)?.is_some())
    }

    /// Every discovery key with a core row.
    pub fn cores(&self) -> Result<Vec<[u8; 32]>> {
        let start = keys::core_by_discovery_key_start();
        let end = keys::core_by_discovery_key_end();
        let mut out = Vec::new();
        for (key, _) in self.range(&start, &end)? {
            if let Some(discovery_key) = keys::read_alias_discovery_key(&key) {
                out.push(discovery_key);
            }
        }
        Ok(out)
    }

    pub fn get_auth(&self, discovery_key: &[u8; 32]) -> Result<Option<Auth>> {
        let Some(core) = self.get_core(discovery_key)? else {
            return Ok(None);
        };
        self.auth_at(core.core_pointer)
    }

    fn auth_at(&self, core_pointer: u64) -> Result<Option<Auth>> {
        match self.get(&keys::core_auth(core_pointer))? {
            Some(bytes) => Ok(Some(Auth::decode(bytes)?)),
            None => Ok(None),
        }
    }

    /// Creates a core (or resumes the existing one) and returns its handle.
    pub fn create_core(&self, options: CreateCore) -> Result<CoreStorage> {
        if let Some(core) = self.get_core(&options.discovery_key)? {
            return self.core_from(core);
        }
        let core = self.write_with(|store| {
            if let Some(core) = store.get_core(&options.discovery_key)? {
                return Ok((Vec::new(), core));
            }
            let mut head = store.head()?;
            if head.default_discovery_key.is_none() {
                head.default_discovery_key = Some(options.discovery_key);
            }
            let (core_pointer, data_pointer) = match options.pointers {
                Some(pointers) => pointers,
                None => {
                    let pointers = (head.cores, head.datas);
                    head.cores += 1;
                    head.datas += 1;
                    pointers
                }
            };
            let core = Core {
                version: STORE_VERSION,
                core_pointer,
                data_pointer,
                alias: options.alias.clone(),
            };
            let auth = Auth {
                key: options.key,
                discovery_key: options.discovery_key,
                manifest: options.manifest.clone(),
                key_pair: options.key_pair.clone(),
                encryption_key: options.encryption_key.clone(),
            };
            let mut ops = vec![
                Op::Put(keys::store_head(), head.encode()),
                Op::Put(
                    keys::core_by_discovery_key(&options.discovery_key),
                    core.encode(),
                ),
                Op::Put(keys::core_auth(core_pointer), auth.encode()),
            ];
            if let Some(alias) = &core.alias {
                ops.push(Op::Put(
                    keys::core_by_alias(&alias.namespace, &alias.name),
                    options.discovery_key.to_vec().into(),
                ));
            }
            for (name, value) in &options.user_data {
                ops.push(Op::Put(
                    keys::data_user_data(data_pointer, name),
                    value.clone(),
                ));
            }
            Ok((ops, core))
        })?;
        self.core_from(core)
    }

    /// A handle for an existing core.
    pub fn resume_core(&self, discovery_key: &[u8; 32]) -> Result<Option<CoreStorage>> {
        match self.get_core(discovery_key)? {
            Some(core) if core.version != 0 => Ok(Some(self.core_from(core)?)),
            Some(_) | None => Ok(None),
        }
    }

    fn core_from(&self, core: Core) -> Result<CoreStorage> {
        if core.version == 0 {
            return Err(Error::Corrupt("core version 0 requires migration".into()));
        }
        Ok(CoreStorage {
            store: self.clone(),
            core_pointer: core.core_pointer,
            data_pointer: core.data_pointer,
        })
    }

    /// Removes a core: its row, alias, all `TL_CORE` rows and every data pointer.
    pub fn delete_core(&self, discovery_key: &[u8; 32]) -> Result<()> {
        if self.get_core(discovery_key)?.is_none() {
            return Ok(());
        }
        self.write_with(|store| {
            let Some(core) = store.get_core(discovery_key)? else {
                return Ok((Vec::new(), ()));
            };
            let sessions = store.sessions_at(core.core_pointer)?;
            let aliased = match &core.alias {
                Some(alias) => store
                    .get_alias(alias)?
                    .is_some_and(|current| current == *discovery_key),
                None => false,
            };
            let mut ops = vec![Op::Delete(keys::core_by_discovery_key(discovery_key))];
            if aliased && let Some(alias) = &core.alias {
                ops.push(Op::Delete(keys::core_by_alias(
                    &alias.namespace,
                    &alias.name,
                )));
            }
            ops.push(Op::DeleteRange(
                keys::core_range_start(core.core_pointer),
                keys::core_range_end(core.core_pointer),
            ));
            ops.push(Op::DeleteRange(
                keys::data_range_start(core.data_pointer),
                keys::data_range_end(core.data_pointer),
            ));
            ops.push(Op::DeleteTreeAll(core.data_pointer));
            if let Some(group) = store
                .get(&keys::core_group(core.core_pointer))?
                .map(CoreGroup::decode)
                .transpose()?
                && let Some(head) = store
                    .get(&keys::data_head(core.data_pointer))?
                    .map(CoreHead::decode)
                    .transpose()?
            {
                ops.push(Op::Delete(keys::group_entry(
                    group.pointer,
                    head.timestamp,
                    core.core_pointer,
                )));
            }
            for session in sessions {
                ops.push(Op::DeleteRange(
                    keys::data_range_start(session.data_pointer),
                    keys::data_range_end(session.data_pointer),
                ));
                ops.push(Op::DeleteTreeAll(session.data_pointer));
            }
            Ok((ops, ()))
        })
    }

    /// Auth, head and hints for many discovery keys (`getInfos`).
    pub fn get_infos(
        &self,
        discovery_keys: &[[u8; 32]],
        options: InfoOptions,
    ) -> Result<Vec<Option<Info>>> {
        let mut out = Vec::with_capacity(discovery_keys.len());
        for discovery_key in discovery_keys {
            let Some(core) = self.get_core(discovery_key)? else {
                out.push(None);
                continue;
            };
            if core.version == 0 {
                out.push(None);
                continue;
            }
            let auth = if options.auth {
                self.auth_at(core.core_pointer)?
            } else {
                None
            };
            let head = if options.head {
                self.get(&keys::data_head(core.data_pointer))?
                    .map(CoreHead::decode)
                    .transpose()?
            } else {
                None
            };
            let hints = if options.hints {
                self.get(&keys::data_hints(core.data_pointer))?
                    .map(Hints::decode)
                    .transpose()?
            } else {
                None
            };
            out.push(Some(Info {
                discovery_key: *discovery_key,
                core,
                auth,
                head,
                hints,
            }));
        }
        Ok(out)
    }

    fn sessions_at(&self, core_pointer: u64) -> Result<Vec<Session>> {
        match self.get(&keys::core_sessions(core_pointer))? {
            Some(bytes) => Session::decode_list(bytes),
            None => Ok(Vec::new()),
        }
    }

    // ---- aliases ----------------------------------------------------------

    /// `store.getAlias(alias)`; the value is a discovery key.
    pub fn get_alias(&self, alias: &Alias) -> Result<Option<[u8; 32]>> {
        let value = self.get(&keys::core_by_alias(&alias.namespace, &alias.name))?;
        match value {
            Some(value) => {
                Ok(Some(value[..].try_into().map_err(|_| {
                    Error::Corrupt("alias row is not a discovery key".into())
                })?))
            }
            None => Ok(None),
        }
    }

    pub fn set_alias(&self, alias: &Alias, discovery_key: &[u8; 32]) -> Result<()> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.apply_ops(vec![Op::Put(
            keys::core_by_alias(&alias.namespace, &alias.name),
            discovery_key.to_vec().into(),
        )])
    }

    /// Deletes the alias only when it still points at `discovery_key`.
    pub fn delete_alias(&self, alias: &Alias, discovery_key: &[u8; 32]) -> Result<bool> {
        if self.get_alias(alias)? != Some(*discovery_key) {
            return Ok(false);
        }
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.apply_ops(vec![Op::Delete(keys::core_by_alias(
            &alias.namespace,
            &alias.name,
        ))])?;
        Ok(true)
    }

    /// Every alias row, ordered by key.
    pub fn aliases(&self) -> Result<Vec<(Alias, [u8; 32])>> {
        let start = keys::core_by_alias_start();
        let end = keys::core_by_alias_end();
        let mut out = Vec::new();
        for (key, value) in self.range(&start, &end)? {
            let Some((namespace, name)) = keys::read_alias(&key) else {
                continue;
            };
            let discovery_key: [u8; 32] = value[..]
                .try_into()
                .map_err(|_| Error::Corrupt("alias row is not a discovery key".into()))?;
            out.push((Alias { namespace, name }, discovery_key));
        }
        Ok(out)
    }

    // ---- groups -----------------------------------------------------------

    /// `store.createGroup(topic)`: allocates the group on first use.
    pub fn create_group(&self, topic: &[u8; 32]) -> Result<u64> {
        if let Some(group) = self.get_group(topic)? {
            return Ok(group);
        }
        self.write_with(|store| {
            if let Some(group) = store.get_group(topic)? {
                return Ok((Vec::new(), group));
            }
            let mut head = store.head()?;
            let group = head.groups;
            head.groups += 1;
            let mut value = Writer::new();
            value.uint(group);
            Ok((
                vec![
                    Op::Put(keys::store_head(), head.encode()),
                    Op::Put(keys::group_topic(topic), value.finish()),
                ],
                group,
            ))
        })
    }

    pub fn get_group(&self, topic: &[u8; 32]) -> Result<Option<u64>> {
        match self.get(&keys::group_topic(topic))? {
            Some(value) => Reader::new(value)
                .uint()
                .map(Some)
                .map_err(|e| Error::Corrupt(format!("invalid group pointer: {e}"))),
            None => Ok(None),
        }
    }

    /// Group updates at or after `since`, descending (JS's stream default).
    pub fn group_updates(&self, group: u64, since: u64) -> Result<Vec<GroupRow>> {
        let start = keys::group_entry(group, since, 0);
        let end = keys::group_entry_end(group);
        let mut out = Vec::new();
        for (row, value) in self.range_reverse(&start, &end)? {
            let Some((timestamp, core_pointer)) = keys::read_group_entry(&row) else {
                continue;
            };
            if let Ok(key) = <[u8; 32]>::try_from(value.as_ref()) {
                out.push(GroupRow {
                    timestamp,
                    core_pointer,
                    key,
                });
            }
        }
        Ok(out)
    }

    /// Records a group update (`putGroupUpdate`).
    pub fn put_group_update(
        &self,
        group: u64,
        timestamp: u64,
        core_pointer: u64,
        key: &[u8; 32],
    ) -> Result<()> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.apply_ops(vec![Op::Put(
            keys::group_entry(group, timestamp, core_pointer),
            Bytes::copy_from_slice(&key[..]),
        )])
    }

    /// Deletes one group update (`deleteGroupUpdate`).
    pub fn delete_group_update(&self, group: u64, timestamp: u64, core_pointer: u64) -> Result<()> {
        if self.inner.read_only {
            return Err(Error::ReadOnly);
        }
        self.apply_ops(vec![Op::Delete(keys::group_entry(
            group,
            timestamp,
            core_pointer,
        ))])
    }

    /// Removes every row (`store.clear()`).
    pub fn clear(&self) -> Result<()> {
        self.write_with(|_| Ok((vec![Op::Clear], ())))
    }
}

/// What to store when creating a core.
#[derive(Clone, Default)]
pub struct CreateCore {
    pub key: [u8; 32],
    pub discovery_key: [u8; 32],
    pub manifest: Option<Manifest>,
    pub key_pair: Option<crate::rows::KeyPair>,
    pub encryption_key: Option<Bytes>,
    pub alias: Option<Alias>,
    pub user_data: Vec<(String, Bytes)>,
    /// Explicit `(corePointer, dataPointer)` (JS `createCore({ core })`).
    pub pointers: Option<(u64, u64)>,
}

/// Which parts of a core `get_infos` should load.
#[derive(Debug, Clone, Copy)]
pub struct InfoOptions {
    pub auth: bool,
    pub head: bool,
    pub hints: bool,
}

impl Default for InfoOptions {
    fn default() -> Self {
        Self {
            auth: true,
            head: true,
            hints: true,
        }
    }
}

/// One core plus its current data pointer.
#[derive(Clone)]
pub struct CoreStorage {
    store: Store,
    core_pointer: u64,
    data_pointer: u64,
}

impl CoreStorage {
    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn core_pointer(&self) -> u64 {
        self.core_pointer
    }

    pub fn data_pointer(&self) -> u64 {
        self.data_pointer
    }

    // ---- reads ------------------------------------------------------------

    pub fn get_auth(&self) -> Result<Option<Auth>> {
        self.store.auth_at(self.core_pointer)
    }

    pub fn get_sessions(&self) -> Result<Vec<Session>> {
        self.store.sessions_at(self.core_pointer)
    }

    pub fn get_group(&self) -> Result<Option<CoreGroup>> {
        match self.store.get(&keys::core_group(self.core_pointer))? {
            Some(bytes) => Ok(Some(CoreGroup::decode(bytes)?)),
            None => Ok(None),
        }
    }

    pub fn get_head(&self) -> Result<Option<CoreHead>> {
        match self.store.get(&keys::data_head(self.data_pointer))? {
            Some(bytes) => Ok(Some(CoreHead::decode(bytes)?)),
            None => Ok(None),
        }
    }

    pub fn get_hints(&self) -> Result<Option<Hints>> {
        match self.store.get(&keys::data_hints(self.data_pointer))? {
            Some(bytes) => Ok(Some(Hints::decode(bytes)?)),
            None => Ok(None),
        }
    }

    /// Block `index`.
    pub fn get_block(&self, index: u64) -> Result<Option<Bytes>> {
        self.store.get(&keys::data_block(self.data_pointer, index))
    }

    pub fn get_bitfield_page(&self, index: u64) -> Result<Option<Bytes>> {
        self.store
            .get(&keys::data_bitfield(self.data_pointer, index, 0))
    }

    /// Tree node `index`.
    pub fn get_tree_node(&self, index: u64) -> Result<Option<Node>> {
        self.store.with_db(|db| {
            let _read = self.store.inner.tree_io[tree_lock(self.data_pointer)]
                .read()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(node) = self.store.tree_cache().get((self.data_pointer, index)) {
                return Ok(Some(node));
            }
            let node = db
                .get(&keys::data_tree(self.data_pointer, index))?
                .map(|bytes| crate::rows::decode_tree_node(Bytes::from(bytes)))
                .transpose()?;
            if let Some(node) = node {
                self.store.tree_cache().put(self.data_pointer, node);
            }
            Ok(node)
        })
    }

    fn tree_reads(&self) -> [Option<RwLockReadGuard<'_, ()>>; TREE_LOCKS] {
        std::array::from_fn(|i| {
            (i == tree_lock(self.data_pointer)).then(|| {
                self.store.inner.tree_io[i]
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
            })
        })
    }

    /// Ordered tree reads in one multi-get; cached nodes need no I/O.
    pub fn get_tree_nodes(&self, indices: &[u64]) -> Result<Vec<Option<Node>>> {
        self.store.with_db(|db| {
            let _reads = self.tree_reads();
            let mut cache = self.store.tree_cache();
            let mut out = Vec::with_capacity(indices.len());
            let mut missing = Vec::new();
            let mut row_keys = Vec::new();
            for (slot, &index) in indices.iter().enumerate() {
                let node = cache.get((self.data_pointer, index));
                out.push(node);
                if node.is_none() {
                    missing.push(slot);
                    row_keys.push(keys::data_tree(self.data_pointer, index));
                }
            }
            drop(cache);
            if !missing.is_empty() {
                let values = db.multi_get(&row_keys)?;
                let mut cache = self.store.tree_cache();
                for (slot, value) in missing.into_iter().zip(values) {
                    if let Some(bytes) = value {
                        let node = crate::rows::decode_tree_node(Bytes::from(bytes))?;
                        cache.put(self.data_pointer, node);
                        out[slot] = Some(node);
                    }
                }
            }
            Ok(out)
        })
    }

    /// Missing prefix of an ancestor path, stopping at the first cached or persisted node.
    pub fn missing_tree_nodes(&self, indices: impl IntoIterator<Item = u64>) -> Result<u64> {
        self.store.with_db(|db| {
            let _reads = self.tree_reads();
            let mut cache = self.store.tree_cache();
            let mut row_keys = Vec::new();
            for index in indices {
                if cache.get((self.data_pointer, index)).is_some() {
                    break;
                }
                row_keys.push(keys::data_tree(self.data_pointer, index));
            }
            drop(cache);
            if row_keys.is_empty() {
                return Ok(0);
            }
            let values = db.multi_get(&row_keys)?;
            for (slot, value) in values.into_iter().enumerate() {
                if let Some(bytes) = value {
                    let node = crate::rows::decode_tree_node(Bytes::from(bytes))?;
                    self.store.tree_cache().put(self.data_pointer, node);
                    return Ok(slot as u64);
                }
            }
            Ok(row_keys.len() as u64)
        })
    }

    pub fn get_user_data(&self, key: &str) -> Result<Option<Bytes>> {
        self.store
            .get(&keys::data_user_data(self.data_pointer, key))
    }

    pub fn get_local(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.store.get(&keys::data_local(self.data_pointer, key))
    }

    pub fn get_mark(&self, index: u64) -> Result<Option<Bytes>> {
        self.store.get(&keys::data_mark(self.data_pointer, index))
    }

    /// Every stored block, ascending.
    pub fn blocks(&self) -> Result<Vec<(u64, Bytes)>> {
        let start = keys::data_block_start(self.data_pointer);
        let end = keys::data_tree_start(self.data_pointer);
        let mut out = Vec::new();
        for (key, value) in self.store.range(&start, &end)? {
            if let Some(index) = keys::read_block_index(&key) {
                out.push((index, value));
            }
        }
        Ok(out)
    }

    /// Every tree node, ascending.
    pub fn tree_nodes(&self) -> Result<Vec<(u64, Node)>> {
        let start = keys::data_tree_start(self.data_pointer);
        let end = keys::data_bitfield_start(self.data_pointer);
        let mut out = Vec::new();
        for (key, value) in self.store.range(&start, &end)? {
            if let Some(index) = keys::read_block_index(&key) {
                out.push((index, crate::rows::decode_tree_node(value)?));
            }
        }
        Ok(out)
    }

    /// Every bitfield page of kind 0, ascending.
    pub fn bitfield_pages(&self) -> Result<Vec<(u64, Bytes)>> {
        let start = keys::data_bitfield_start(self.data_pointer);
        let end = keys::data_user_data_start(self.data_pointer);
        let mut out = Vec::new();
        for (key, value) in self.store.range(&start, &end)? {
            if let Some((index, 0)) = keys::read_bitfield_index(&key) {
                out.push((index, value));
            }
        }
        Ok(out)
    }

    /// Every user-data value, by key.
    pub fn user_data_all(&self) -> Result<Vec<(String, Bytes)>> {
        let start = keys::data_user_data_start(self.data_pointer);
        let end = keys::data_user_data_end(self.data_pointer);
        let mut out = Vec::new();
        for (key, value) in self.store.range(&start, &end)? {
            if let Some(name) = keys::read_user_data_key(&key) {
                out.push((name, value));
            }
        }
        Ok(out)
    }

    // ---- writes -----------------------------------------------------------

    /// A write transaction for this core's current data pointer.
    pub fn write(&self) -> CoreTx {
        CoreTx {
            core_pointer: self.core_pointer,
            data_pointer: self.data_pointer,
            ops: Vec::new(),
        }
    }

    /// Applies a transaction atomically.
    pub fn flush(&self, tx: CoreTx) -> Result<()> {
        if tx.core_pointer != self.core_pointer || tx.data_pointer != self.data_pointer {
            return Err(Error::BadArgument(
                "transaction belongs to another core".into(),
            ));
        }
        self.store.apply_ops(tx.ops)
    }

    /// Compacts only the block key range `[start_block, end_block]` for this core.
    pub fn compact_blocks(
        &self,
        start_block: u64,
        end_block: u64,
        relocate_blobs: bool,
    ) -> Result<()> {
        self.store
            .compact_core_blocks(self.data_pointer, start_block, end_block, relocate_blobs)
    }
}

enum Op {
    Put(Vec<u8>, Bytes),
    PutTree(u64, Node),
    Delete(Vec<u8>),
    DeleteRange(Vec<u8>, Vec<u8>),
    DeleteTree(u64, u64),
    DeleteTreeRange(u64, u64, u64),
    DeleteTreeAll(u64),
    Clear,
}

/// Pending writes for one core, in JS `CoreTX`'s shape.
pub struct CoreTx {
    core_pointer: u64,
    data_pointer: u64,
    ops: Vec<Op>,
}

impl CoreTx {
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    fn put(&mut self, key: Vec<u8>, value: Bytes) {
        self.ops.push(Op::Put(key, value));
    }

    fn delete(&mut self, key: Vec<u8>) {
        self.ops.push(Op::Delete(key));
    }

    fn delete_range(&mut self, start: Vec<u8>, end: Vec<u8>) {
        self.ops.push(Op::DeleteRange(start, end));
    }

    pub fn set_auth(&mut self, auth: &Auth) {
        self.put(keys::core_auth(self.core_pointer), auth.encode());
    }

    pub fn set_group(&mut self, group: Option<CoreGroup>) {
        match group {
            Some(group) => self.put(keys::core_group(self.core_pointer), group.encode()),
            None => self.delete(keys::core_group(self.core_pointer)),
        }
    }

    pub fn set_head(&mut self, head: &CoreHead) {
        self.put(keys::data_head(self.data_pointer), head.encode());
    }

    /// `putGroupUpdate(groupPtr, timestamp, key)`: this core's entry in the
    /// group's update log, keyed by the head timestamp it stands for.
    pub fn put_group_update(&mut self, group: u64, timestamp: u64, key: &[u8; 32]) {
        self.put(
            keys::group_entry(group, timestamp, self.core_pointer),
            Bytes::copy_from_slice(key),
        );
    }

    pub fn delete_group_update(&mut self, group: u64, timestamp: u64) {
        self.delete(keys::group_entry(group, timestamp, self.core_pointer));
    }

    pub fn delete_head(&mut self) {
        self.delete(keys::data_head(self.data_pointer));
    }

    pub fn set_hints(&mut self, hints: &Hints) {
        self.put(keys::data_hints(self.data_pointer), hints.encode());
    }

    pub fn put_block(&mut self, index: u64, data: Bytes) {
        self.put(keys::data_block(self.data_pointer, index), data);
    }

    pub fn delete_block(&mut self, index: u64) {
        self.delete(keys::data_block(self.data_pointer, index));
    }

    pub fn delete_block_range(&mut self, start: u64, end: u64) {
        self.delete_range(
            keys::data_block(self.data_pointer, start),
            keys::data_block(self.data_pointer, end),
        );
    }

    pub fn put_bitfield_page(&mut self, index: u64, data: Bytes) {
        self.put(keys::data_bitfield(self.data_pointer, index, 0), data);
    }

    pub fn delete_bitfield_page(&mut self, index: u64) {
        self.delete(keys::data_bitfield(self.data_pointer, index, 0));
    }

    pub fn delete_bitfield_page_range(&mut self, start: u64, end: u64) {
        self.delete_range(
            keys::data_bitfield(self.data_pointer, start, 0),
            keys::data_bitfield(self.data_pointer, end, 0),
        );
    }

    pub fn put_tree_node(&mut self, node: Node) {
        self.ops.push(Op::PutTree(self.data_pointer, node));
    }

    pub fn delete_tree_node(&mut self, index: u64) {
        self.ops.push(Op::DeleteTree(self.data_pointer, index));
    }

    pub fn delete_tree_range(&mut self, start: u64, end: u64) {
        self.ops
            .push(Op::DeleteTreeRange(self.data_pointer, start, end));
    }

    pub fn put_user_data(&mut self, key: &str, value: Option<Bytes>) {
        let row = keys::data_user_data(self.data_pointer, key);
        match value {
            Some(value) => self.put(row, value),
            None => self.delete(row),
        }
    }

    pub fn put_mark(&mut self, index: u64, data: Bytes) {
        self.put(keys::data_mark(self.data_pointer, index), data);
    }

    pub fn delete_mark(&mut self, index: u64) {
        self.delete(keys::data_mark(self.data_pointer, index));
    }

    pub fn delete_mark_range(&mut self, start: u64, end: u64) {
        self.delete_range(
            keys::data_mark(self.data_pointer, start),
            keys::data_mark(self.data_pointer, end),
        );
    }

    pub fn put_local(&mut self, key: &[u8], value: Bytes) {
        self.put(keys::data_local(self.data_pointer, key), value);
    }

    pub fn delete_local(&mut self, key: &[u8]) {
        self.delete(keys::data_local(self.data_pointer, key));
    }

    pub fn delete_local_range(&mut self, start: &[u8], end: Option<&[u8]>) {
        self.delete_range(
            keys::data_local(self.data_pointer, start),
            match end {
                Some(end) => keys::data_local(self.data_pointer, end),
                None => keys::data_local_end(self.data_pointer),
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_store_reclaims_blobs_without_files_and_reopens_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peer");
        let options = StoreOptions {
            memory: true,
            ..Default::default()
        };
        let store = Store::open_with_options(&path, options.clone()).unwrap();
        let storage = store
            .create_core(CreateCore {
                key: [1; 32],
                discovery_key: [2; 32],
                ..Default::default()
            })
            .unwrap();
        for start in (0..32).step_by(4) {
            let mut tx = storage.write();
            for index in start..start + 4 {
                tx.put_block(index, Bytes::from(vec![index as u8; 512 * 1024]));
            }
            storage.flush(tx).unwrap();
            store.flush().unwrap();
        }
        let blob_bytes = || store.with_db(|db| db.live_blob_file_size()).unwrap();
        let before = blob_bytes();
        assert!(before > 0);
        let mut tx = storage.write();
        tx.delete_block_range(0, 24);
        storage.flush(tx).unwrap();
        store.compact(false).unwrap();
        assert!(
            blob_bytes() < before / 2,
            "evicted blob storage must be freed"
        );
        assert!(storage.get_block(0).unwrap().is_none());
        assert!(storage.get_block(31).unwrap().is_some());
        assert!(
            !path.exists(),
            "in-memory store must not create directories on disk"
        );
        store.close();
        drop(storage);
        drop(store);
        let reopened = Store::open_with_options(&path, options).unwrap();
        assert!(reopened.cores().unwrap().is_empty());
        assert!(
            !path.exists(),
            "reopening an in-memory store must not create directories on disk"
        );
    }

    #[test]
    fn tree_io_for_one_data_pointer_does_not_lock_another() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let cores: Vec<_> = (1..=2)
            .map(|key| {
                store
                    .create_core(CreateCore {
                        key: [key; 32],
                        discovery_key: [key; 32],
                        ..Default::default()
                    })
                    .unwrap()
            })
            .collect();
        let node = Node {
            index: 0,
            size: 1,
            hash: [1; 32],
        };
        let first = tree_lock(cores[0].data_pointer());
        let _writing = store.inner.tree_io[first].write().unwrap();
        let mut tx = cores[1].write();
        tx.put_tree_node(node);
        cores[1].flush(tx).unwrap();
        assert_eq!(cores[1].get_tree_node(0).unwrap(), Some(node));
        assert_eq!(
            cores[1].get_tree_nodes(&[0, 1]).unwrap(),
            vec![Some(node), None]
        );
        assert_eq!(cores[1].missing_tree_nodes([1, 0]).unwrap(), 1);
    }

    #[test]
    fn streaming_compaction_gates_relocation_and_reclaims_trimmed_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store
            .with_db(|db| db.set_test_blob_file_size(4_194_304))
            .unwrap();
        let storage = store
            .create_core(CreateCore {
                key: [1; 32],
                discovery_key: [2; 32],
                ..Default::default()
            })
            .unwrap();
        for start in (0..16).step_by(4) {
            let mut tx = storage.write();
            for index in start..start + 4 {
                tx.put_block(index, Bytes::from(vec![index as u8; 1024 * 1024]));
            }
            storage.flush(tx).unwrap();
            store.flush().unwrap();
        }
        store.compact(true).unwrap();
        let blobs = || {
            let mut files: Vec<_> = std::fs::read_dir(dir.path().join("db"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "blob"))
                .collect();
            files.sort();
            files
        };
        let before = blobs();
        assert!(
            before.len() >= 4,
            "exercise the oldest quarter of multiple blob files"
        );
        store.compact(false).unwrap();
        assert_eq!(
            blobs(),
            before,
            "a wholly live cache must not relocate blob files"
        );
        for index in 0..16 {
            assert_eq!(
                storage.get_block(index).unwrap().unwrap(),
                Bytes::from(vec![index as u8; 1024 * 1024])
            );
        }
        let mut tx = storage.write();
        tx.delete_block(0);
        storage.flush(tx).unwrap();
        store.flush().unwrap();
        store.compact(false).unwrap();
        assert_eq!(blobs(), before, "a mostly live cache must stay put");
        let before_bytes: u64 = before.iter().map(|p| p.metadata().unwrap().len()).sum();
        let mut tx = storage.write();
        for index in 0..16 {
            if index % 4 < 2 {
                tx.delete_block(index);
            }
        }
        storage.flush(tx).unwrap();
        store.flush().unwrap();
        store.compact(false).unwrap();
        let after_bytes: u64 = blobs().iter().map(|p| p.metadata().unwrap().len()).sum();
        assert!(
            after_bytes < before_bytes * 3 / 4,
            "trimmed space was not reclaimed"
        );
        for index in 0..16 {
            let block = storage.get_block(index).unwrap();
            if index % 4 < 2 {
                assert!(block.is_none());
            } else {
                assert_eq!(block.unwrap(), Bytes::from(vec![index as u8; 1024 * 1024]));
            }
        }
    }

    #[test]
    fn group_pointers_use_compact_uint_bytes() {
        const CASES: &[(u64, &[u8])] = &[
            (252, &[0xfc]),
            (253, &[0xfd, 0xfd, 0x00]),
            (65_536, &[0xfe, 0x00, 0x00, 0x01, 0x00]),
        ];
        for (group, expected) in CASES {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(dir.path()).unwrap();
            let head = StoreHead {
                groups: *group,
                ..Default::default()
            };
            store
                .apply_ops(vec![Op::Put(keys::store_head(), head.encode())])
                .unwrap();
            let topic = [*group as u8; 32];
            assert_eq!(store.create_group(&topic).unwrap(), *group);
            assert_eq!(
                store.get(&keys::group_topic(&topic)).unwrap().as_deref(),
                Some(*expected)
            );
            assert_eq!(store.get_group(&topic).unwrap(), Some(*group));
        }
    }

    #[test]
    fn version_zero_core_is_not_resumed() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let discovery_key = [7; 32];
        let core = Core {
            version: 0,
            core_pointer: 0,
            data_pointer: 0,
            alias: None,
        };
        store
            .apply_ops(vec![Op::Put(
                keys::core_by_discovery_key(&discovery_key),
                core.encode(),
            )])
            .unwrap();
        assert!(store.resume_core(&discovery_key).unwrap().is_none());
        assert!(
            store
                .get_infos(&[discovery_key], InfoOptions::default())
                .unwrap()[0]
                .is_none()
        );
        assert!(matches!(
            store.create_core(CreateCore {
                discovery_key,
                ..Default::default()
            }),
            Err(Error::Corrupt(_))
        ));
    }

    #[test]
    fn suspension_releases_the_database_lock() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.suspend().unwrap();
        let reopened = Store::open(dir.path()).unwrap();
        reopened.close();
        store.resume().unwrap();
        assert_eq!(store.head().unwrap(), StoreHead::default());
    }

    #[test]
    fn concurrent_accesses_hold_the_shared_gate() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let first_store = store.clone();
        let first_barrier = barrier.clone();
        let first = std::thread::spawn(move || {
            let _access = first_store.access_gate().unwrap();
            first_barrier.wait();
        });
        let _access = store.access_gate().unwrap();
        barrier.wait();
        first.join().unwrap();
    }

    #[test]
    fn resume_on_active_store_returns_immediately_while_access_gate_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let holder_store = store.clone();
        let holder = std::thread::spawn(move || {
            let _access = holder_store.access_gate().unwrap();
            held_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });

        held_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("holder acquired access_gate");

        let resume_store = store.clone();
        let (res_tx, res_rx) = std::sync::mpsc::channel();
        let resumer = std::thread::spawn(move || {
            res_tx.send(resume_store.resume()).unwrap();
        });

        let resume_result = res_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("resume() on an already-active store must not block on access_gate.write()");
        assert!(resume_result.is_ok(), "unexpected error: {resume_result:?}");

        let _ = release_tx.send(());
        holder.join().unwrap();
        resumer.join().unwrap();
    }

    #[test]
    fn concurrent_reads_and_ranges_proceed_during_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let core = store
            .create_core(CreateCore {
                key: [0x11; 32],
                discovery_key: [0x22; 32],
                ..Default::default()
            })
            .unwrap();
        let block = Bytes::from(vec![0xABu8; 8 * 1024]);
        for batch_idx in 0u64..4 {
            let mut tx = core.write();
            for i in batch_idx * 40..(batch_idx + 1) * 40 {
                tx.put_block(i, block.clone());
            }
            core.flush(tx).unwrap();
            store.flush().unwrap();
        }

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let done = Arc::new(AtomicBool::new(false));
        let compact_store = store.clone();
        let compact_barrier = barrier.clone();
        let compact_done = done.clone();
        let compactor = std::thread::spawn(move || {
            compact_barrier.wait();
            for _ in 0..3 {
                compact_store.compact(true).unwrap();
            }
            compact_done.store(true, Ordering::Release);
        });

        barrier.wait();
        let mut reads = 0usize;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !done.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
            assert_eq!(core.get_block(0).unwrap().as_ref(), Some(&block));
            let rows = store.range(&[0u8], &[0xFFu8]).unwrap();
            assert!(!rows.is_empty());
            reads += 1;
        }
        compactor.join().unwrap();
        assert!(reads > 0, "expected concurrent reads during compaction");
    }

    #[test]
    fn close_interrupts_inflight_compaction_and_releases_lock() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let core = store
            .create_core(CreateCore {
                key: [0x33; 32],
                discovery_key: [0x44; 32],
                ..Default::default()
            })
            .unwrap();
        let block = Bytes::from(vec![0xCDu8; 16 * 1024]);
        for batch_idx in 0u64..4 {
            let mut tx = core.write();
            for i in batch_idx * 64..(batch_idx + 1) * 64 {
                tx.put_block(i, block.clone());
            }
            core.flush(tx).unwrap();
            store.flush().unwrap();
        }

        let started = Arc::new(std::sync::Barrier::new(2));
        let compact_store = store.clone();
        let compact_started = started.clone();
        let compactor = std::thread::spawn(move || {
            compact_started.wait();
            let _ = compact_store.compact(true);
        });

        started.wait();
        let (closed_tx, closed_rx) = std::sync::mpsc::channel();
        let close_store = store.clone();
        let closer = std::thread::spawn(move || {
            close_store.close();
            closed_tx.send(()).unwrap();
        });

        closed_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("Store::close() must not deadlock behind compaction");
        closer.join().unwrap();
        compactor.join().unwrap();
        drop(core);
        drop(store);

        // Lock was cleanly released and data remains readable after reopen.
        let reopened = Store::open(dir.path()).unwrap();
        let reopened_core = reopened.resume_core(&[0x44; 32]).unwrap().unwrap();
        assert_eq!(reopened_core.get_block(0).unwrap().as_ref(), Some(&block));
    }

    #[test]
    fn compact_core_blocks_reclaims_target_core_without_disturbing_other_core() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store
            .with_db(|db| db.set_test_blob_file_size(4_194_304))
            .unwrap();

        let core_a = store
            .create_core(CreateCore {
                key: [0x11; 32],
                discovery_key: [0x12; 32],
                ..Default::default()
            })
            .unwrap();
        let core_b = store
            .create_core(CreateCore {
                key: [0x21; 32],
                discovery_key: [0x22; 32],
                ..Default::default()
            })
            .unwrap();

        let blobs = || {
            let mut files: Vec<_> = std::fs::read_dir(dir.path().join("db"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "blob"))
                .collect();
            files.sort();
            files
        };

        // Write 4 MiB of blocks to core A and flush into its own SST/blob files.
        let mut tx_a = core_a.write();
        for index in 0u64..8 {
            tx_a.put_block(index, Bytes::from(vec![(0x10 + index) as u8; 512 * 1024]));
        }
        core_a.flush(tx_a).unwrap();
        store.flush().unwrap();
        let blobs_after_a = blobs();
        assert!(
            !blobs_after_a.is_empty(),
            "expected blob file(s) for core A"
        );

        // Write 4 MiB of blocks to core B and flush into distinct SST/blob files.
        let mut tx_b = core_b.write();
        for index in 0u64..8 {
            tx_b.put_block(index, Bytes::from(vec![(0x80 + index) as u8; 512 * 1024]));
        }
        core_b.flush(tx_b).unwrap();
        store.flush().unwrap();
        let blobs_after_b = blobs();
        let core_b_blobs: Vec<_> = blobs_after_b
            .iter()
            .filter(|p| !blobs_after_a.contains(p))
            .cloned()
            .collect();
        assert!(
            !core_b_blobs.is_empty(),
            "expected distinct blob file(s) for core B"
        );

        let before_bytes: u64 = blobs_after_b
            .iter()
            .map(|p| p.metadata().unwrap().len())
            .sum();

        // Clear all blocks of core A and run targeted block-range compaction for core A only.
        let mut del = core_a.write();
        del.delete_block_range(0, 8);
        core_a.flush(del).unwrap();
        store.flush().unwrap();

        store
            .compact_core_blocks(core_a.data_pointer(), 0, 8, true)
            .unwrap();

        let after_blobs = blobs();
        let after_bytes: u64 = after_blobs
            .iter()
            .map(|p| p.metadata().unwrap().len())
            .sum();

        assert!(
            after_bytes < before_bytes * 3 / 4,
            "core A's cleared blocks must be reclaimed (before={before_bytes}, after={after_bytes})"
        );
        for b_blob in &core_b_blobs {
            assert!(
                after_blobs.contains(b_blob),
                "core B blob file {} must remain untouched after compacting core A",
                b_blob.display()
            );
        }

        // Inverted range is a fast no-op.
        store
            .compact_core_blocks(core_a.data_pointer(), 8, 0, true)
            .unwrap();
        assert_eq!(blobs(), after_blobs);

        for index in 0u64..8 {
            assert!(core_a.get_block(index).unwrap().is_none());
            assert_eq!(
                core_b.get_block(index).unwrap().unwrap(),
                Bytes::from(vec![(0x80 + index) as u8; 512 * 1024])
            );
        }
    }

    /// The cleared block sits alone in its own SST and blob file, so only a range that reaches
    /// `end_block` can reclaim it.
    #[test]
    fn compact_blocks_includes_the_end_block() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let core = store
            .create_core(CreateCore {
                key: [0x11; 32],
                discovery_key: [0x12; 32],
                ..Default::default()
            })
            .unwrap();
        store.flush().unwrap();

        let mut put = core.write();
        put.put_block(7, Bytes::from(vec![0x5a; 2 * 1024 * 1024]));
        core.flush(put).unwrap();
        store.flush().unwrap();

        let mut del = core.write();
        del.delete_block_range(7, 8);
        core.flush(del).unwrap();
        store.flush().unwrap();

        let blob_bytes = || -> u64 {
            std::fs::read_dir(dir.path().join("db"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "blob"))
                .map(|path| path.metadata().unwrap().len())
                .sum()
        };
        let before = blob_bytes();
        assert!(
            before >= 2 * 1024 * 1024,
            "expected a blob file for block 7"
        );

        core.compact_blocks(0, 6, true).unwrap();
        assert_eq!(blob_bytes(), before, "block 7 is outside [0, 6]");

        core.compact_blocks(0, 7, true).unwrap();
        assert_eq!(blob_bytes(), 0, "block 7 is the inclusive end of [0, 7]");
    }

    #[test]
    fn extra_cf_put_get_delete_batch_prefix_scan_flush_and_suspend_resume() {
        const LOCAL_CF: &str = "peartube/local-db";

        let dir = tempfile::tempdir().unwrap();
        let options = StoreOptions {
            extra_column_families: vec![LOCAL_CF.to_string(), LOCAL_CF.to_string()],
            ..Default::default()
        };
        let store = Store::open_with_options(dir.path(), options.clone()).unwrap();

        // Missing key and unknown CF.
        assert_eq!(store.cf_get(LOCAL_CF, b"missing").unwrap(), None);
        assert!(store.cf_get("peartube/nonexistent", b"k").is_err());
        // Reserved and invalid CF names are rejected by every cf_* entry point.
        for reserved in ["default", "corestore", "", "bad\0name"] {
            assert!(matches!(
                store.cf_get(reserved, b"k"),
                Err(Error::BadArgument(_))
            ));
            assert!(matches!(
                store.cf_put(reserved, b"k", b"v"),
                Err(Error::BadArgument(_))
            ));
            assert!(matches!(
                store.cf_delete(reserved, b"k"),
                Err(Error::BadArgument(_))
            ));
            assert!(matches!(
                store.cf_write_batch(reserved, &[]),
                Err(Error::BadArgument(_))
            ));
            assert!(matches!(
                store.cf_scan_prefix(reserved, b""),
                Err(Error::BadArgument(_))
            ));
            assert!(matches!(
                store.cf_flush(reserved),
                Err(Error::BadArgument(_))
            ));
        }

        // Single put, get, delete, and isolation from corestore CF.
        store.cf_put(LOCAL_CF, b"meta:version", b"1").unwrap();
        assert_eq!(
            store.cf_get(LOCAL_CF, b"meta:version").unwrap().as_deref(),
            Some(&b"1"[..])
        );
        assert_eq!(store.get(b"meta:version").unwrap(), None);

        store.cf_delete(LOCAL_CF, b"meta:version").unwrap();
        assert_eq!(store.cf_get(LOCAL_CF, b"meta:version").unwrap(), None);

        // Atomic write batch with puts and deletes, plus empty batch no-op.
        store.cf_write_batch(LOCAL_CF, &[]).unwrap();
        store
            .cf_write_batch(
                LOCAL_CF,
                &[
                    CfWriteOp::Put(b"item:01".to_vec(), b"alpha".to_vec()),
                    CfWriteOp::Put(b"item:02".to_vec(), b"beta".to_vec()),
                    CfWriteOp::Put(b"item:03".to_vec(), b"gamma".to_vec()),
                    CfWriteOp::Put(b"other:01".to_vec(), b"delta".to_vec()),
                    CfWriteOp::Put(vec![0xff, 0xff, 0x01], b"high-a".to_vec()),
                    CfWriteOp::Put(vec![0xff, 0xff, 0x02], b"high-b".to_vec()),
                ],
            )
            .unwrap();
        store
            .cf_write_batch(
                LOCAL_CF,
                &[
                    CfWriteOp::Delete(b"item:02".to_vec()),
                    CfWriteOp::Put(b"item:04".to_vec(), b"epsilon".to_vec()),
                ],
            )
            .unwrap();

        // Prefix scans: normal prefix, 0xFF boundary prefix, non-matching prefix, empty prefix.
        assert_eq!(
            store.cf_scan_prefix(LOCAL_CF, b"item:").unwrap(),
            vec![
                (b"item:01".to_vec(), b"alpha".to_vec()),
                (b"item:03".to_vec(), b"gamma".to_vec()),
                (b"item:04".to_vec(), b"epsilon".to_vec()),
            ]
        );
        assert_eq!(
            store.cf_scan_prefix(LOCAL_CF, &[0xff, 0xff]).unwrap(),
            vec![
                (vec![0xff, 0xff, 0x01], b"high-a".to_vec()),
                (vec![0xff, 0xff, 0x02], b"high-b".to_vec()),
            ]
        );
        assert!(store.cf_scan_prefix(LOCAL_CF, b"nope:").unwrap().is_empty());
        assert_eq!(store.cf_scan_prefix(LOCAL_CF, b"").unwrap().len(), 6);

        // Flush extra CF and verify data survives suspend/resume.
        store.cf_flush(LOCAL_CF).unwrap();
        store.cf_put(LOCAL_CF, b"item:05", b"zeta").unwrap();
        store.suspend().unwrap();
        store.resume().unwrap();

        assert_eq!(
            store.cf_get(LOCAL_CF, b"item:01").unwrap().as_deref(),
            Some(&b"alpha"[..])
        );
        assert_eq!(
            store.cf_get(LOCAL_CF, b"item:05").unwrap().as_deref(),
            Some(&b"zeta"[..])
        );
        store.cf_put(LOCAL_CF, b"item:06", b"eta").unwrap();
        store.close();
        drop(store);

        // Reopen RW and verify flushed + WAL-persisted rows remain intact.
        let reopened = Store::open_with_options(dir.path(), options).unwrap();
        assert_eq!(
            reopened.cf_scan_prefix(LOCAL_CF, b"item:").unwrap(),
            vec![
                (b"item:01".to_vec(), b"alpha".to_vec()),
                (b"item:03".to_vec(), b"gamma".to_vec()),
                (b"item:04".to_vec(), b"epsilon".to_vec()),
                (b"item:05".to_vec(), b"zeta".to_vec()),
                (b"item:06".to_vec(), b"eta".to_vec()),
            ]
        );
        reopened.close();
        drop(reopened);

        // Reopen read-only: reads and prefix scans work, writes are rejected with ReadOnly.
        let ro = Store::open_read_only(dir.path()).unwrap();
        assert_eq!(
            ro.cf_get(LOCAL_CF, b"item:06").unwrap().as_deref(),
            Some(&b"eta"[..])
        );
        assert_eq!(ro.cf_scan_prefix(LOCAL_CF, b"other:").unwrap().len(), 1);
        assert!(matches!(
            ro.cf_put(LOCAL_CF, b"k", b"v"),
            Err(Error::ReadOnly)
        ));
        assert!(matches!(ro.cf_delete(LOCAL_CF, b"k"), Err(Error::ReadOnly)));
        assert!(matches!(
            ro.cf_write_batch(LOCAL_CF, &[]),
            Err(Error::ReadOnly)
        ));
        assert!(matches!(ro.cf_flush(LOCAL_CF), Err(Error::ReadOnly)));
        ro.close();
    }

    #[test]
    fn open_rejects_empty_or_nul_extra_column_family_names() {
        let dir = tempfile::tempdir().unwrap();
        for (index, name) in [String::new(), "bad\0name".to_string()]
            .into_iter()
            .enumerate()
        {
            let err = Store::open_with_options(
                &dir.path().join(format!("invalid-{index}")),
                StoreOptions {
                    extra_column_families: vec![name],
                    ..Default::default()
                },
            )
            .err()
            .expect("invalid extra column family name must be rejected");
            assert!(matches!(err, Error::BadArgument(_)));
        }
        let reserved = Store::open_with_options(
            &dir.path().join("reserved"),
            StoreOptions {
                extra_column_families: vec!["default".into(), "corestore".into()],
                ..Default::default()
            },
        )
        .expect("reserved extra names are ignored");
        reserved.close();
    }

    #[test]
    fn reopening_existing_store_with_extra_cf_preserves_hypercore_blocks() {
        const LOCAL_CF: &str = "peartube/local-db";

        let dir = tempfile::tempdir().unwrap();
        let key = [0x42; 32];
        let discovery_key = [0x24; 32];
        let small_block = Bytes::from_static(b"existing-hypercore-inline-block");
        let large_block = Bytes::from(vec![0xABu8; 64 * 1024]);
        let wal_block = Bytes::from_static(b"existing-hypercore-wal-block");

        // 1. Create a legacy store with NO extra column families, flush blocks, and leave one in WAL.
        let legacy = Store::open(dir.path()).unwrap();
        let core = legacy
            .create_core(CreateCore {
                key,
                discovery_key,
                ..Default::default()
            })
            .unwrap();
        let mut tx = core.write();
        tx.put_block(0, small_block.clone());
        tx.put_block(1, large_block.clone());
        core.flush(tx).unwrap();
        legacy.flush().unwrap();

        let mut wal_tx = core.write();
        wal_tx.put_block(2, wal_block.clone());
        core.flush(wal_tx).unwrap();
        legacy.close();
        drop(core);
        drop(legacy);

        let existing_blobs: Vec<PathBuf> = {
            let mut files: Vec<_> = std::fs::read_dir(dir.path().join("db"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "blob"))
                .collect();
            files.sort();
            files
        };

        // 2. Reopen the SAME existing DB with `extra_column_families: ["peartube/local-db"]`.
        let store = Store::open_with_options(
            dir.path(),
            StoreOptions {
                extra_column_families: vec![LOCAL_CF.to_string()],
                ..Default::default()
            },
        )
        .unwrap();

        // All pre-existing Hypercore blocks must be completely intact and blob files untouched.
        let resumed = store.resume_core(&discovery_key).unwrap().unwrap();
        assert_eq!(resumed.get_block(0).unwrap(), Some(small_block.clone()));
        assert_eq!(resumed.get_block(1).unwrap(), Some(large_block.clone()));
        assert_eq!(resumed.get_block(2).unwrap(), Some(wal_block.clone()));

        // Read/write/scan/flush cleanly on the newly added extra CF.
        assert_eq!(store.cf_get(LOCAL_CF, b"k1").unwrap(), None);
        store.cf_put(LOCAL_CF, b"ns:a", b"one").unwrap();
        store
            .cf_write_batch(
                LOCAL_CF,
                &[
                    CfWriteOp::Put(b"ns:b".to_vec(), b"two".to_vec()),
                    CfWriteOp::Put(b"ns:c".to_vec(), b"three".to_vec()),
                ],
            )
            .unwrap();
        store.cf_flush(LOCAL_CF).unwrap();
        assert_eq!(
            store.cf_scan_prefix(LOCAL_CF, b"ns:").unwrap(),
            vec![
                (b"ns:a".to_vec(), b"one".to_vec()),
                (b"ns:b".to_vec(), b"two".to_vec()),
                (b"ns:c".to_vec(), b"three".to_vec()),
            ]
        );

        // Existing Hypercore blob files were not rewritten.
        for blob in &existing_blobs {
            assert!(
                blob.exists(),
                "existing blob file {} must remain untouched",
                blob.display()
            );
        }
        assert_eq!(resumed.get_block(0).unwrap(), Some(small_block.clone()));
        assert_eq!(resumed.get_block(1).unwrap(), Some(large_block.clone()));
        assert_eq!(resumed.get_block(2).unwrap(), Some(wal_block.clone()));

        store.close();
        drop(resumed);
        drop(store);

        // 3. Reopen without extra_column_families and verify existing Hypercore + extra CF coexist.
        let plain = Store::open(dir.path()).unwrap();
        let plain_core = plain.resume_core(&discovery_key).unwrap().unwrap();
        assert_eq!(plain_core.get_block(0).unwrap(), Some(small_block));
        assert_eq!(plain_core.get_block(1).unwrap(), Some(large_block));
        assert_eq!(plain_core.get_block(2).unwrap(), Some(wal_block));
        assert_eq!(
            plain.cf_get(LOCAL_CF, b"ns:b").unwrap().as_deref(),
            Some(&b"two"[..])
        );
        plain.close();
    }
}
