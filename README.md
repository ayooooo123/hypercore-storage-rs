# hypercore-storage-rs

`hypercore-storage-rs` is a Rust port of npm [`hypercore-storage`](https://github.com/holepunchto/hypercore-storage) **3.4.0** (the storage engine behind `corestore` 7.16.1 and `hypercore` 11.40.3). It is built for Rust P2P developers whose applications need to open, read, and write the exact on-disk Corestore directory format interchangeably with Node.js peers.

A directory written by the JS stack opens here and vice versa. The full key and row specification lives in [`docs/format.md`](docs/format.md).

## Quick Start

```rust
use hypercore_storage::{CreateCore, Store};

let store = Store::open(std::path::Path::new("./db"))?;
let core = store.create_core(CreateCore {
    key,
    discovery_key,
    ..Default::default()
})?;

let mut tx = core.write();
tx.put_block(0, bytes::Bytes::from_static(b"hello"));
tx.set_head(&hypercore_storage::CoreHead { length: 1, ..Default::default() });
core.flush(tx)?;

let block = core.get_block(0)?.unwrap();
assert_eq!(&block[..], b"hello");
# Ok::<(), hypercore_storage::Error>(())
```

### Backends & Features

Two mutually exclusive storage backends are supported via Cargo features (enabling both or neither is a compile error):

- `tinyrocks-backend` *(default)* — Pure-Rust `tinyrocks` engine (`../tinyrocks-rs`) reading and writing the exact `hypercore-storage` 3.4.0 format with no C++ build.
- `rocksdb-backend` — `rocksdb` crate (`--no-default-features --features rocksdb-backend`).
- `fault-injection` — Enables the `durability_boundaries` test target; with `tinyrocks-backend` it also enables `tinyrocks`'s real I/O fault injection.

Requires Rust **1.90+** (2024 edition) and sibling checkouts (`../compact-encoding-rs`, `../hyperschema-rs`, and `../tinyrocks-rs` for the default backend).

## Core Types

- `Store` — Corestore-level operations: store head (counters, primary key as `seed`, `defaultDiscoveryKey`), discovery-key index, aliases, groups and their update log, `get_infos`, `delete_core`, `clear`, `read_only`, `flush`, `suspend`, `resume`, and `close`.
- `CoreStorage` — One core and its active data pointer: auth, sessions, group, head, hints, blocks, tree nodes, bitfield pages, user data, local entries, and marks, each stored in its own row.
- `CoreTx` — JS `CoreTX` in snake_case: `set_auth`, `set_head`, `set_hints`, `put_block`, `delete_block_range`, `put_tree_node`, `put_bitfield_page`, `put_user_data`, `put_local`, `put_mark`, and group updates. Each transaction commits as one atomic `WriteBatch`.

Named-session rows written by JS are preserved, and `delete_core` removes their data ranges with their parent core.

## Durability, Memory & Compaction

- **WAL-free cache mode:** `Store::open_with_options(path, StoreOptions { wal: false, ..Default::default() })` skips WAL writes for re-fetchable caches only; a crash can lose unflushed whole batches (normal shutdown still flushes), while blocks, tree nodes, and bitfield rows remain atomic in one column family. `Store::open` keeps the WAL enabled for owned data.
- **In-memory mode:** `Store::open_memory()` or `StoreOptions { memory: true, ..Default::default() }` opens a process-local in-memory database (RocksDB MemEnv or `tinyrocks` memory DB), WAL-free, without creating directories or files on disk. Reopening starts empty; flush, eviction, and blob GC release memory normally. Callers must bound live data and leave headroom for memtables and transient GC copies.
- **RocksDB runtime budgets (`rocksdb-backend`):** Process-wide shared block cache (including index/filter blocks) defaults to **8 MiB** on Android/iOS, **256 MiB** on macOS, and **512 MiB** on Linux/other (overridable via `PEARTUBE_ROCKS_CACHE_MB`, clamped to 8–4096 MiB), with at most **48** open files per DB on Android/iOS and **512** on desktop/Linux. A soft 32 MiB shared write-buffer flush target pairs with two 12 MiB memtables (32 MiB on macOS) per `corestore` column family; global writer stalling is disabled so an oversized batch in one idle DB cannot deadlock another. Incremental sync runs every 1 MiB with 3 background jobs (4 on macOS) and 2 file-opening threads. Each Corestore directory is one DB, not one per core.
- **Shared tree-node LRU:** Every `Store` maintains a 32,768-node on-demand LRU (~4 MiB) of present tree nodes keyed by `(data_pointer, index)`, synchronized across 32 fixed lock stripes by data pointer (the LRU mutex never wraps DB I/O). `get_tree_nodes` preserves order and batches multiple misses into one multi-get; `missing_tree_nodes` stops at the first cached ancestor with zero allocation on hit. Committed tree writes populate the cache without re-decoding.
- **Blob GC & compaction:** Automatic metadata compactions leave live blobs in place (age cutoff 0). `Store::compact(false)` is non-exclusive: it applies tombstones first and only runs a blob-reclaim pass if at least 25% of remaining blob bytes are garbage (retaining ~4/3 of live bytes between trims, excluding WAL/SST/temp output). `Store::compact(true)` forces full relocation for an explicit wipe. Manual passes are serialized and block, so run them on a blocking executor.

None of these options change any row, table, or wire encoding.

## Deviations from npm

`Store::suspend()` flushes the WAL and memtables, closes the database handle (releasing the directory lock), and reopens it on `resume()`. Operations started while suspended wait for `resume()`; `close()` wakes them with `Error::Closed`. Memory stores leave their handle open, so suspend and resume are no-ops.

## Tests

```sh
cargo test                                                                # default tinyrocks-backend
cargo test --no-default-features --features rocksdb-backend               # RocksDB backend
cargo test --features fault-injection --test durability_boundaries        # crash/durability boundaries
```

The JS handoff and crash interop suites live in [`hypercore-rs`](../hypercore-rs) (`tests/storage_switch.rs`, `tests/storage_crash.rs`).

## Throughput

Append and read of 1 GiB of 512 KiB blocks through `hypercore::Core` on an `aarch64` Mac (`cargo run --release --example storage_bench -- <dir> 1024`, from `../hypercore-rs`):

- **Append:** 1.6–2.3 s for 1024 MiB → **440–630 MiB/s** (including BLAKE2b hashing and signing every batch)
- **Read back:** 180–490 ms → **2.1–5.6 GiB/s** from the page cache

Six runs, no `sync` in between; the spread is other builds on the same machine. The first, cold run wrote at 283 MiB/s.

For a paced 256 MiB ingest (512 KiB values, 20 ms between eight-block bursts), three local arm64 Mac runs reduced peak memtables from 76 MiB to 12 MiB and maximum RSS from 102–126 MiB to 43–53 MiB (measured under the 8 MiB shared cache budget vs the 32 MiB/DB RocksDB default; smaller flushes produced more table readers, 7.6 KiB → 37.9 KiB in that workload).

## Documentation

- [`docs/format.md`](docs/format.md) — On-disk directory layout, column family options, RocksDB version compatibility, and key/value encodings.

## License

Dual-licensed under MIT OR Apache-2.0.
