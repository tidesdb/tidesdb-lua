---
title: TidesDB Lua API Reference
description: Lua API reference for TidesDB
---

<div class="no-print">

If you want to download the source of this document, you can find it [here](https://github.com/tidesdb/tidesdb-lua/blob/master/doc/lua.md).

<hr/>

</div>

## Getting Started

`tidesdb-lua` is the Lua binding for TidesDB, an embeddable key-value storage engine based on a log-structured merge-tree. It is a single module, `src/tidesdb.lua`, that talks to the TidesDB shared library through the LuaJIT FFI. This release (0.8.0) binds **TidesDB 10.3.0**.

### Versioning

| tidesdb-lua | TidesDB |
|-------------|---------|
| 0.7.x | 9.x |
| 0.8.x | 10.x, at least 10.3.0 |

Two fields report what you have:

```lua
local tidesdb = require("tidesdb")
print(tidesdb._VERSION)         -- "0.8.0", the binding
print(tidesdb.TIDESDB_VERSION)  -- "10.3.0", the TidesDB release it is written against
```

TidesDB 10 cannot open a database written by TidesDB 9; see [Migrating from 0.7.x](#migrating-from-07x).

### Prerequisites

- **LuaJIT** 2.0 or newer. The binding uses the LuaJIT FFI, so PUC Lua is not supported.
- **The TidesDB 10.3.0 shared library** (`libtidesdb.so`, `libtidesdb.dylib` or `libtidesdb.dll`). No Lua C module is compiled; the FFI loads the library at `require` time.
- **A non-root user** on Linux, macOS and the BSDs (see [Running as root](#running-as-root)).

Build TidesDB from the tag the binding targets:

```bash
git clone --depth 1 --branch v10.3.0 https://github.com/tidesdb/tidesdb.git
cd tidesdb
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DTIDESDB_BUILD_TESTS=OFF
cmake --build build
sudo cmake --install build
```

LZ4, Zstandard and Snappy are on by default and need their development packages:

- Debian/Ubuntu · `sudo apt install libzstd-dev liblz4-dev libsnappy-dev luajit`
- macOS · `brew install zstd lz4 snappy luajit`
- Windows (MSYS2 MINGW64) · `pacman -S mingw-w64-x86_64-{gcc,cmake,make,pkgconf,zstd,lz4,snappy,luajit}`

Turn any of them off with `-DTIDESDB_WITH_LZ4=OFF`, `-DTIDESDB_WITH_ZSTD=OFF` or `-DTIDESDB_WITH_SNAPPY=OFF`; `tidesdb.compression_available` tells you at runtime what the loaded library has. On Windows TidesDB builds a static library by default, and the FFI needs the DLL, so add `-DBUILD_SHARED_LIBS=ON`.

### Installing

With LuaRocks:

```bash
luarocks install tidesdb
```

Or copy `src/tidesdb.lua` anywhere on your `LUA_PATH`:

```bash
export LUA_PATH="/path/to/tidesdb-lua/src/?.lua;;"
```

### Loading the Library

`require("tidesdb")` loads the shared library in this order:

1. `TIDESDB_LIB`, when set, names the exact file to load, and nothing else is tried.
2. Otherwise the platform loader's own search (`LD_LIBRARY_PATH`, `DYLD_LIBRARY_PATH`, `PATH` or the current directory on Windows), then `/usr/local/lib`, `/usr/lib`, `/opt/homebrew/lib`, `/mingw64/lib` and `/mingw64/bin`.

A library that loads but lacks `tidesdb_txn_set_write_base` is an older TidesDB, whose structs and calls do not match the binding's declarations. It is skipped rather than bound, and if nothing suitable is found `require` fails with an error that names every library it skipped. Point `TIDESDB_LIB` at the right file when several TidesDB versions are installed side by side:

```bash
TIDESDB_LIB=/opt/tidesdb-10.3.0/lib/libtidesdb.so luajit app.lua
```

### Running as root

TidesDB refuses to open a database from a process whose effective uid is 0, and `TidesDB.open` raises `TDB_ERR_ROOT_EXECUTION` (-18). Files root creates would be owned by root, and a later open as the intended user would fail on them. This is common in containers, whose default user is root: add a `USER` to the image or run with `--user`. If root already created the directory, `chown -R` it to the intended user first. The check is POSIX only.

## Migrating from 0.7.x

Version 0.8.0 targets TidesDB 10, and the change runs through the whole API. The on-disk format is new as well: **a 9.x database is not readable by 10.x**, and there is no migration tool. To keep your data, read it out with a program on tidesdb-lua 0.7.x and TidesDB 9, and write it into a new database with one on 0.8.x and TidesDB 10. The two libraries export the same symbol names, so they cannot be loaded into one process. For a large data set, commit the import in batches.

### Removed

| Removed | Why, and what to use instead |
|---------|-------------------------------|
| `tidesdb.Comparator`, `tidesdb.builtin_comparators`, `db:register_comparator`, `db:get_comparator`, the `comparator_name` config field | Keys are always ordered byte-wise (memcmp). Encode keys to be memcomparable instead: big-endian integers, sign-flipped signed integers, inverted bytes for a descending order. |
| `tidesdb.default_objstore_config`, `tidesdb.objstore_fs_create`, `tidesdb.objstore_s3_create`, `tidesdb.objstore_s3_create_config`, the `object_store` and `object_store_config` options | TidesDB 10 has no object store or S3 mode. |
| `db:promote_to_primary`, replica mode | Removed with the object store. |
| `tidesdb.load_config_from_ini`, `tidesdb.save_config_to_ini` | TidesDB 10 has no INI configuration files; configure in code. |
| `tidesdb.init`, `tidesdb.finalize` | TidesDB 10 has no custom allocator hooks and needs no initialization. |
| `cf:purge`, `db:purge` | Use `db:flush_memtable()` and `cf:compact()`. |
| `cf:range_cost` | Replaced by `cf:range_stats`, which reports real figures instead of an opaque score. |
| `db:cancel_background_work` | Removed; `db:close()` handles shutdown. |
| `db:delete_column_family(cf)` | Use `db:drop_column_family(name)`. |
| `TDB_ERR_BUSY` (-14), `TDB_ERR_PRECONDITION` (-15) | Gone; -14 and -15 now mean `TDB_ERR_TXN_EXPIRED` and `TDB_ERR_NO_SPACE`. |
| `max_memory_usage`, `unified_memtable` and every `unified_memtable_*` option, `max_concurrent_flushes`, `finish_compactions_on_close` | Not part of the TidesDB 10 configuration. The memtable is always shared now. |
| `write_buffer_size`, `klog_value_threshold`, `compression_algorithm` as a stored field, `enable_block_indexes`, `index_sample_ratio`, `block_index_prefix_len`, `sync_mode`, `sync_interval_us`, `skip_list_max_level`, `skip_list_probability`, `min_disk_space`, `l0_queue_stall_threshold`, `use_btree`, `object_lazy_compaction`, `object_prefetch_compaction` column family fields | Removed from the engine, or moved to the database configuration (see below). The btree key log is the only format, so `use_btree` has nothing left to choose. |
| `memtable_size`, `hit_rate` and `flush_count` in column family stats | Not reported per family by TidesDB 10. Memtable and flush figures are database-level and live in `db:get_db_stats()`. |
| `total_memory`, `available_memory`, `resolved_memory_limit`, `memory_pressure_level`, `flush_pending_count`, `flush_queue_size`, `uwal_bytes_written`, every `unified_*`, `object_store_*`, `local_cache_*` and upload field, `replica_mode`, `primary_epoch` and `seen_epoch` in database stats | Not reported by TidesDB 10, or renamed (see below). |

### Moved

The memtable and the write-ahead log are shared by every column family, so the operations on them moved from the column family to the database:

| 0.7.x | 0.8.0 |
|-------|-------|
| `cf:flush_memtable()` | `db:flush_memtable()` |
| `cf:is_flushing()` | `db:is_flushing()` |
| `cf:sync_wal()` | `db:sync_wal()` |
| `db:checkpoint(dir)` | `db:checkpoint()`, a durability barrier in the live database rather than a directory copy; `db:backup(dir)` writes a copy |
| `cf:range_cost(a, b)` | `cf:range_stats(a, b)` |
| column family `write_buffer_size` | database `memtable_write_buffer_size` |
| column family `sync_mode`, `sync_interval_us` | database `memtable_sync_mode`, `memtable_sync_interval_us` |
| column family `skip_list_max_level`, `skip_list_probability` | database `memtable_skip_list_max_level`, `memtable_skip_list_probability` |
| column family `l0_queue_stall_threshold` | database `memtable_l0_queue_stall_threshold` |
| column family `klog_value_threshold` | database `value_separation_threshold` |
| database stats `total_memtable_bytes` | `memtable_bytes` |
| database stats `total_immutable_count` | `immutable_memtable_count` |
| database stats `compaction_queue_size` | `compaction_pending_count` |

### Changed

- **TTL is a lifetime.** `txn:put(cf, key, value, ttl)` takes seconds from now; `nil`, zero or a negative value never expires. It used to be an absolute Unix timestamp with `-1` for no expiry. Reads of an expiry (`get_ttl`, `iter:ttl()`, the commit hook's `ttl`) report the absolute deadline the engine stored, `-1` for none.
- **Compression constants renamed** to match the C enum: `NO_COMPRESSION` is now `NONE`, `SNAPPY_COMPRESSION` is `SNAPPY`, `LZ4_COMPRESSION` is `LZ4`, `ZSTD_COMPRESSION` is `ZSTD` and `LZ4_FAST_COMPRESSION` is `LZ4_FAST`. Compression is an `encoding_pipeline` of up to eight stages; `compression_algorithm` remains as a shorthand for a one-stage pipeline when creating or updating a family. The default pipeline is empty, so data is stored verbatim unless you ask for a codec.
- **`LogLevel` values changed** to `LOG_NONE` (0), `LOG_TRACE` (1), `LOG_INFO` (2), `LOG_WARN` (3) and `LOG_ERROR` (4). `LOG_DEBUG` and `LOG_FATAL` are gone.
- **Configuration starts from the library defaults.** A config table only needs the fields you want to change; every other field takes TidesDB's own default, read at runtime. The binding no longer carries hard-coded defaults of its own.
- **`TidesDB.open` no longer creates parent directories.** The engine creates the database directory itself, but its parent must exist. The binding no longer shells out to `mkdir -p`.
- **Column family calls go through the database.** A `ColumnFamily` keeps a reference to the `TidesDB` it came from, so its methods need no extra argument, but the handle is only valid on that database and only until the family is dropped.
- **Iterator positioning reports instead of raising.** `seek_to_first`, `seek_to_last`, `seek`, `seek_for_prev`, `next` and `prev` return `true` when the iterator lands on an entry and `false` when it runs off either end. Other failures still raise; `next` and `prev` used to swallow them.
- **Error messages come from the library** through `tidesdb_strerror`, and errors gained `is_not_found()`, `is_conflict()` and `is_locked()`.
- **`db:close()` frees what is still open.** Iterators, transactions and snapshots left open on the database are freed first, in the order the library requires, instead of being left to crash the close.
- **Sequence numbers are `uint64_t` cdata.** Every sequence the binding returns (`read_snapshot`, `snapshot:seq()`, `oldest_readable_seq`, `get_latest`, the commit hook's `commit_seq`, and `global_seq` and `min_snapshot_seq` in database stats) is `uint64_t` cdata, since a Lua number cannot hold every 64-bit value exactly.
- **Commit hooks can be plain Lua functions.** An ffi callback is still accepted.
- **The transaction no longer tracks commit itself.** Calling a write after `commit` used to raise in Lua; the library now decides, and raises `TDB_ERR_INVALID_ARGS` for an operation on a finished transaction. `reset` begins a finished transaction again.

### Added

Snapshots and point-in-time reads (`db:snapshot`, `db:begin_txn_at_snapshot`, `db:begin_txn_at_seq`, `db:oldest_readable_seq`), `db:begin_txn_cf`, two-phase commit (`prepare`, `commit_prepared`, `rollback_prepared`, `db:recover_prepared`), `get_notrack`, `contains`, `get_ttl`, `get_latest` and `set_write_base`, range and prefix deletes, transaction timeouts, `request_abort`, `read_snapshot`, `state`, range iterators and `iter:ttl()`, Lua function commit hooks, `cf:estimate_cardinality`, `cf:range_stats`, `db:get_stall_stats`, `db:get_io_stats`, `db:get_klog_encoding_stats`, `db:get_vlog_encoding_stats`, `tidesdb.strerror`, `tidesdb.compression_available`, `tidesdb.stall_reason_name`, `tidesdb.io_class_name`, the `TxnState`, `StallReason` and `IoClass` tables, the error codes `TDB_ERR_TXN_EXPIRED`, `TDB_ERR_NO_SPACE`, `TDB_ERR_TXN_ABORTED`, `TDB_ERR_TOO_OLD` and `TDB_ERR_ROOT_EXECUTION`, and the `TIDESDB_LIB` override.

## Usage

### Opening and Closing a Database

```lua
local tidesdb = require("tidesdb")

local db = tidesdb.TidesDB.open("./mydb", {
    num_flush_threads = 2,
    num_compaction_threads = 2,
    log_level = tidesdb.LogLevel.LOG_WARN,
    block_cache_size = 64 * 1024 * 1024,
    memtable_write_buffer_size = 64 * 1024 * 1024,
    memtable_sync_mode = tidesdb.SyncMode.SYNC_INTERVAL,
    memtable_sync_interval_us = 100000,
})

-- ... use the database ...

db:close()
```

`TidesDB.open(path, options)` and `TidesDB.new(config)` (the same table with `db_path` in it) open or create the database. Every option you leave out takes the library's default, read from `tidesdb_default_config()`; see the [Database Configuration Reference](#database-configuration-reference). `tidesdb.default_config()` returns those defaults as a table.

A database directory can be open in only one handle at a time. Opening it again, from this process or another, raises `TDB_ERR_LOCKED`:

```lua
local db = tidesdb.TidesDB.open("./mydb")
local ok, err = pcall(tidesdb.TidesDB.open, "./mydb")
assert(not ok and err.code == tidesdb.TDB_ERR_LOCKED)
```

`db:close()` flushes and closes. Any iterator, transaction or snapshot still open on the database is freed first, and an uncommitted transaction is rolled back. Closing twice is harmless; every other call on a closed database raises. Close explicitly: the binding registers no finalizer, so a database that is only garbage collected is never closed.

### Column Families

Column families are isolated key spaces with their own configuration. They share the database's memtable, write-ahead log, value log and block cache.

#### Creating and Getting

```lua
db:create_column_family("users")

db:create_column_family("orders", {
    level_size_ratio = 10,
    enable_bloom_filter = true,
    bloom_fpr = 0.01,
    default_isolation_level = tidesdb.IsolationLevel.SNAPSHOT,
})

local users = db:get_column_family("users")
print(users.name)
```

The config table is optional and may be partial; fields it leaves out take the library defaults (`tidesdb.default_column_family_config()` returns them). Creating an existing name raises `TDB_ERR_EXISTS`; getting a missing one raises `TDB_ERR_NOT_FOUND`.

#### Listing

```lua
for _, name in ipairs(db:list_column_families()) do
    print(name)
end
```

#### Renaming

```lua
db:rename_column_family("old_name", "new_name")
```

The family is renamed in place, so a handle you already hold keeps working and refers to it, but its `name` field keeps the name it was looked up by. `cf:get_stats().name` reports the current name. A rename flushes the shared memtable and raises `TDB_ERR_LOCKED` if the family stayed under compaction for the whole wait; retry it.

#### Cloning

```lua
db:clone_column_family("users", "users_copy")
local copy = db:get_column_family("users_copy")
```

The clone is a point-in-time copy: everything written to the source before the call is in it, and later writes to the source are not. Cloning a missing source raises `TDB_ERR_NOT_FOUND`, onto an existing name `TDB_ERR_EXISTS`. Like a rename, a clone flushes first and may raise `TDB_ERR_LOCKED`. A commit hook on the source is not copied.

#### Dropping

```lua
db:drop_column_family("scratch")
```

Dropping deletes the family's data and cannot be undone. Every handle for it is invalid afterwards; do not use one again.

### Reading and Writing

All reads and writes go through a transaction. Writes are buffered until `commit`; freeing an uncommitted transaction rolls it back.

#### Writing Data

```lua
local cf = db:get_column_family("users")

local txn = db:begin_txn()
txn:put(cf, "user:1", "Alice")
txn:put(cf, "empty", "")        -- empty values are allowed
txn:commit()
txn:free()
```

Keys and values are Lua strings and may hold any bytes, zero bytes included. Keys must be non-empty (`TDB_ERR_INVALID_ARGS`). An empty value is distinct from an absent key: a read returns it as `""`.

#### Writing with TTL

```lua
local txn = db:begin_txn()
txn:put(cf, "session:abc", "token", 60)   -- lives 60 seconds from now
txn:commit()
txn:free()
```

The fourth argument is a lifetime in seconds. The engine converts it once into an absolute deadline and stores that; `nil`, zero or a negative value never expires. Once the deadline passes the key reads as absent. Expiry is checked against the engine's one-second clock, so a key can outlive its deadline by up to about two seconds.

#### Reading Data

```lua
local txn = db:begin_txn()

print(txn:get(cf, "user:1"))

local ok, err = pcall(txn.get, txn, cf, "missing")
if not ok and err:is_not_found() then
    print("not found")
end

txn:free()
```

`get` raises `TDB_ERR_NOT_FOUND` when the key is absent, deleted or expired. A transaction reads its own uncommitted writes, its own deletes and range deletes included.

| Method | Returns | Conflict tracking |
|--------|---------|-------------------|
| `txn:get(cf, key)` | the value | Records the read for conflict detection |
| `txn:get_notrack(cf, key)` | the value | Does not record the read |
| `txn:contains(cf, key)` | `true` or `false` | Does not record the read |
| `txn:get_ttl(cf, key)` | absolute expiry in Unix seconds, `-1` if it never expires; raises `TDB_ERR_NOT_FOUND` for a missing key | Records the read for conflict detection |

Reads are only recorded at `REPEATABLE_READ` and `SERIALIZABLE`. `get_notrack` and `contains` are meant for existence probes, such as uniqueness checks, that should not add to the read set and so cannot cause a conflict.

```lua
local txn = db:begin_txn()
if not txn:contains(cf, "user:42") then
    print("free")
end
local expires_at = txn:get_ttl(cf, "session:abc")
if expires_at ~= -1 then
    print("expires at unix time " .. expires_at)
end
txn:free()
```

### Reading the Latest Version

At `SNAPSHOT` isolation a transaction reads from its snapshot, and a write it commits is checked against every version committed after that snapshot. A caller that holds its own lock on a key, such as a SQL layer doing a locking read, can instead read the newest committed version and have the write checked from there.

| Method | Returns | Notes |
|--------|---------|-------|
| `txn:get_latest(cf, key)` | the newest committed value (`nil` when absent), and the sequence to pass to `set_write_base` as `uint64_t` cdata | The sequence is returned for an absent key too. The transaction's own write is returned as in `get`. Below `SNAPSHOT` this is `get` with a sequence of `0ULL` |
| `txn:set_write_base(cf, key, base)` | nothing | Checks the write of `key` at commit against versions committed after `base` instead of after the snapshot. Below `SNAPSHOT` it does nothing |

The lowest base noted for a key is kept, it is capped at the first `get_latest` of the key, and a rollback to a savepoint drops the bases noted after it. A base is also valid for a key every writer commits together with such a key, such as a row's index entries. A base above what has committed raises `TDB_ERR_INVALID_ARGS`, and so does a negative number. `base` may be the cdata `get_latest` returned or a plain non-negative integer.

```lua
local txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
-- the caller already holds its own lock on "row:7"
local current, seq = txn:get_latest(cf, "row:7")
local next_value = tostring((tonumber(current) or 0) + 1)
txn:put(cf, "row:7", next_value)
txn:set_write_base(cf, "row:7", seq)
txn:commit()   -- succeeds even if "row:7" was committed after this transaction began
txn:free()
```

The base excuses only what the `get_latest` read saw: a commit to the key after that read still makes this commit fail with `TDB_ERR_CONFLICT`.

#### Deleting Data

```lua
local txn = db:begin_txn()
txn:delete(cf, "user:1")
txn:commit()
txn:free()
```

#### Single-Delete

`single_delete` writes a tombstone that reads the same as `delete`, but lets compaction drop the put and the tombstone together:

```lua
local txn = db:begin_txn()
txn:single_delete(cf, "once")
txn:commit()
txn:free()
```

:::caution[Contract]
You promise the key was put **at most once** since its previous single-delete (or since it was created). The engine does not verify this; breaking the contract can leave older puts visible. When in doubt, use `delete`.
:::

#### Range and Prefix Deletes

```lua
local txn = db:begin_txn()
txn:delete_range(cf, "b", "d")     -- every key in ["b", "d")
txn:delete_range(cf, "x")          -- every key from "x" to the end of the family
txn:delete_prefix(cf, "user:")     -- every key beginning with "user:"
txn:commit()
txn:free()
```

A range or prefix delete costs one entry however many keys it covers. It covers keys written before it, not merely the keys present when it is called, and a newer write inside the range survives it, whether buffered later in the same transaction or committed later. The lower bound (or prefix) must be non-empty and each bound is at most `tidesdb.MAX_RANGE_BOUND_SIZE` (256) bytes; otherwise the call raises `TDB_ERR_INVALID_ARGS`. A `nil` or empty upper bound runs to the end of the family. The covered keys stay on disk until compaction rewrites the range. At `SNAPSHOT` and above, the commit is refused with `TDB_ERR_CONFLICT` when a key in the range was written after the transaction's snapshot.

#### Multi-Column-Family Transactions

A transaction can write to several column families and commits them atomically:

```lua
local users = db:get_column_family("users")
local orders = db:get_column_family("orders")

local txn = db:begin_txn()
txn:put(users, "u1", "alice")
txn:put(orders, "o1", "u1")
txn:commit()
txn:free()
```

#### Rollback

```lua
local txn = db:begin_txn()
txn:put(cf, "k", "v")
txn:rollback()   -- nothing is written
txn:free()
```

Freeing a transaction without committing also rolls it back.

### Transactions

#### Isolation Levels

```lua
local txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SERIALIZABLE)
```

| Level | Behavior |
|-------|----------|
| `IsolationLevel.READ_UNCOMMITTED` | Every version is visible, including sequences still in progress |
| `IsolationLevel.READ_COMMITTED` | The newest committed version, re-read on every operation (default) |
| `IsolationLevel.REPEATABLE_READ` | Frozen snapshot; commit validates that every key read is unchanged and that no key appeared inside a scanned range |
| `IsolationLevel.SNAPSHOT` | Frozen snapshot; commit claims each written key first-committer-wins |
| `IsolationLevel.SERIALIZABLE` | Both of the checks above |

`db:begin_txn()` uses `READ_COMMITTED`. `db:begin_txn_cf(cf)` uses the column family's `default_isolation_level`:

```lua
db:create_column_family("rr", { default_isolation_level = tidesdb.IsolationLevel.REPEATABLE_READ })
local rr = db:get_column_family("rr")
local txn = db:begin_txn_cf(rr)   -- REPEATABLE_READ
```

#### Handling Conflicts

`commit` raises `TDB_ERR_CONFLICT` when another transaction committed a conflicting write first. Even at `READ_COMMITTED`, a commit is refused with a conflict if it writes a key that a prepared but not yet resolved two-phase transaction read. A conflict has aborted the transaction, so retry the whole transaction:

```lua
while true do
    local txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    local ok, n = pcall(txn.get, txn, cf, "counter")
    n = ok and tonumber(n) or 0
    txn:put(cf, "counter", tostring(n + 1))
    local committed, err = pcall(txn.commit, txn)
    txn:free()
    if committed then
        break
    end
    if not (err:is_conflict() or err:is_locked()) then
        error(err)
    end
end
```

`TDB_ERR_LOCKED` from `commit` or `prepare` means a [backup](#backup) held commits past its wait bound; that too has aborted the transaction, and it is retried the same way. `db:get_db_stats().txn_conflicts` counts commits and prepares refused with a conflict.

#### Savepoints

```lua
local txn = db:begin_txn()
txn:put(cf, "key1", "value1")

txn:savepoint("sp1")
txn:put(cf, "key2", "value2")
txn:rollback_to_savepoint("sp1")   -- key2 is discarded, key1 remains

txn:savepoint("sp2")
txn:release_savepoint("sp2")       -- forget it without rolling back

txn:put(cf, "key3", "value3")
txn:commit()                       -- writes key1 and key3
txn:free()
```

Rolling back to or releasing a savepoint that does not exist raises `TDB_ERR_NOT_FOUND`. Rolling back to a savepoint keeps that savepoint and discards any created after it.

#### Transaction Reset

`reset` discards a transaction's state, committed or not, and begins it again at a new isolation level with a fresh snapshot. It also restores the database's default timeout, clears any pending abort request, and detaches the iterators still open under it. A level outside `tidesdb.IsolationLevel` raises `TDB_ERR_INVALID_ARGS` and leaves the transaction as it was, and `begin_txn_with_isolation` refuses one the same way:

```lua
local txn = db:begin_txn()
txn:put(cf, "a", "1")
txn:commit()

txn:reset(tidesdb.IsolationLevel.SERIALIZABLE)
txn:put(cf, "b", "2")
txn:commit()
txn:free()
```

#### Transaction State

```lua
local txn = db:begin_txn()
assert(txn:state() == tidesdb.TxnState.ACTIVE)
txn:put(cf, "k", "v")
txn:commit()
assert(txn:state() == tidesdb.TxnState.COMMITTED)
txn:free()
```

| `TxnState` | Meaning |
|------------|---------|
| `ACTIVE` (0) | Buffering writes, not yet resolved |
| `PREPARED` (1) | Durably prepared under an xid, awaiting commit or rollback |
| `COMMITTED` (2) | Committed and applied |
| `ABORTED` (3) | Rolled back, aborted or expired |

An operation on a finished transaction raises `TDB_ERR_INVALID_ARGS`. An operation on a freed one raises a `TidesDBError` saying it is closed, without calling into the library.

#### Timeouts

A transaction can be bounded in time, every transaction through the `txn_timeout_seconds` database option, or one transaction with `set_timeout`, which overrides the database default:

```lua
local txn = db:begin_txn()
txn:set_timeout(5)      -- seconds, measured from this call
txn:put(cf, "k", "v")
-- ... later ...
local ok, err = pcall(txn.commit, txn)
if not ok and err.code == tidesdb.TDB_ERR_TXN_EXPIRED then
    print("took too long")
end
txn:free()
```

The transaction is not aborted in the background: its next operation notices the deadline, aborts it and raises `TDB_ERR_TXN_EXPIRED`. Calling `set_timeout` again on a live transaction moves the deadline. `set_timeout(nil)` or `set_timeout(0)` removes the timeout altogether; it does not fall back to `txn_timeout_seconds`. Deadlines are checked against the engine's one-second clock, so expiry can land up to about two seconds after the nominal deadline.

#### Aborting a Transaction

`request_abort` stores a flag; the transaction's next operation, its commit included, aborts it and raises `TDB_ERR_TXN_ABORTED`, which is distinct from the engine's own `TDB_ERR_CONFLICT`:

```lua
local txn = db:begin_txn()
txn:put(cf, "k", "v")
txn:request_abort()
local ok, err = pcall(txn.commit, txn)
assert(not ok and err.code == tidesdb.TDB_ERR_TXN_ABORTED)
txn:free()
```

In the C API this is the one call that may be made from another thread. A Lua state is single-threaded, so in Lua it is for code that rules on a transaction it does not run, such as a commit hook or another coroutine. A transaction that has already prepared is not affected, and aborting a resolved transaction does nothing.

### Snapshots and Point-in-Time Reads

#### Snapshots

A `Snapshot` names a point in time that transactions can read at:

```lua
local snapshot = db:snapshot()
print("snapshot at sequence " .. tostring(snapshot:seq()))

-- ... more writes happen ...

local old = db:begin_txn_at_snapshot(snapshot)
print(old:get(cf, "k"))    -- the value as of the snapshot
old:free()

snapshot:release()
```

The transaction runs at `REPEATABLE_READ` with its reads pinned to the snapshot's sequence. It is not read-only: writes are accepted, and its commit validates its reads against that older point in time, so it is likely to conflict if anything it read has changed since. Free every transaction begun at a snapshot before releasing the snapshot.

:::caution[Cost]
While a snapshot lives, the versions it can see are protected from compaction, which costs the same as a long-running transaction. Release it as soon as the point in time is no longer needed.
:::

#### Reading at a Sequence Number

Every transaction reads below a sequence ceiling, returned as `uint64_t` cdata by `read_snapshot`:

- `0xffffffffffffffffULL` for `READ_UNCOMMITTED`
- the current sequence for `READ_COMMITTED`
- the sequence frozen at begin for `REPEATABLE_READ` and stronger

That sequence can be used later to begin a transaction that reads at the same point:

```lua
-- hold the point in time open with a repeatable read transaction
local holder = db:begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
local seq = holder:read_snapshot()

-- ... more writes happen ...

assert(db:oldest_readable_seq() <= seq)
local at = db:begin_txn_at_seq(seq)
print(at:get(cf, "k"))
at:free()
holder:free()
```

`begin_txn_at_seq` raises `TDB_ERR_TOO_OLD` once a collection (a flush or a compaction) has run below that sequence and discarded the versions it resolves to. A sequence stays readable only while an open transaction or a snapshot holds it. `oldest_readable_seq()` is the oldest sequence it still accepts; it only rises while the database is open. It is not persisted, so do not keep sequence numbers across a restart and expect `TDB_ERR_TOO_OLD` to protect you. `seq` may be `uint64_t` cdata or a non-negative Lua integer.

### Two-Phase Commit

`prepare` runs the commit's conflict checks and durably logs the write batch under a transaction id (`xid`), leaving the writes invisible until `commit_prepared` or `rollback_prepared`:

```lua
local txn = db:begin_txn()
txn:put(cf, "k", "v")

txn:prepare("xid-1")
assert(txn:state() == tidesdb.TxnState.PREPARED)

-- ... the coordinator decides ...
txn:commit_prepared()    -- or txn:rollback_prepared()
txn:free()
```

The xid must be non-empty. `commit_prepared` on a transaction that was not prepared raises `TDB_ERR_INVALID_ARGS`. A `TDB_ERR_LOCKED` behind a backup or a transient I/O failure in `commit_prepared` leaves the transaction prepared, so the call can be made again. Like `commit`, a `prepare` that raises `TDB_ERR_CONFLICT` or `TDB_ERR_LOCKED` has aborted the transaction.

#### Recovering Prepared Transactions

Freeing a prepared transaction without resolving it leaves it in doubt on disk. After the next open, `recover_prepared` lists every such transaction as `{ xid = ..., txn = ... }`, with `txn` in the `PREPARED` state:

```lua
local db = tidesdb.TidesDB.open("./mydb")

-- should_commit stands for your coordinator's decision for this xid
for _, p in ipairs(db:recover_prepared()) do
    if should_commit(p.xid) then
        p.txn:commit_prepared()
    else
        p.txn:rollback_prepared()
    end
    p.txn:free()
end
```

:::caution[Resolve each entry once]
The set is fixed when the database opens: calling `recover_prepared` again before reopening lists the same transactions, including ones already resolved. Resolve each entry once; committing a stale entry applies its batch again, over any newer writes.
:::

### Iterating Over Data

Iterators are bidirectional cursors over a column family at the transaction's snapshot. The positioning calls (`seek_to_first`, `seek_to_last`, `seek`, `seek_for_prev`, `next`, `prev`) return `true` when the iterator lands on an entry and `false` when it runs off either end; `valid()` reports the same at any time. Any other failure raises.

#### Forward Iteration

```lua
local txn = db:begin_txn()
local iter = txn:new_iterator(cf)

iter:seek_to_first()
while iter:valid() do
    local key, value = iter:key_value()
    print(key, value)
    iter:next()
end

iter:free()
txn:free()
```

#### Backward Iteration

```lua
iter:seek_to_last()
while iter:valid() do
    print(iter:key())
    iter:prev()
end
```

#### Seek Operations

```lua
-- first key >= "user:"
iter:seek("user:")
while iter:valid() do
    local key = iter:key()
    if key:sub(1, 5) ~= "user:" then
        break
    end
    print(key)
    iter:next()
end

-- last key <= "m"
if iter:seek_for_prev("m") then
    print(iter:key())
end
```

#### Iterator Methods

| Method | Description |
|--------|-------------|
| `seek_to_first()` | Position at the first key |
| `seek_to_last()` | Position at the last key |
| `seek(key)` | Position at the first key >= `key` |
| `seek_for_prev(key)` | Position at the last key <= `key` |
| `next()` / `prev()` | Move to the next / previous entry |
| `valid()` | Whether the iterator is on an entry |
| `key()` | The current key |
| `value()` | The current value |
| `key_value()` | Both, in one call |
| `ttl()` | The current entry's absolute expiry in Unix seconds, `-1` if it never expires |
| `free()` / `close()` | Free the iterator |

Calling `key`, `value`, `key_value` or `ttl` when the iterator is not on an entry raises `TDB_ERR_NOT_FOUND`.

#### Range Iterators

`txn:new_range_iterator(cf, lower, upper)` opens only the sstables whose key range meets `[lower, upper]` (both bounds inclusive for choosing sstables; the memtables are always included), which makes a narrow scan of a large family far cheaper than `new_iterator`:

```lua
local txn = db:begin_txn()
local iter = txn:new_range_iterator(cf, "k010", "k019")

iter:seek("k010")
while iter:valid() do
    local key = iter:key()
    if key > "k019" then
        break   -- stop at the upper bound yourself
    end
    print(key)
    iter:next()
end
iter:free()
txn:free()
```

:::caution[A promise, not a fence]
The range is a promise, not a fence: results are only defined inside it, and seeking or stepping outside it may report a key that exists as absent. Seek inside the range and stop at the bound yourself.
:::

#### Iterators and Their Transaction

At `REPEATABLE_READ` and `SERIALIZABLE` an iterator records the interval it covered into its transaction's read set when it is freed, so the commit is refused if another transaction put a key inside it meanwhile. Free the iterator before committing; the other levels record nothing.

An iterator may outlive its transaction. Freeing or resetting the transaction detaches every iterator still open under it, after which `valid()` is `false`, every other call raises `TDB_ERR_INVALID_ARGS`, and `free()` is all that is left to do with it.

Every iterator call can also raise `TDB_ERR_LOCKED` when a source was briefly unreadable; the position did not move and the call should be retried. It is not the end of the range, which is what `valid()` reports.

### Commit Hooks (Change Data Capture)

A commit hook receives every committed batch for a column family. Pass a Lua function:

```lua
cf:set_commit_hook(function(ops, commit_seq)
    for _, op in ipairs(ops) do
        if not op.is_delete then
            print(tostring(commit_seq), "put", op.key, op.value, op.ttl)
        elseif op.range_end then
            print(tostring(commit_seq), "delete range", op.key, op.range_end)
        else
            print(tostring(commit_seq), "delete", op.key)
        end
    end
    return 0   -- a non-zero return reports a failure
end)

-- ... commits ...

cf:clear_commit_hook()
```

Each op is a table:

| Field | Description |
|-------|-------------|
| `key` | The key, or the inclusive lower bound of a range or prefix delete |
| `value` | The value of a put; `nil` for every kind of delete |
| `range_end` | The exclusive upper bound of a range or prefix delete (every key in `[key, range_end)` was deleted); `nil` otherwise |
| `ttl` | The absolute expiry in Unix seconds as the engine stored it (not the lifetime passed to `put`); `-1` if it never expires |
| `is_delete` | Whether this is a delete (point, range or prefix) |

How each write arrives:

| Write | `key` | `value` | `range_end` | `is_delete` |
|-------|-------|---------|-------------|-------------|
| `put` | the key | the value | `nil` | `false` |
| `delete`, `single_delete` | the key | `nil` | `nil` | `true` |
| `delete_range(lo, hi)` | `lo` | `nil` | `hi` | `true` |
| `delete_prefix(p)` | `p` | `nil` | the first key past `p`, `"user;"` for `"user:"` | `true` |
| `delete_range(lo)` | `lo` | `nil` | `nil` | `true` |

`commit_seq` is `uint64_t` cdata.

Behavior:

- The hook runs synchronously inside `commit` (and `commit_prepared`) once the batch is logged, applied and visible, with every op the commit wrote to this family. It is not a durability signal: under `SYNC_NONE` or `SYNC_INTERVAL` the write-ahead log may not be on disk yet.
- Each commit gets a larger `commit_seq` than the one before it.
- A range delete with no upper bound (and a prefix delete of a prefix made only of `0xFF` bytes, which has no key past it) arrives exactly like a point delete of its lower bound; the library passes nothing that tells them apart. A `single_delete` arrives like a `delete`.
- A non-zero return, or an error raised inside the function, is logged by the engine as a failed hook but does not undo the commit.
- The hook belongs to the column family, not the handle. `set_commit_hook` replaces any hook already installed. The binding keeps every function it wrapped alive until `db:close()`, replaced or not, because the library may still hold it.
- LuaJIT cannot run an FFI callback reached from JIT-compiled code, so the binding keeps `commit` and `commit_prepared` interpreted. Calls into the library that do not fire hooks are unaffected.

`set_commit_hook` also accepts an ffi callback of type `tidesdb_commit_hook_fn` with a context pointer, for callers that want the raw `tidesdb_commit_op_t` array. You own such a callback and must keep it alive, and must not free it, while it is installed:

```lua
local ffi = require("ffi")
local hook = ffi.cast("tidesdb_commit_hook_fn", function(ops, num_ops, commit_seq, ctx)
    for i = 0, num_ops - 1 do
        print(ffi.string(ops[i].key, ops[i].key_size))
    end
    return 0
end)
cf:set_commit_hook(hook, nil)
-- ...
db:close()
hook:free()
```

## Maintenance

Every call in this section can raise `TDB_ERR_LOCKED`. It always means the work was not done because something else held what it needed, and asking again later is the remedy; it never means data loss.

### Memtable Flush

The memtable is shared by every column family, so flushing is a database operation:

```lua
db:flush_memtable()   -- rotate and flush, waiting a bounded time for the queue to drain
if db:is_flushing() then
    print("a flush is in progress")
end
```

`flush_memtable` raises `TDB_ERR_LOCKED` if the flush queue has not drained when its wait expires; the flush itself carries on. `is_flushing` is true while an immutable memtable is queued or being flushed.

### Compaction

```lua
-- one forced compaction pass, merging even when no trigger is due
local ok, err = pcall(cf.compact, cf)
if not ok and err:is_locked() then
    print("a compaction is already running")
end

cf:compact_range("a", "n")   -- every sstable overlapping ["a", "n")
cf:compact_range("m", nil)   -- from "m" to the end
cf:compact_range(nil, "c")   -- from the start to "c"

if cf:is_compacting() then
    print("compaction in progress")
end
```

Both calls run synchronously and raise `TDB_ERR_LOCKED` at once if the family is already compacting, rather than waiting behind a merge. `compact_range(nil, nil)` (or two empty strings) raises `TDB_ERR_INVALID_ARGS`; use `compact()` instead.

### WAL Sync

```lua
db:sync_wal()
```

Forces an fsync of the write-ahead log, for explicit durability under `SYNC_NONE` or `SYNC_INTERVAL`.

### Checkpoint

```lua
db:checkpoint()
```

`checkpoint` is a durability barrier in the live database: it flushes the memtable to L1, then forces the value log, the write-ahead log and the manifest to disk regardless of the sync mode. It does not write a copy anywhere; use `backup` for that.

### Backup

```lua
db:backup("./mydb-backup")

-- the backup is a regular database directory
local restored = tidesdb.TidesDB.open("./mydb-backup")
```

Writes a consistent, directly openable copy of the database into the directory, which must be absent or empty; a non-empty one is refused. The backup cuts between complete transactions, so it briefly holds commits. A `commit` or `prepare` held past the wait bound raises `TDB_ERR_LOCKED` and has aborted its transaction, as a conflict does, so the whole transaction is what is retried. A `commit_prepared` held the same way leaves the transaction prepared and can be called again.

### Runtime Configuration Updates

```lua
local config = cf:get_stats().config
config.l1_file_count_trigger = 8
config.bloom_fpr = 0.005
cf:update_runtime_config(config, true)   -- true persists to the manifest
```

Every column family field can be changed at runtime, since keys are always ordered byte-wise and sstables stay mergeable. Fields the table leaves out take the **library defaults**, not the family's current values, so start from `cf:get_stats().config` to change one field and keep the rest. With `persist_to_disk` true (the default) the configuration is written to the manifest; with `false` it lasts until the database is reopened. The update raises `TDB_ERR_LOCKED` if the family is compacting, and `TDB_ERR_INVALID_ARGS` for a configuration that fails validation, such as a `level_size_ratio` below 2 or a `bloom_fpr` outside (0, 1) with bloom filters on.

### Open File Limit

```lua
local ceiling = tidesdb.raise_open_file_limit(8192)
print("open-file ceiling is now " .. ceiling)
local db = tidesdb.TidesDB.open("./mydb", { max_open_sstables = 4096 })
```

TidesDB reads the process's open-file ceiling at open and lowers `max_open_sstables` to fit it. `raise_open_file_limit(desired)` raises the ceiling toward `desired` and returns the ceiling in effect afterwards; call it before opening. Zero or a negative value only reports the current ceiling. A failed or partial raise is not an error. TidesDB never raises the limit by itself.

## Statistics

Counters come back as Lua numbers, which hold every integer up to 2^53 exactly. The two sequence fields of database stats are `uint64_t` cdata.

### Column Family Statistics

```lua
local stats = cf:get_stats()
print("levels", stats.num_levels)
print("keys", stats.total_keys, "unflushed", stats.unflushed_key_count)
print("read amp", stats.read_amp)
for i = 1, stats.num_levels do
    print(string.format("L%d: %d bytes, %d sstables, %d keys", i,
        stats.level_sizes[i], stats.level_num_sstables[i], stats.level_key_counts[i]))
end
```

| Field | Description |
|-------|-------------|
| `name` | The family's current name (reflects renames, unlike the handle's `name`) |
| `num_levels` | Number of levels (0 for a family with nothing flushed) |
| `config` | A copy of the column family configuration, as a config table |
| `level_sizes` | On-disk size of each level; index 1 is L1 |
| `level_num_sstables` | Sstable count of each level |
| `level_key_counts` | Key count of each level |
| `level_tombstone_counts` | Tombstone count of each level |
| `total_keys` | Distinct keys across every sstable |
| `total_data_size` | The family's own on-disk size, the sum of its key logs; separated values are counted in the database's `vlog_file_size` |
| `avg_key_size` | Average key length in bytes |
| `avg_value_size` | Average value length in bytes |
| `read_amp` | Point-lookup read amplification, the sstables a worst-case get may probe |
| `btree_total_nodes` | Total btree nodes |
| `btree_max_height` | Maximum btree height |
| `btree_avg_height` | Average btree height |
| `total_tombstones` | Tombstones across every sstable |
| `tombstone_ratio` | `total_tombstones / total_keys` |
| `max_sst_density` | Worst per-sstable tombstone density observed |
| `max_sst_density_level` | 1-based level of `max_sst_density`, 0 if none |
| `wal_bytes_written` | This family's attributed share of write-ahead log bytes |
| `flush_bytes_written` | On-disk bytes this family's flushes wrote |
| `compaction_bytes_written` | On-disk bytes this family's compactions wrote |
| `compaction_bytes_read` | On-disk bytes this family's compactions read |
| `user_bytes_written` | Logical key and value bytes committed to this family |
| `compaction_count` | Compactions this family has run |
| `unflushed_key_count` | Distinct keys still only in the shared memtables |
| `filter_resident_bytes` | Memory held by this family's bloom filter directories outside the block cache |

The `level_*` lists all have `num_levels` entries. Memtable figures are database-level and live in `get_db_stats`.

### Cardinality and Range Statistics

```lua
print("about " .. cf:estimate_cardinality() .. " distinct keys")

local rs = cf:range_stats("k000", "k100")   -- ["k000", "k100")
print(rs.sstables_overlapping, rs.estimated_keys, rs.keys_exact and "exact" or "estimated")
```

`range_stats` describes the key range `[key_a, key_b)` for a query planner, both figures taken from one layout snapshot. The count is memtable aware, so a range that has not been flushed reports a real figure, and a range small enough to walk is counted exactly.

| Field | Description |
|-------|-------------|
| `sstables_overlapping` | Sorted runs a scan of the range would merge |
| `estimated_keys` | Live keys the range holds, tombstoned and superseded versions excluded |
| `keys_exact` | Whether `estimated_keys` was counted rather than estimated |

### Database Statistics

```lua
local s = db:get_db_stats()
print("column families", s.num_column_families)
print("sequence", tostring(s.global_seq))
print("commits", s.txn_commits, "conflicts", s.txn_conflicts)
print("memtable bytes", s.memtable_bytes, "flushing", s.is_flushing)
print("vlog bytes", s.vlog_file_size, "segments", s.vlog_segment_count)
```

| Field | Description |
|-------|-------------|
| `num_column_families` | Number of column families |
| `immutable_memtable_count` | Immutable memtables awaiting flush (the L0 queue depth) |
| `compaction_pending_count` | Compaction jobs queued |
| `total_sstable_count` | Sstables across every column family and level |
| `total_data_size_bytes` | On-disk key-log bytes across every column family |
| `num_open_sstables` | Currently open sstable file handles |
| `global_seq` | Current global sequence number, the MVCC clock (`uint64_t` cdata) |
| `min_snapshot_seq` | Oldest frozen snapshot any live transaction holds (`uint64_t` cdata) |
| `active_txn_count` | Live registered transactions, read committed and stronger |
| `txn_memory_bytes` | Bytes held by in-flight transactions |
| `txn_commits` | Transactions committed since open, single-phase and phase two together |
| `txn_conflicts` | Commits and prepares refused with a conflict since open |
| `memtable_bytes` | Memory the active memtable occupies |
| `is_flushing` | Whether an immutable memtable is queued or flushing |
| `next_cf_index` | Next column family id to be assigned |
| `wal_generation` | Generation of the active write-ahead log |
| `flush_count` | Sstables flushed across every column family |
| `compaction_count` | Compactions run across every column family |
| `flush_bytes_written` | Flush output bytes |
| `compaction_bytes_written` | Compaction output bytes |
| `compaction_bytes_read` | Compaction input bytes |
| `wal_bytes_written` | Framed write-ahead log bytes, measured at the append |
| `user_bytes_written` | Logical committed bytes |
| `vlog_file_size` | Total value-log file size |
| `vlog_value_count` | Values currently indexed in the value log |
| `vlog_used_bytes` | Uncompressed length the indexed values represent |
| `vlog_stored_bytes` | On-disk length of the indexed values |
| `vlog_live_bytes` | Value-log bytes the live sstables still reference |
| `vlog_segment_count` | Open value-log segment files |
| `vlog_bytes_written` | Value-log bytes ever appended, reclamation rewrites included |
| `vlog_dead_bytes` | Value-log bytes beyond what live values account for |
| `vlog_reclaim_calls` | Value-log reclaims attempted |
| `vlog_reclaim_passes` | Value-log reclaim passes that drained a segment |
| `vlog_segments_retired` | Value-log segment files a reclaim has unlinked |
| `vlog_segments_drainable` | Sealed segments worth draining |
| `writes_throttled` | Commits the L0 admission policy made dwell |
| `writes_blocked` | Commits the L0 admission policy made wait for the flush queue |
| `write_stall_us` | Total microseconds commits were held in L0 admission |
| `write_stall_ceiling_hits` | Commits admitted only because the admission wait ceiling expired |

### Cache Statistics

```lua
local c = db:get_cache_stats()
if c.enabled then
    print(string.format("%d entries, %d bytes, hit rate %.1f%%, %d partitions",
        c.total_entries, c.total_bytes, c.hit_rate * 100, c.num_partitions))
end
```

| Field | Description |
|-------|-------------|
| `enabled` | Whether the block cache is enabled |
| `total_entries` | Number of cached entries |
| `total_bytes` | Bytes used by the cache |
| `hits` | Cache hits |
| `misses` | Cache misses |
| `hit_rate` | `hits / (hits + misses)` |
| `num_partitions` | Number of cache shards |

### Stall Statistics

`get_stall_stats` reports where writers have been made to wait since the database opened, keyed by the library's short name for each reason. Each entry holds `count` (waits), `total_us` (summed wait) and `max_us` (longest single wait):

```lua
for reason, stat in pairs(db:get_stall_stats()) do
    print(reason, stat.count, stat.total_us, stat.max_us)
end
```

| Key | `StallReason` | Description |
|-----|---------------|-------------|
| `wal_append` | `WAL_APPEND` | Waiting on the write-ahead log, for staging space or, under a syncing mode, the write |
| `rotate_lock` | `ROTATE_LOCK` | Waiting to take the rotation lock while another committer rotated |
| `rotate_work` | `ROTATE_WORK` | Performing a memtable rotation on everyone's behalf |
| `admission` | `ADMISSION` | Held by write admission because the unflushed backlog was too deep |
| `manifest_commit` | `MANIFEST_COMMIT` | Inside a manifest commit |

`tidesdb.stall_reason_name(reason)` returns the key for a `StallReason` value.

### I/O Statistics

`get_io_stats` reports what each class of file asked of the device since the database opened. Each entry holds `ops` (writes issued), `bytes` (bytes written), `total_us` (time inside those writes) and `max_us` (slowest single write):

```lua
for class, stat in pairs(db:get_io_stats()) do
    print(class, stat.ops, stat.bytes, stat.max_us)
end
```

| Key | `IoClass` | Description |
|-----|-----------|-------------|
| `sstable` | `SSTABLE` | Key logs, written by flush and compaction |
| `wal` | `WAL` | The write-ahead log |
| `vlog` | `VLOG` | Value log segments |

`tidesdb.io_class_name(class)` returns the key for an `IoClass` value.

### Encoding Statistics

`get_klog_encoding_stats` reports what each encoding chain achieved on the key logs, one entry per chain the live sstables were written with. `get_vlog_encoding_stats` does the same for the values separated into the value log.

```lua
for _, e in ipairs(db:get_klog_encoding_stats()) do
    print(table.concat(e.ids, ">"), e.logical_bytes, e.stored_bytes, e.item_count, e.ratio)
end
```

| Field | Description |
|-------|-------------|
| `ids` | `CompressionAlgorithm` ids in the order applied; empty when stored verbatim |
| `logical_bytes` | Size of the data before encoding |
| `stored_bytes` | Size of the data on disk |
| `item_count` | Values for the value log, sstables for the key logs |
| `ratio` | `logical_bytes / stored_bytes`, 0 when nothing is stored |

## Configuration

### Sync Modes

The write-ahead log is shared, so durability is set once per database:

```lua
local db = tidesdb.TidesDB.open("./mydb", {
    memtable_sync_mode = tidesdb.SyncMode.SYNC_INTERVAL,
    memtable_sync_interval_us = 100000,   -- 100 ms
})
```

| `SyncMode` | Behavior |
|------------|----------|
| `SYNC_NONE` | Nothing at commit; fastest, a crash of the process or the machine may lose commits (default) |
| `SYNC_FULL` | fsync every commit; slowest, no commit loss on crash |
| `SYNC_INTERVAL` | fsync on a background interval; only a machine crash can lose the last interval |

Under `SYNC_NONE` or `SYNC_INTERVAL`, call `db:sync_wal()` or `db:checkpoint()` to force durability at a point of your choosing. A clean close loses nothing in any mode.

### Compression

Compression is configured per column family as an **encoding pipeline**: up to `tidesdb.ENCODING_PIPELINE_MAX` (8) stages applied in order to key-log nodes and separated values. The default pipeline is empty, which stores data verbatim.

```lua
-- one stage
db:create_column_family("logs", { compression_algorithm = tidesdb.CompressionAlgorithm.LZ4 })

-- an explicit pipeline
db:create_column_family("archive", { encoding_pipeline = { tidesdb.CompressionAlgorithm.ZSTD } })
```

| `CompressionAlgorithm` | Id | CMake option |
|------------------------|----|--------------|
| `NONE` | 0 | always available |
| `SNAPPY` | 1 | `TIDESDB_WITH_SNAPPY` |
| `LZ4` | 2 | `TIDESDB_WITH_LZ4` |
| `ZSTD` | 3 | `TIDESDB_WITH_ZSTD` |
| `LZ4_FAST` | 4 | `TIDESDB_WITH_LZ4` |

Every algorithm is always defined, but a codec is only usable when the library was built with it. Ask first:

```lua
local algo = tidesdb.compression_available(tidesdb.CompressionAlgorithm.ZSTD)
    and tidesdb.CompressionAlgorithm.ZSTD or tidesdb.CompressionAlgorithm.NONE
db:create_column_family("events", { compression_algorithm = algo })
```

`encoding_pipeline` wins when both it and `compression_algorithm` are given. `NONE` entries in a pipeline are skipped, so `compression_algorithm = NONE` clears it. More than eight stages raises `TDB_ERR_INVALID_ARGS`. Config tables read back from the library (`default_column_family_config()`, `get_stats().config`) carry `encoding_pipeline` only.

### Log Levels

| `LogLevel` | Emits |
|------------|-------|
| `LOG_NONE` | Nothing |
| `LOG_TRACE` | Highly detailed messages for technical debugging, and everything below |
| `LOG_INFO` | Engine status and operations, and everything below (default) |
| `LOG_WARN` | Non-imminent errors that require awareness, and errors |
| `LOG_ERROR` | Failed operations only |

Logs go to stderr unless `log_to_file` is set, in which case they go to a file named `LOG` inside the database directory. The sink is process-wide: the last database opened with `log_to_file` owns it until it closes. `log_truncation_at` only applies with `log_to_file`.

## Database Configuration Reference

The options table of `TidesDB.open`, or the config table of `TidesDB.new` with `db_path` in it. Fields left out take the library default, and a numeric field set to 0 is resolved to the default at open for the thread counts, `block_cache_size`, `max_open_sstables`, `value_separation_threshold`, `vlog_segment_size`, `memtable_write_buffer_size` and the skip-list settings.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `db_path` | string | required | Path to the database directory; created if missing, but its parent must exist |
| `num_flush_threads` | integer | 2 | Flush worker threads |
| `num_compaction_threads` | integer | 2 | Compaction worker threads |
| `log_level` | `LogLevel` | `LOG_INFO` | Minimum severity to log (process-wide) |
| `block_cache_size` | integer | 64 MiB | Block cache size in bytes |
| `max_open_sstables` | integer | 1024 | Maximum concurrently open sstable file handles; lowered at open to fit the open-file ceiling |
| `log_to_file` | boolean | `false` | Write the log to `LOG` inside the database directory instead of stderr |
| `log_truncation_at` | integer | 0 | Size in bytes past which the log file is truncated (0 = never) |
| `memtable_write_buffer_size` | integer | 64 MiB | Memory the active memtable may occupy before it is rotated |
| `memtable_skip_list_max_level` | integer | 12 | Memtable skip list max level |
| `memtable_skip_list_probability` | number | 0.25 | Memtable skip list level probability |
| `memtable_sync_mode` | `SyncMode` | `SYNC_NONE` | Durability mode for the write-ahead log |
| `memtable_sync_interval_us` | integer | 1000000 | fsync interval in microseconds for `SYNC_INTERVAL` |
| `value_separation_threshold` | integer | 1024 | Values at or above this size go to the shared value log; keep it at or under a quarter of a family's `btree_klog_block_size` |
| `vlog_segment_size` | integer | 256 MiB | Size at which the value log seals a segment and opens a new one |
| `memtable_l0_queue_stall_threshold` | integer | 16 | Immutable-memtable queue depth at which writes stall (0 = never) |
| `memtable_idle_flush_seconds` | integer | 30 | Seconds the active memtable may sit unwritten before it is rotated (0 = never) |
| `txn_timeout_seconds` | integer | 0 | Seconds a transaction may stay active before its next operation expires it (0 = no timeout) |

The defaults listed are those of TidesDB 10.3.0, and the binding reads them from the library at runtime.

## Column Family Configuration Reference

The config table of `create_column_family` and `update_runtime_config`. Fields left out take the library default. Every field can be changed at runtime.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `level_size_ratio` | integer | 10 | Target size ratio between successive levels |
| `min_levels` | integer | 1 | Floor on the level count |
| `dividing_level_offset` | integer | 1 | How far above the largest level the dividing level sits |
| `keep_values_inline` | boolean | `false` | Keep every value in the key log regardless of `value_separation_threshold` |
| `btree_klog_block_size` | integer | 4096 | Target btree key-log node size in bytes (0 lets the btree choose its own, larger, default) |
| `encoding_pipeline` | list of `CompressionAlgorithm` | empty | Encodings applied in order, at most 8 |
| `compression_algorithm` | `CompressionAlgorithm` | | Write-only shorthand for a one-stage `encoding_pipeline` |
| `enable_bloom_filter` | boolean | `true` | Build bloom filters for point-get pruning |
| `bloom_fpr` | number | 0.01 | Target bloom filter false-positive rate |
| `default_isolation_level` | `IsolationLevel` | `READ_COMMITTED` | Isolation for transactions begun with `begin_txn_cf` |
| `l1_file_count_trigger` | integer | 4 | L1 sstable count that triggers compaction |
| `tombstone_density_trigger` | number | 0.5 | Tombstone density in [0, 1] at which an sstable escalates compaction (0 = disabled) |
| `tombstone_density_min_entries` | integer | 4096 | Minimum entries for an sstable to be judged by density (0 = no minimum) |

Booleans may also be given as 0 or 1.

## Error Handling

Every failing call raises a `TidesDBError` table, so use `pcall` to handle one:

```lua
local ok, err = pcall(txn.get, txn, cf, "key")
if not ok then
    if err:is_not_found() then
        print("not found")
    elseif err.code == tidesdb.TDB_ERR_NO_SPACE then
        print("disk full; retry once space is freed")
    else
        print(tostring(err))
    end
end
```

### `TidesDBError`

| Member | Description |
|--------|-------------|
| `err.code` | The `TDB_ERR_*` code; `TDB_ERR_UNKNOWN` for an error raised by the binding itself, such as a call on a closed handle |
| `err.message` | `"<context>: <library message> (code: <n>)"`; the library message comes from `tidesdb.strerror` |
| `err:is_not_found()` | `code == TDB_ERR_NOT_FOUND` |
| `err:is_conflict()` | `code == TDB_ERR_CONFLICT` |
| `err:is_locked()` | `code == TDB_ERR_LOCKED`, transient contention to retry |
| `tostring(err)` | `"TidesDBError: " .. message` |
| `TidesDBError.from_code(code, context)` | Build an error from a raw code |

`tidesdb.strerror(code)` returns the library's description of a code; it is never `nil`. Only the codes in the table below have a defined description.

### Error Codes

| Constant | Code | Meaning |
|----------|------|---------|
| `TDB_SUCCESS` | 0 | Success |
| `TDB_ERR_MEMORY` | -1 | Memory allocation failed |
| `TDB_ERR_INVALID_ARGS` | -2 | Invalid arguments, or an operation on a finished transaction |
| `TDB_ERR_NOT_FOUND` | -3 | Key or resource not found |
| `TDB_ERR_IO` | -4 | I/O error |
| `TDB_ERR_CORRUPTION` | -5 | Data corruption detected |
| `TDB_ERR_EXISTS` | -6 | Resource already exists |
| `TDB_ERR_CONFLICT` | -7 | Another transaction committed a conflicting write first; retry the transaction |
| `TDB_ERR_TOO_LARGE` | -8 | A value does not fit the space that has to hold it |
| `TDB_ERR_MEMORY_LIMIT` | -9 | Memory limit exceeded |
| `TDB_ERR_INVALID_DB` | -10 | Invalid database handle, or the database is closing |
| `TDB_ERR_UNKNOWN` | -11 | Unknown error |
| `TDB_ERR_LOCKED` | -12 | Transient contention: nothing was written, retry. Never absence or data loss. Any read, iterator step or maintenance call can report it, and so does opening a directory another handle holds. A commit or prepare that reports it behind a backup has ended its transaction, so the whole transaction is retried, while a `commit_prepared` that reports it stays prepared |
| `TDB_ERR_READONLY` | -13 | Read-only database |
| `TDB_ERR_TXN_EXPIRED` | -14 | The transaction outlived its timeout and was aborted |
| `TDB_ERR_NO_SPACE` | -15 | The device or filesystem is out of space; the data is intact and the operation succeeds once space is freed |
| `TDB_ERR_TXN_ABORTED` | -16 | The transaction was aborted with `request_abort` |
| `TDB_ERR_TOO_OLD` | -17 | The requested point in time is no longer reconstructable |
| `TDB_ERR_ROOT_EXECUTION` | -18 | The database was opened by a process running as root, refused on POSIX systems |

## Complete Example

```lua
local tidesdb = require("tidesdb")

local db = tidesdb.TidesDB.open("./example_db", {
    log_level = tidesdb.LogLevel.LOG_WARN,
    memtable_sync_mode = tidesdb.SyncMode.SYNC_INTERVAL,
    memtable_sync_interval_us = 100000,
})

local algo = tidesdb.compression_available(tidesdb.CompressionAlgorithm.LZ4)
    and tidesdb.CompressionAlgorithm.LZ4 or tidesdb.CompressionAlgorithm.NONE
db:create_column_family("users", { compression_algorithm = algo, bloom_fpr = 0.01 })
local cf = db:get_column_family("users")

-- write
local txn = db:begin_txn()
txn:put(cf, "user:1", "Alice")
txn:put(cf, "user:2", "Bob")
txn:put(cf, "session:abc", "temp", 30)
txn:commit()
txn:free()

-- read and scan
local read = db:begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
print("user:1 = " .. read:get(cf, "user:1"))

local iter = read:new_iterator(cf)
iter:seek("user:")
while iter:valid() do
    local key, value = iter:key_value()
    if key:sub(1, 5) ~= "user:" then
        break
    end
    print("  " .. key .. " = " .. value)
    iter:next()
end
iter:free()
read:free()

-- maintenance and stats
db:flush_memtable()
local stats = cf:get_stats()
print("levels " .. stats.num_levels .. ", keys " .. stats.total_keys)
print("commits " .. db:get_db_stats().txn_commits)

db:close()
```

## Threads and Lua States

A Lua state is single-threaded, and so are the binding's objects. A `TidesDB` handle and everything derived from it belong to the Lua state that opened the database. A database directory can be open in only one handle at a time, so a second Lua state, in this process or another, that opens the same directory gets `TDB_ERR_LOCKED`; share the work through the state that holds the handle instead. The engine runs its own flush and compaction threads, which never call back into Lua. Commit hooks run on the thread that commits, which is the thread running the Lua state.

## Utility Functions

| Function | Description |
|----------|-------------|
| `tidesdb.default_config()` | The library's database defaults, as a config table with an empty `db_path` |
| `tidesdb.default_column_family_config()` | The library's column family defaults, as a config table |
| `tidesdb.compression_available(algo)` | Whether the loaded library can use a `CompressionAlgorithm` |
| `tidesdb.raise_open_file_limit(desired)` | See [Open File Limit](#open-file-limit) |
| `tidesdb.strerror(code)` | The library's description of a result code |
| `tidesdb.stall_reason_name(reason)` | The short name of a `StallReason`, `"unknown"` outside the enum |
| `tidesdb.io_class_name(class)` | The short name of an `IoClass`, `"unknown"` outside the enum |
| `tidesdb.TIDESDB_VERSION` | `"10.3.0"`, the TidesDB release the binding is written against |
| `tidesdb._VERSION` | The binding version |
| `tidesdb.MAX_CF_NAME_LEN`, `ENCODING_PIPELINE_MAX`, `MAX_RANGE_BOUND_SIZE`, `MAX_LEVELS`, `MAX_ENCODING_CHAINS` | The limits from `db.h` |

## Testing

The tests are a plain LuaJIT script with no test framework. Run them from the repository root, with the TidesDB 10.3.0 library either on the loader's path or named by `TIDESDB_LIB`:

```bash
export LUA_PATH="./src/?.lua;;"
export TIDESDB_LIB=/usr/local/lib/libtidesdb.so

# every test
luajit tests/test_tidesdb.lua

# some tests, by name
luajit tests/test_tidesdb.lua test_get_latest test_set_write_base_allows_commit
```

Databases are created under `TIDESDB_TEST_DIR`, else `TMPDIR`, else `./test_data`, in a `tidesdb_lua_tests` directory that is removed when the run ends.

The FFI fills TidesDB's structs in place, so `test_struct_layout` checks every size and offset the FFI sees against `db.h`. By default it compares against a table that holds for 64-bit targets. To compare against your own compiler, build the layout program and point the test at its output:

```bash
cc -I/usr/local/include tests/struct_layout.c -o struct_layout
./struct_layout > layout.txt
TIDESDB_LAYOUT_FILE=layout.txt luajit tests/test_tidesdb.lua test_struct_layout
```
