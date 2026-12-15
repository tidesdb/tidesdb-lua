--[[
TidesDB Lua Bindings v10+

Copyright (C) TidesDB
Original Author: Alex Gaetano Padula

Licensed under the Mozilla Public License, v. 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.mozilla.org/en-US/MPL/2.0/

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
]]

local ffi = require("ffi")

-- time_t is not a type the FFI knows. Every 64-bit target and every Windows toolchain the
-- library is built with use a 64-bit time_t; a 32-bit Unix build uses the width of long.
if not pcall(ffi.typeof, "time_t") then
    if ffi.abi("64bit") or ffi.os == "Windows" then
        ffi.cdef("typedef int64_t time_t;")
    else
        ffi.cdef("typedef long time_t;")
    end
end

-- The declarations below mirror tidesdb/db.h of TidesDB 10.3.0. The structs are filled in
-- place by the library, so their fields, types and order must match the header exactly; the
-- layout test in tests/test_tidesdb.lua checks every size and offset.
ffi.cdef[[
    // Opaque handles
    typedef struct tidesdb_t tidesdb_t;
    typedef struct tidesdb_column_family_t tidesdb_column_family_t;
    typedef struct tidesdb_txn_t tidesdb_txn_t;
    typedef struct tidesdb_snapshot_t tidesdb_snapshot_t;
    typedef struct tidesdb_iter_t tidesdb_iter_t;

    // Enums
    typedef enum {
        TDB_LOG_NONE = 0,
        TDB_LOG_TRACE = 1,
        TDB_LOG_INFO = 2,
        TDB_LOG_WARN = 3,
        TDB_LOG_ERROR = 4
    } tidesdb_log_level_t;

    typedef enum {
        TDB_ISOLATION_READ_UNCOMMITTED = 0,
        TDB_ISOLATION_READ_COMMITTED = 1,
        TDB_ISOLATION_REPEATABLE_READ = 2,
        TDB_ISOLATION_SNAPSHOT = 3,
        TDB_ISOLATION_SERIALIZABLE = 4
    } tidesdb_isolation_level_t;

    typedef enum {
        TDB_TXN_STATE_ACTIVE = 0,
        TDB_TXN_STATE_PREPARED = 1,
        TDB_TXN_STATE_COMMITTED = 2,
        TDB_TXN_STATE_ABORTED = 3
    } tidesdb_txn_state_t;

    typedef enum {
        TDB_COMPRESS_NONE = 0,
        TDB_COMPRESS_SNAPPY = 1,
        TDB_COMPRESS_LZ4 = 2,
        TDB_COMPRESS_ZSTD = 3,
        TDB_COMPRESS_LZ4_FAST = 4
    } tidesdb_compression_algorithm_t;

    typedef enum {
        TDB_SYNC_NONE = 0,
        TDB_SYNC_FULL = 1,
        TDB_SYNC_INTERVAL = 2
    } tidesdb_sync_mode_t;

    typedef enum {
        TDB_STALL_WAL_APPEND = 0,
        TDB_STALL_ROTATE_LOCK,
        TDB_STALL_ROTATE_WORK,
        TDB_STALL_ADMISSION,
        TDB_STALL_MANIFEST_COMMIT,
        TDB_STALL_COUNT
    } tidesdb_stall_reason_t;

    typedef enum {
        TDB_IO_SSTABLE = 0,
        TDB_IO_WAL,
        TDB_IO_VLOG,
        TDB_IO_COUNT
    } tidesdb_io_class_t;

    // Limits
    static const int TDB_MAX_CF_NAME_LEN = 128;
    static const int TDB_ENCODING_PIPELINE_MAX = 8;
    static const int TDB_MAX_RANGE_BOUND_SIZE = 256;
    static const int TDB_MAX_LEVELS = 8;
    static const int TDB_MAX_ENCODING_CHAINS = 16;

    // Commit hook
    typedef struct tidesdb_commit_op_t {
        const uint8_t *key;
        size_t key_size;
        const uint8_t *value;
        size_t value_size;
        time_t ttl;
        int is_delete;
    } tidesdb_commit_op_t;

    typedef int (*tidesdb_commit_hook_fn)(const tidesdb_commit_op_t *ops, int num_ops,
                                          uint64_t commit_seq, void *ctx);

    // Configuration
    typedef struct tidesdb_column_family_config_t {
        char name[TDB_MAX_CF_NAME_LEN];
        size_t level_size_ratio;
        int min_levels;
        int dividing_level_offset;
        int keep_values_inline;
        size_t btree_klog_block_size;
        uint8_t encoding_pipeline[TDB_ENCODING_PIPELINE_MAX];
        uint8_t encoding_count;
        int enable_bloom_filter;
        double bloom_fpr;
        tidesdb_isolation_level_t default_isolation_level;
        int l1_file_count_trigger;
        double tombstone_density_trigger;
        uint64_t tombstone_density_min_entries;
        tidesdb_commit_hook_fn commit_hook_fn;
        void *commit_hook_ctx;
    } tidesdb_column_family_config_t;

    typedef struct tidesdb_config_t {
        char *db_path;
        int num_flush_threads;
        int num_compaction_threads;
        tidesdb_log_level_t log_level;
        size_t block_cache_size;
        size_t max_open_sstables;
        int log_to_file;
        size_t log_truncation_at;
        size_t memtable_write_buffer_size;
        int memtable_skip_list_max_level;
        float memtable_skip_list_probability;
        int memtable_sync_mode;
        uint64_t memtable_sync_interval_us;
        size_t value_separation_threshold;
        size_t vlog_segment_size;
        int memtable_l0_queue_stall_threshold;
        int memtable_idle_flush_seconds;
        int64_t txn_timeout_seconds;
    } tidesdb_config_t;

    // Statistics
    typedef struct tidesdb_cf_stats_t {
        int num_levels;
        tidesdb_column_family_config_t config;
        size_t level_sizes[TDB_MAX_LEVELS];
        int level_num_sstables[TDB_MAX_LEVELS];
        uint64_t level_key_counts[TDB_MAX_LEVELS];
        uint64_t level_tombstone_counts[TDB_MAX_LEVELS];
        uint64_t total_keys;
        uint64_t total_data_size;
        double avg_key_size;
        double avg_value_size;
        double read_amp;
        uint64_t btree_total_nodes;
        uint32_t btree_max_height;
        double btree_avg_height;
        uint64_t total_tombstones;
        double tombstone_ratio;
        double max_sst_density;
        int max_sst_density_level;
        uint64_t wal_bytes_written;
        uint64_t flush_bytes_written;
        uint64_t compaction_bytes_written;
        uint64_t compaction_bytes_read;
        uint64_t user_bytes_written;
        uint64_t compaction_count;
        uint64_t unflushed_key_count;
        uint64_t filter_resident_bytes;
    } tidesdb_cf_stats_t;

    typedef struct tidesdb_cache_stats_t {
        int enabled;
        size_t total_entries;
        size_t total_bytes;
        uint64_t hits;
        uint64_t misses;
        double hit_rate;
        size_t num_partitions;
    } tidesdb_cache_stats_t;

    typedef struct {
        uint8_t ids[TDB_ENCODING_PIPELINE_MAX];
        int id_count;
        uint64_t logical_bytes;
        uint64_t stored_bytes;
        uint64_t item_count;
    } tidesdb_encoding_stats_t;

    typedef struct tidesdb_db_stats_t {
        int num_column_families;
        int immutable_memtable_count;
        int compaction_pending_count;
        int total_sstable_count;
        uint64_t total_data_size_bytes;
        int num_open_sstables;
        uint64_t global_seq;
        uint64_t min_snapshot_seq;
        int active_txn_count;
        int64_t txn_memory_bytes;
        uint64_t txn_commits;
        uint64_t txn_conflicts;
        size_t memtable_bytes;
        int is_flushing;
        uint32_t next_cf_index;
        uint64_t wal_generation;
        uint64_t flush_count;
        uint64_t compaction_count;
        uint64_t flush_bytes_written;
        uint64_t compaction_bytes_written;
        uint64_t compaction_bytes_read;
        uint64_t wal_bytes_written;
        uint64_t user_bytes_written;
        uint64_t vlog_file_size;
        uint64_t vlog_value_count;
        uint64_t vlog_used_bytes;
        uint64_t vlog_stored_bytes;
        uint64_t vlog_live_bytes;
        uint64_t vlog_segment_count;
        uint64_t vlog_bytes_written;
        uint64_t vlog_dead_bytes;
        uint64_t vlog_reclaim_calls;
        uint64_t vlog_reclaim_passes;
        uint64_t vlog_segments_retired;
        uint64_t vlog_segments_drainable;
        uint64_t writes_throttled;
        uint64_t writes_blocked;
        uint64_t write_stall_us;
        uint64_t write_stall_ceiling_hits;
    } tidesdb_db_stats_t;

    typedef struct {
        tidesdb_txn_t *txn;
        const uint8_t *xid;
        size_t xid_size;
    } tidesdb_prepared_txn_t;

    typedef struct {
        uint64_t count;
        uint64_t total_us;
        uint64_t max_us;
    } tidesdb_stall_stat_t;

    typedef struct {
        tidesdb_stall_stat_t reasons[TDB_STALL_COUNT];
    } tidesdb_stall_stats_t;

    typedef struct {
        uint64_t ops;
        uint64_t bytes;
        uint64_t total_us;
        uint64_t max_us;
    } tidesdb_io_stat_t;

    typedef struct {
        tidesdb_io_stat_t classes[TDB_IO_COUNT];
    } tidesdb_io_stats_t;

    typedef struct {
        uint64_t sstables_overlapping;
        uint64_t estimated_keys;
        int keys_exact;
    } tidesdb_range_stats_t;

    // Library
    int tidesdb_compression_available(tidesdb_compression_algorithm_t type);
    const char *tidesdb_strerror(int code);
    tidesdb_column_family_config_t tidesdb_default_column_family_config(void);
    tidesdb_config_t tidesdb_default_config(void);
    long tidesdb_raise_open_file_limit(long desired);
    void tidesdb_free(void *ptr);

    // Database lifecycle
    int tidesdb_open(const tidesdb_config_t *config, tidesdb_t **db);
    int tidesdb_close(tidesdb_t *db);

    // Column families
    int tidesdb_create_column_family(tidesdb_t *db, const char *name,
                                     const tidesdb_column_family_config_t *config);
    int tidesdb_drop_column_family(tidesdb_t *db, const char *name);
    int tidesdb_rename_column_family(tidesdb_t *db, const char *old_name, const char *new_name);
    int tidesdb_clone_column_family(tidesdb_t *db, const char *src_name, const char *dst_name);
    tidesdb_column_family_t *tidesdb_get_column_family(tidesdb_t *db, const char *name);
    int tidesdb_list_column_families(tidesdb_t *db, char ***names, int *count);
    int tidesdb_cf_update_runtime_config(tidesdb_t *db, tidesdb_column_family_t *cf,
                                         const tidesdb_column_family_config_t *new_config,
                                         int persist_to_disk);
    int tidesdb_cf_set_commit_hook(tidesdb_t *db, tidesdb_column_family_t *cf,
                                   tidesdb_commit_hook_fn fn, void *ctx);

    // Transactions
    int tidesdb_txn_begin(tidesdb_t *db, tidesdb_txn_t **txn);
    int tidesdb_txn_begin_with_isolation(tidesdb_t *db, tidesdb_isolation_level_t isolation,
                                         tidesdb_txn_t **txn);
    int tidesdb_snapshot_create(tidesdb_t *db, tidesdb_snapshot_t **snapshot);
    void tidesdb_snapshot_release(tidesdb_snapshot_t *snapshot);
    uint64_t tidesdb_snapshot_seq(const tidesdb_snapshot_t *snapshot);
    int tidesdb_txn_begin_at_snapshot(tidesdb_t *db, tidesdb_snapshot_t *snapshot, tidesdb_txn_t **txn);
    int tidesdb_txn_begin_at_seq(tidesdb_t *db, uint64_t seq, tidesdb_txn_t **txn);
    uint64_t tidesdb_oldest_readable_seq(const tidesdb_t *db);
    int tidesdb_txn_begin_cf(tidesdb_t *db, tidesdb_column_family_t *cf, tidesdb_txn_t **txn);
    int tidesdb_txn_put(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                        size_t key_size, const uint8_t *value, size_t value_size, time_t ttl);
    int tidesdb_txn_get(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                        size_t key_size, uint8_t **value, size_t *value_size);
    int tidesdb_txn_get_ttl(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                            size_t key_size, time_t *ttl);
    int tidesdb_txn_get_latest(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                               size_t key_size, uint8_t **value, size_t *value_size, uint64_t *seq);
    int tidesdb_txn_set_write_base(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                                   size_t key_size, uint64_t base);
    int tidesdb_txn_get_notrack(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                                size_t key_size, uint8_t **value, size_t *value_size);
    uint64_t tidesdb_txn_read_snapshot(const tidesdb_txn_t *txn);
    int tidesdb_txn_contains(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                             size_t key_size);
    int tidesdb_txn_delete_range(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *lo,
                                 size_t lo_size, const uint8_t *hi, size_t hi_size);
    int tidesdb_txn_delete_prefix(tidesdb_txn_t *txn, tidesdb_column_family_t *cf,
                                  const uint8_t *prefix, size_t prefix_size);
    int tidesdb_txn_delete(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                           size_t key_size);
    int tidesdb_txn_single_delete(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *key,
                                  size_t key_size);
    int tidesdb_txn_commit(tidesdb_txn_t *txn);
    int tidesdb_txn_rollback(tidesdb_txn_t *txn);
    int tidesdb_txn_set_timeout(tidesdb_txn_t *txn, int64_t seconds);
    void tidesdb_txn_request_abort(tidesdb_txn_t *txn);
    int tidesdb_txn_prepare(tidesdb_txn_t *txn, const uint8_t *xid, size_t xid_size);
    int tidesdb_txn_commit_prepared(tidesdb_txn_t *txn);
    int tidesdb_txn_rollback_prepared(tidesdb_txn_t *txn);
    int tidesdb_recover_prepared(tidesdb_t *db, tidesdb_prepared_txn_t *out, int max, int *out_count);
    int tidesdb_txn_state(const tidesdb_txn_t *txn, tidesdb_txn_state_t *out_state);
    int tidesdb_txn_reset(tidesdb_txn_t *txn, tidesdb_isolation_level_t isolation);
    void tidesdb_txn_free(tidesdb_txn_t *txn);

    // Savepoints
    int tidesdb_txn_savepoint(tidesdb_txn_t *txn, const char *name);
    int tidesdb_txn_rollback_to_savepoint(tidesdb_txn_t *txn, const char *name);
    int tidesdb_txn_release_savepoint(tidesdb_txn_t *txn, const char *name);

    // Iterators
    int tidesdb_iter_new(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, tidesdb_iter_t **iter);
    int tidesdb_iter_new_range(tidesdb_txn_t *txn, tidesdb_column_family_t *cf, const uint8_t *lower,
                               size_t lower_size, const uint8_t *upper, size_t upper_size,
                               tidesdb_iter_t **iter);
    int tidesdb_iter_seek(tidesdb_iter_t *iter, const uint8_t *key, size_t key_size);
    int tidesdb_iter_seek_for_prev(tidesdb_iter_t *iter, const uint8_t *key, size_t key_size);
    int tidesdb_iter_seek_to_first(tidesdb_iter_t *iter);
    int tidesdb_iter_seek_to_last(tidesdb_iter_t *iter);
    int tidesdb_iter_next(tidesdb_iter_t *iter);
    int tidesdb_iter_prev(tidesdb_iter_t *iter);
    int tidesdb_iter_valid(tidesdb_iter_t *iter);
    int tidesdb_iter_key(tidesdb_iter_t *iter, uint8_t **key, size_t *key_size);
    int tidesdb_iter_value(tidesdb_iter_t *iter, uint8_t **value, size_t *value_size);
    int tidesdb_iter_ttl(tidesdb_iter_t *iter, time_t *ttl);
    int tidesdb_iter_key_value(tidesdb_iter_t *iter, uint8_t **key, size_t *key_size, uint8_t **value,
                               size_t *value_size);
    void tidesdb_iter_free(tidesdb_iter_t *iter);

    // Maintenance
    int tidesdb_compact(tidesdb_t *db, tidesdb_column_family_t *cf);
    int tidesdb_compact_range(tidesdb_t *db, tidesdb_column_family_t *cf, const uint8_t *start_key,
                              size_t start_key_size, const uint8_t *end_key, size_t end_key_size);
    int tidesdb_flush_memtable(tidesdb_t *db);
    int tidesdb_is_flushing(tidesdb_t *db);
    int tidesdb_is_compacting(tidesdb_column_family_t *cf);
    int tidesdb_sync_wal(tidesdb_t *db);
    int tidesdb_backup(tidesdb_t *db, const char *dir);
    int tidesdb_checkpoint(tidesdb_t *db);

    // Statistics
    int tidesdb_get_cf_stats(tidesdb_column_family_t *cf, tidesdb_cf_stats_t *stats);
    int tidesdb_cf_estimate_cardinality(tidesdb_column_family_t *cf, uint64_t *out_estimate);
    int tidesdb_get_db_stats(tidesdb_t *db, tidesdb_db_stats_t *stats);
    int tidesdb_get_klog_encoding_stats(tidesdb_t *db, tidesdb_encoding_stats_t *out, size_t max,
                                        size_t *out_count);
    int tidesdb_get_vlog_encoding_stats(tidesdb_t *db, tidesdb_encoding_stats_t *out, size_t max,
                                        size_t *out_count);
    int tidesdb_get_cache_stats(tidesdb_t *db, tidesdb_cache_stats_t *stats);
    const char *tidesdb_stall_reason_name(tidesdb_stall_reason_t reason);
    int tidesdb_get_stall_stats(tidesdb_t *db, tidesdb_stall_stats_t *stats);
    const char *tidesdb_io_class_name(tidesdb_io_class_t cls);
    int tidesdb_get_io_stats(tidesdb_t *db, tidesdb_io_stats_t *stats);
    int tidesdb_range_stats(tidesdb_t *db, tidesdb_column_family_t *cf, const uint8_t *key_a,
                            size_t key_a_size, const uint8_t *key_b, size_t key_b_size,
                            tidesdb_range_stats_t *out);
]]

-- The release of the TidesDB C library these bindings are written against
local TIDESDB_VERSION = "10.3.0"

-- Load the TidesDB library. TIDESDB_LIB names an exact file to load and is the only path
-- tried when it is set. Otherwise the loader's own search runs first (LD_LIBRARY_PATH,
-- DYLD_LIBRARY_PATH or PATH), then the usual install directories. A candidate that loads but
-- lacks tidesdb_txn_set_write_base is an older TidesDB, which is skipped rather than bound,
-- since its structs and calls do not match the declarations above.
local lib
local function load_library()
    local candidates = {}
    local override = os.getenv("TIDESDB_LIB")
    if override and override ~= "" then
        candidates = {override}
    else
        local lib_names
        if ffi.os == "Windows" then
            lib_names = {"tidesdb.dll", "libtidesdb.dll"}
        elseif ffi.os == "OSX" then
            lib_names = {"libtidesdb.dylib", "libtidesdb.10.dylib"}
        else
            lib_names = {"libtidesdb.so", "libtidesdb.so.10"}
        end

        local search_paths = {
            "",
            "/usr/local/lib/",
            "/usr/lib/",
            "/opt/homebrew/lib/",
            "/mingw64/lib/",
            "/mingw64/bin/",
        }

        for _, path in ipairs(search_paths) do
            for _, lib_name in ipairs(lib_names) do
                table.insert(candidates, path .. lib_name)
            end
        end
    end

    local stale = {}
    for _, candidate in ipairs(candidates) do
        local ok, result = pcall(ffi.load, candidate)
        if ok then
            if pcall(function() return result.tidesdb_txn_set_write_base end) then
                return result
            end
            table.insert(stale, candidate)
        end
    end

    local msg = "Could not load TidesDB " .. TIDESDB_VERSION .. ". " ..
        "Please ensure libtidesdb is installed and in your library path, or set TIDESDB_LIB " ..
        "to the library file. " ..
        "On Linux: /usr/local/lib or set LD_LIBRARY_PATH. " ..
        "On macOS: /usr/local/lib or /opt/homebrew/lib or set DYLD_LIBRARY_PATH. " ..
        "On Windows: ensure tidesdb.dll is in PATH or current directory."
    if #stale > 0 then
        msg = msg .. " Skipped libraries older than TidesDB " .. TIDESDB_VERSION .. ": " ..
            table.concat(stale, ", ")
    end
    error(msg)
end

lib = load_library()

-- Module table
local tidesdb = {}

tidesdb.TIDESDB_VERSION = TIDESDB_VERSION

-- Constants
tidesdb.TDB_SUCCESS = 0
tidesdb.TDB_ERR_MEMORY = -1
tidesdb.TDB_ERR_INVALID_ARGS = -2
tidesdb.TDB_ERR_NOT_FOUND = -3
tidesdb.TDB_ERR_IO = -4
tidesdb.TDB_ERR_CORRUPTION = -5
tidesdb.TDB_ERR_EXISTS = -6
tidesdb.TDB_ERR_CONFLICT = -7
tidesdb.TDB_ERR_TOO_LARGE = -8
tidesdb.TDB_ERR_MEMORY_LIMIT = -9
tidesdb.TDB_ERR_INVALID_DB = -10
tidesdb.TDB_ERR_UNKNOWN = -11
tidesdb.TDB_ERR_LOCKED = -12
tidesdb.TDB_ERR_READONLY = -13
tidesdb.TDB_ERR_TXN_EXPIRED = -14
tidesdb.TDB_ERR_NO_SPACE = -15
tidesdb.TDB_ERR_TXN_ABORTED = -16
tidesdb.TDB_ERR_TOO_OLD = -17
tidesdb.TDB_ERR_ROOT_EXECUTION = -18

-- Limits
tidesdb.MAX_CF_NAME_LEN = 128
tidesdb.ENCODING_PIPELINE_MAX = 8
tidesdb.MAX_RANGE_BOUND_SIZE = 256
tidesdb.MAX_LEVELS = 8
tidesdb.MAX_ENCODING_CHAINS = 16

-- Compression algorithms, used as stages of a column family's encoding pipeline
tidesdb.CompressionAlgorithm = {
    NONE = 0,
    SNAPPY = 1,
    LZ4 = 2,
    ZSTD = 3,
    LZ4_FAST = 4,
}

-- Sync modes for the shared write-ahead log
tidesdb.SyncMode = {
    SYNC_NONE = 0,
    SYNC_FULL = 1,
    SYNC_INTERVAL = 2,
}

-- Log levels. A message is emitted when its severity meets or exceeds the level.
tidesdb.LogLevel = {
    LOG_NONE = 0,
    LOG_TRACE = 1,
    LOG_INFO = 2,
    LOG_WARN = 3,
    LOG_ERROR = 4,
}

-- Isolation levels
tidesdb.IsolationLevel = {
    READ_UNCOMMITTED = 0,
    READ_COMMITTED = 1,
    REPEATABLE_READ = 2,
    SNAPSHOT = 3,
    SERIALIZABLE = 4,
}

-- Transaction lifecycle states, as Transaction:state() reports them
tidesdb.TxnState = {
    ACTIVE = 0,
    PREPARED = 1,
    COMMITTED = 2,
    ABORTED = 3,
}

-- The places a writer can be made to wait, indexing get_stall_stats
tidesdb.StallReason = {
    WAL_APPEND = 0,
    ROTATE_LOCK = 1,
    ROTATE_WORK = 2,
    ADMISSION = 3,
    MANIFEST_COMMIT = 4,
}

-- The kinds of file the engine writes, indexing get_io_stats
tidesdb.IoClass = {
    SSTABLE = 0,
    WAL = 1,
    VLOG = 2,
}

-- TidesDBError class
local TidesDBError = {}
TidesDBError.__index = TidesDBError

function TidesDBError.new(message, code)
    local self = setmetatable({}, TidesDBError)
    self.message = message
    self.code = code or tidesdb.TDB_ERR_UNKNOWN
    return self
end

-- The message is the library's own description of the code, from tidesdb_strerror
function TidesDBError.from_code(code, context)
    local msg = ffi.string(lib.tidesdb_strerror(code))
    if context and context ~= "" then
        msg = context .. ": " .. msg .. " (code: " .. code .. ")"
    else
        msg = msg .. " (code: " .. code .. ")"
    end
    return TidesDBError.new(msg, code)
end

function TidesDBError:__tostring()
    return "TidesDBError: " .. self.message
end

function TidesDBError:is_not_found()
    return self.code == tidesdb.TDB_ERR_NOT_FOUND
end

function TidesDBError:is_conflict()
    return self.code == tidesdb.TDB_ERR_CONFLICT
end

-- Transient contention. Nothing was written and the call should be retried; it never means
-- absence or data loss.
function TidesDBError:is_locked()
    return self.code == tidesdb.TDB_ERR_LOCKED
end

tidesdb.TidesDBError = TidesDBError

-- Helper function to check result and raise error
local function check_result(result, context)
    if result ~= tidesdb.TDB_SUCCESS then
        error(TidesDBError.from_code(result, context))
    end
end

-- Refuse an isolation level outside the enum with TDB_ERR_INVALID_ARGS before it reaches the
-- library, which reports such a level as out of memory instead of as an invalid argument
local function check_isolation(isolation, context)
    if type(isolation) ~= "number" or isolation % 1 ~= 0
        or isolation < tidesdb.IsolationLevel.READ_UNCOMMITTED
        or isolation > tidesdb.IsolationLevel.SERIALIZABLE then
        error(TidesDBError.from_code(tidesdb.TDB_ERR_INVALID_ARGS, context))
    end
end

-- A short description of a result code, as the library words it. Never nil; an unknown code
-- describes itself as unknown.
function tidesdb.strerror(code)
    return ffi.string(lib.tidesdb_strerror(code))
end

-- Whether this build of the library can compress and decompress with an algorithm.
-- CompressionAlgorithm.NONE is always available.
function tidesdb.compression_available(algorithm)
    return lib.tidesdb_compression_available(algorithm) ~= 0
end

-- The library's stable short name for a StallReason, "unknown" outside the enum
function tidesdb.stall_reason_name(reason)
    return ffi.string(lib.tidesdb_stall_reason_name(reason))
end

-- The library's stable short name for an IoClass, "unknown" outside the enum
function tidesdb.io_class_name(class)
    return ffi.string(lib.tidesdb_io_class_name(class))
end

-- Raise this process's open-file ceiling toward `desired` descriptors. Call
-- BEFORE opening a database. A value <= 0 just reports the current ceiling.
-- Returns the open-file ceiling in effect after the attempt.
function tidesdb.raise_open_file_limit(desired)
    return tonumber(lib.tidesdb_raise_open_file_limit(desired or 0))
end

local function to_flag(value)
    if type(value) == "number" then
        return value ~= 0 and 1 or 0
    end
    return value and 1 or 0
end

-- Database configuration fields, in the order of tidesdb_config_t, with how each is read
-- back into Lua
local db_config_fields = {
    {"num_flush_threads", tonumber},
    {"num_compaction_threads", tonumber},
    {"log_level", tonumber},
    {"block_cache_size", tonumber},
    {"max_open_sstables", tonumber},
    {"log_to_file", "flag"},
    {"log_truncation_at", tonumber},
    {"memtable_write_buffer_size", tonumber},
    {"memtable_skip_list_max_level", tonumber},
    {"memtable_skip_list_probability", tonumber},
    {"memtable_sync_mode", tonumber},
    {"memtable_sync_interval_us", tonumber},
    {"value_separation_threshold", tonumber},
    {"vlog_segment_size", tonumber},
    {"memtable_l0_queue_stall_threshold", tonumber},
    {"memtable_idle_flush_seconds", tonumber},
    {"txn_timeout_seconds", tonumber},
}

-- Column family configuration fields, in the order of tidesdb_column_family_config_t,
-- except the encoding pipeline, the name and the commit hook, which are handled apart
local cf_config_fields = {
    {"level_size_ratio", tonumber},
    {"min_levels", tonumber},
    {"dividing_level_offset", tonumber},
    {"keep_values_inline", "flag"},
    {"btree_klog_block_size", tonumber},
    {"enable_bloom_filter", "flag"},
    {"bloom_fpr", tonumber},
    {"default_isolation_level", tonumber},
    {"l1_file_count_trigger", tonumber},
    {"tombstone_density_trigger", tonumber},
    {"tombstone_density_min_entries", tonumber},
}

local function fields_from_c(c_struct, fields, out)
    for _, field in ipairs(fields) do
        local name, kind = field[1], field[2]
        if kind == "flag" then
            out[name] = c_struct[name] ~= 0
        else
            out[name] = kind(c_struct[name])
        end
    end
    return out
end

local function fields_to_c(config, fields, c_struct)
    for _, field in ipairs(fields) do
        local name, kind = field[1], field[2]
        local value = config[name]
        if value ~= nil then
            if kind == "flag" then
                c_struct[name] = to_flag(value)
            else
                c_struct[name] = value
            end
        end
    end
end

local function cf_config_from_c(c_config)
    local config = fields_from_c(c_config, cf_config_fields, {})
    local pipeline = {}
    for i = 0, c_config.encoding_count - 1 do
        table.insert(pipeline, c_config.encoding_pipeline[i])
    end
    config.encoding_pipeline = pipeline
    return config
end

-- Build a C column family configuration. Fields the table leaves nil keep the library's
-- defaults, so a partial table is enough. encoding_pipeline is a list of
-- CompressionAlgorithm ids applied in order; compression_algorithm is a shorthand for a one
-- stage pipeline, and NONE clears it.
local function cf_config_to_c(config)
    local c_config = lib.tidesdb_default_column_family_config()
    if config == nil then
        return c_config
    end
    fields_to_c(config, cf_config_fields, c_config)

    local pipeline = config.encoding_pipeline
    if pipeline == nil and config.compression_algorithm ~= nil then
        pipeline = {config.compression_algorithm}
    end
    if pipeline ~= nil then
        local count = 0
        for _, id in ipairs(pipeline) do
            if id ~= tidesdb.CompressionAlgorithm.NONE then
                if count >= tidesdb.ENCODING_PIPELINE_MAX then
                    error(TidesDBError.new("encoding pipeline holds at most " ..
                        tidesdb.ENCODING_PIPELINE_MAX .. " stages", tidesdb.TDB_ERR_INVALID_ARGS))
                end
                c_config.encoding_pipeline[count] = id
                count = count + 1
            end
        end
        c_config.encoding_count = count
    end
    return c_config
end

-- Default configurations, read from the library so the binding tracks its defaults
function tidesdb.default_config()
    local config = fields_from_c(lib.tidesdb_default_config(), db_config_fields, {})
    config.db_path = ""
    return config
end

function tidesdb.default_column_family_config()
    return cf_config_from_c(lib.tidesdb_default_column_family_config())
end

-- Iterator class
local Iterator = {}
Iterator.__index = Iterator

function Iterator.new(iter_ptr, db)
    local self = setmetatable({}, Iterator)
    self._iter = iter_ptr
    self._db = db
    self._closed = false
    db._iters[self] = true
    return self
end

local function check_iter(iter)
    if iter._closed then
        error(TidesDBError.new("Iterator is closed"))
    end
end

-- A positioning call that runs off either end leaves the iterator invalid rather than
-- raising; it returns whether the iterator is on an entry
local function check_position(result, context)
    if result == tidesdb.TDB_ERR_NOT_FOUND then
        return false
    end
    check_result(result, context)
    return true
end

function Iterator:seek_to_first()
    check_iter(self)
    return check_position(lib.tidesdb_iter_seek_to_first(self._iter), "failed to seek to first")
end

function Iterator:seek_to_last()
    check_iter(self)
    return check_position(lib.tidesdb_iter_seek_to_last(self._iter), "failed to seek to last")
end

function Iterator:seek(key)
    check_iter(self)
    return check_position(lib.tidesdb_iter_seek(self._iter, key, #key), "failed to seek")
end

function Iterator:seek_for_prev(key)
    check_iter(self)
    return check_position(lib.tidesdb_iter_seek_for_prev(self._iter, key, #key),
        "failed to seek for prev")
end

function Iterator:valid()
    if self._closed then
        return false
    end
    return lib.tidesdb_iter_valid(self._iter) ~= 0
end

function Iterator:next()
    check_iter(self)
    return check_position(lib.tidesdb_iter_next(self._iter), "failed to step to next")
end

function Iterator:prev()
    check_iter(self)
    return check_position(lib.tidesdb_iter_prev(self._iter), "failed to step to prev")
end

-- Copy a buffer the library allocated into a Lua string and release it through tidesdb_free
local function take_buffer(ptr, size)
    local s = ffi.string(ptr, size)
    lib.tidesdb_free(ptr)
    return s
end

function Iterator:key()
    check_iter(self)
    local key_ptr = ffi.new("uint8_t*[1]")
    local key_size = ffi.new("size_t[1]")
    local result = lib.tidesdb_iter_key(self._iter, key_ptr, key_size)
    check_result(result, "failed to get key")
    return take_buffer(key_ptr[0], key_size[0])
end

function Iterator:value()
    check_iter(self)
    local value_ptr = ffi.new("uint8_t*[1]")
    local value_size = ffi.new("size_t[1]")
    local result = lib.tidesdb_iter_value(self._iter, value_ptr, value_size)
    check_result(result, "failed to get value")
    return take_buffer(value_ptr[0], value_size[0])
end

function Iterator:key_value()
    check_iter(self)
    local key_ptr = ffi.new("uint8_t*[1]")
    local key_size = ffi.new("size_t[1]")
    local value_ptr = ffi.new("uint8_t*[1]")
    local value_size = ffi.new("size_t[1]")
    local result = lib.tidesdb_iter_key_value(self._iter, key_ptr, key_size, value_ptr, value_size)
    check_result(result, "failed to get key-value")
    return take_buffer(key_ptr[0], key_size[0]), take_buffer(value_ptr[0], value_size[0])
end

-- The current entry's expiry as an absolute Unix timestamp in seconds, or -1 when it never
-- expires
function Iterator:ttl()
    check_iter(self)
    local ttl = ffi.new("time_t[1]")
    local result = lib.tidesdb_iter_ttl(self._iter, ttl)
    check_result(result, "failed to get ttl")
    return tonumber(ttl[0])
end

function Iterator:close()
    if not self._closed and self._iter ~= nil then
        lib.tidesdb_iter_free(self._iter)
        self._closed = true
        self._db._iters[self] = nil
    end
end

function Iterator:free()
    self:close()
end

tidesdb.Iterator = Iterator

-- ColumnFamily class. A handle belongs to the database it was looked up in and is invalid
-- once that family is dropped.
local ColumnFamily = {}
ColumnFamily.__index = ColumnFamily

function ColumnFamily.new(db, cf_ptr, name)
    local self = setmetatable({}, ColumnFamily)
    self._db = db
    self._cf = cf_ptr
    self.name = name
    return self
end

local function check_db(db)
    if db._closed then
        error(TidesDBError.new("Database is closed"))
    end
end

-- Run one forced compaction pass. Raises TDB_ERR_LOCKED at once if a compaction already
-- holds the family; retry later.
function ColumnFamily:compact()
    check_db(self._db)
    local result = lib.tidesdb_compact(self._db._db, self._cf)
    check_result(result, "failed to compact column family")
end

-- Compact every sstable overlapping [start_key, end_key). A nil or empty endpoint is
-- unbounded, but both unbounded is refused in favour of compact().
function ColumnFamily:compact_range(start_key, end_key)
    check_db(self._db)
    local start_ptr, start_len = nil, 0
    if start_key ~= nil and #start_key > 0 then
        start_ptr = start_key
        start_len = #start_key
    end
    local end_ptr, end_len = nil, 0
    if end_key ~= nil and #end_key > 0 then
        end_ptr = end_key
        end_len = #end_key
    end
    local result = lib.tidesdb_compact_range(self._db._db, self._cf, start_ptr, start_len,
        end_ptr, end_len)
    check_result(result, "failed to compact range")
end

function ColumnFamily:is_compacting()
    check_db(self._db)
    return lib.tidesdb_is_compacting(self._cf) ~= 0
end

-- Apply a new configuration at runtime. Every field may change. Fields the table leaves nil
-- take the library's defaults, not the family's current values, so start from
-- cf:get_stats().config to change one field and keep the rest.
function ColumnFamily:update_runtime_config(config, persist_to_disk)
    check_db(self._db)
    if persist_to_disk == nil then
        persist_to_disk = true
    end
    local c_config = cf_config_to_c(config)
    local result = lib.tidesdb_cf_update_runtime_config(self._db._db, self._cf, c_config,
        persist_to_disk and 1 or 0)
    check_result(result, "failed to update runtime config")
end

-- Wrap a Lua function as a commit hook callback. Each op reaches the function as a table
-- holding key, value (nil for every delete), range_end (the exclusive upper bound of a range
-- or prefix delete, which the library carries in the value of a delete, nil otherwise), ttl
-- (the absolute expiry the engine stored, -1 for none) and is_delete. An error raised by the
-- function counts as a failed hook, which the engine logs without undoing the commit.
local function commit_hook_callback(fn)
    return ffi.cast("tidesdb_commit_hook_fn", function(ops, num_ops, commit_seq, _)
        local list = {}
        for i = 0, num_ops - 1 do
            local op = ops[i]
            local is_delete = op.is_delete ~= 0
            local bytes = ""
            if op.value ~= nil and op.value_size > 0 then
                bytes = ffi.string(op.value, op.value_size)
            end
            local value, range_end = nil, nil
            if not is_delete then
                value = bytes
            elseif bytes ~= "" then
                range_end = bytes
            end
            list[i + 1] = {
                key = ffi.string(op.key, op.key_size),
                value = value,
                range_end = range_end,
                ttl = tonumber(op.ttl),
                is_delete = is_delete,
            }
        end
        local ok, rc = pcall(fn, list, commit_seq)
        if not ok then
            return -1
        end
        return tonumber(rc) or 0
    end)
end

-- Install a commit hook, called synchronously on the committing thread with every batch a
-- commit or commit_prepared writes to this family, once it is logged, applied and visible.
-- fn is either a Lua function taking (ops, commit_seq), with commit_seq as uint64_t cdata
-- and ops as described on commit_hook_callback above, or an ffi callback of type
-- tidesdb_commit_hook_fn taking ctx as its last argument. A Lua function is wrapped here and
-- the wrapper is kept alive, replaced or not, until the database closes.
function ColumnFamily:set_commit_hook(fn, ctx)
    check_db(self._db)
    if type(fn) == "function" then
        fn = commit_hook_callback(fn)
        table.insert(self._db._hooks, fn)
        ctx = nil
    end
    local result = lib.tidesdb_cf_set_commit_hook(self._db._db, self._cf, fn, ctx)
    check_result(result, "failed to set commit hook")
end

function ColumnFamily:clear_commit_hook()
    check_db(self._db)
    local result = lib.tidesdb_cf_set_commit_hook(self._db._db, self._cf, nil, nil)
    check_result(result, "failed to clear commit hook")
end

-- Copy the first n entries of a C array into a Lua list
local function list_from_c(array, n)
    local list = {}
    for i = 0, n - 1 do
        list[i + 1] = tonumber(array[i])
    end
    return list
end

-- Statistics for this column family. The level lists hold num_levels entries, L1 first.
-- name is the family's current name, which reflects a rename where the handle's name does
-- not.
function ColumnFamily:get_stats()
    check_db(self._db)
    local c_stats = ffi.new("tidesdb_cf_stats_t")
    local result = lib.tidesdb_get_cf_stats(self._cf, c_stats)
    check_result(result, "failed to get column family stats")

    local n = c_stats.num_levels
    return {
        name = ffi.string(c_stats.config.name),
        num_levels = n,
        config = cf_config_from_c(c_stats.config),
        level_sizes = list_from_c(c_stats.level_sizes, n),
        level_num_sstables = list_from_c(c_stats.level_num_sstables, n),
        level_key_counts = list_from_c(c_stats.level_key_counts, n),
        level_tombstone_counts = list_from_c(c_stats.level_tombstone_counts, n),
        total_keys = tonumber(c_stats.total_keys),
        total_data_size = tonumber(c_stats.total_data_size),
        avg_key_size = c_stats.avg_key_size,
        avg_value_size = c_stats.avg_value_size,
        read_amp = c_stats.read_amp,
        btree_total_nodes = tonumber(c_stats.btree_total_nodes),
        btree_max_height = tonumber(c_stats.btree_max_height),
        btree_avg_height = c_stats.btree_avg_height,
        total_tombstones = tonumber(c_stats.total_tombstones),
        tombstone_ratio = c_stats.tombstone_ratio,
        max_sst_density = c_stats.max_sst_density,
        max_sst_density_level = c_stats.max_sst_density_level,
        wal_bytes_written = tonumber(c_stats.wal_bytes_written),
        flush_bytes_written = tonumber(c_stats.flush_bytes_written),
        compaction_bytes_written = tonumber(c_stats.compaction_bytes_written),
        compaction_bytes_read = tonumber(c_stats.compaction_bytes_read),
        user_bytes_written = tonumber(c_stats.user_bytes_written),
        compaction_count = tonumber(c_stats.compaction_count),
        unflushed_key_count = tonumber(c_stats.unflushed_key_count),
        filter_resident_bytes = tonumber(c_stats.filter_resident_bytes),
    }
end

-- Estimate the number of distinct keys in this column family
function ColumnFamily:estimate_cardinality()
    check_db(self._db)
    local estimate = ffi.new("uint64_t[1]")
    local result = lib.tidesdb_cf_estimate_cardinality(self._cf, estimate)
    check_result(result, "failed to estimate cardinality")
    return tonumber(estimate[0])
end

-- Describe the key range [key_a, key_b) for a query planner. sstables_overlapping is the
-- sorted runs a scan would merge, estimated_keys the live keys the range holds, and
-- keys_exact whether that figure was counted rather than estimated.
function ColumnFamily:range_stats(key_a, key_b)
    check_db(self._db)
    local out = ffi.new("tidesdb_range_stats_t")
    local result = lib.tidesdb_range_stats(self._db._db, self._cf, key_a, #key_a, key_b, #key_b,
        out)
    check_result(result, "failed to get range stats")
    return {
        sstables_overlapping = tonumber(out.sstables_overlapping),
        estimated_keys = tonumber(out.estimated_keys),
        keys_exact = out.keys_exact ~= 0,
    }
end

tidesdb.ColumnFamily = ColumnFamily

-- Transaction class
local Transaction = {}
Transaction.__index = Transaction

function Transaction.new(txn_ptr, db)
    local self = setmetatable({}, Transaction)
    self._txn = txn_ptr
    self._db = db
    self._closed = false
    db._txns[self] = true
    return self
end

local function check_txn(txn)
    if txn._closed then
        error(TidesDBError.new("Transaction is closed"))
    end
end

-- Write a key-value pair. ttl is how long the entry lives, in seconds from now; nil, zero
-- or a negative value never expires.
function Transaction:put(cf, key, value, ttl)
    check_txn(self)
    local result = lib.tidesdb_txn_put(self._txn, cf._cf, key, #key, value, #value, ttl or 0)
    check_result(result, "failed to put key-value pair")
end

-- Read a key at the transaction snapshot, recording the read for conflict detection. Raises
-- TDB_ERR_NOT_FOUND when the key is absent, deleted or expired.
function Transaction:get(cf, key)
    check_txn(self)
    local value_ptr = ffi.new("uint8_t*[1]")
    local value_size = ffi.new("size_t[1]")
    local result = lib.tidesdb_txn_get(self._txn, cf._cf, key, #key, value_ptr, value_size)
    check_result(result, "failed to get value")
    return take_buffer(value_ptr[0], value_size[0])
end

-- Read a key without recording it for conflict detection, for existence probes such as
-- uniqueness checks that should not add to the read set
function Transaction:get_notrack(cf, key)
    check_txn(self)
    local value_ptr = ffi.new("uint8_t*[1]")
    local value_size = ffi.new("size_t[1]")
    local result = lib.tidesdb_txn_get_notrack(self._txn, cf._cf, key, #key, value_ptr, value_size)
    check_result(result, "failed to get value")
    return take_buffer(value_ptr[0], value_size[0])
end

-- Whether a key exists at the transaction snapshot, without recording the read
function Transaction:contains(cf, key)
    check_txn(self)
    local result = lib.tidesdb_txn_contains(self._txn, cf._cf, key, #key)
    if result == tidesdb.TDB_ERR_NOT_FOUND then
        return false
    end
    check_result(result, "failed to check key")
    return true
end

-- A key's expiry as an absolute Unix timestamp in seconds, or -1 when it never expires.
-- Raises TDB_ERR_NOT_FOUND for a key that is absent, deleted or expired.
function Transaction:get_ttl(cf, key)
    check_txn(self)
    local ttl = ffi.new("time_t[1]")
    local result = lib.tidesdb_txn_get_ttl(self._txn, cf._cf, key, #key, ttl)
    check_result(result, "failed to get ttl")
    return tonumber(ttl[0])
end

-- Sequences are 64-bit unsigned, beyond what a Lua number holds exactly, so they travel as
-- uint64_t cdata. A plain number is accepted where one is passed in.
local function to_seq(seq)
    if type(seq) == "number" then
        if seq < 0 or seq ~= math.floor(seq) then
            error(TidesDBError.new("a sequence is a non-negative integer",
                tidesdb.TDB_ERR_INVALID_ARGS))
        end
    end
    return ffi.cast("uint64_t", seq)
end

-- Read the newest committed version of a key instead of the snapshot's, for a caller that
-- holds its own lock on the key. The transaction's own write is returned as in get. Returns
-- the value, or nil when the key is absent, and the sequence to pass to set_write_base as
-- uint64_t cdata, which is returned for an absent key too. Below SNAPSHOT isolation this is
-- get with a sequence of 0.
function Transaction:get_latest(cf, key)
    check_txn(self)
    local value_ptr = ffi.new("uint8_t*[1]")
    local value_size = ffi.new("size_t[1]")
    local seq = ffi.new("uint64_t[1]")
    local result = lib.tidesdb_txn_get_latest(self._txn, cf._cf, key, #key, value_ptr,
        value_size, seq)
    if result == tidesdb.TDB_ERR_NOT_FOUND then
        return nil, seq[0]
    end
    check_result(result, "failed to get latest value")
    return take_buffer(value_ptr[0], value_size[0]), seq[0]
end

-- After writing a key from a get_latest read, check the write at commit against versions
-- committed after base instead of after the snapshot. Also valid for a key every writer
-- commits together with such a key, such as a row's index entries. The lowest base for a
-- key is kept, it is capped at the first get_latest of the key, and a rollback to a
-- savepoint drops the bases noted after it. A base above what has committed raises
-- TDB_ERR_INVALID_ARGS. Below SNAPSHOT isolation this does nothing.
function Transaction:set_write_base(cf, key, base)
    check_txn(self)
    local result = lib.tidesdb_txn_set_write_base(self._txn, cf._cf, key, #key, to_seq(base))
    check_result(result, "failed to set write base")
end

function Transaction:delete(cf, key)
    check_txn(self)
    local result = lib.tidesdb_txn_delete(self._txn, cf._cf, key, #key)
    check_result(result, "failed to delete key")
end

-- A tombstone the caller promises supersedes at most one put since the key's previous
-- single delete, so compaction can drop the two together. When in doubt, use delete.
function Transaction:single_delete(cf, key)
    check_txn(self)
    local result = lib.tidesdb_txn_single_delete(self._txn, cf._cf, key, #key)
    check_result(result, "failed to single delete key")
end

-- Delete every key in [lo, hi). A nil or empty hi runs to the end of the family. One entry
-- covers every key in the range, including keys written before it; a newer write inside the
-- range survives it. Each bound is at most MAX_RANGE_BOUND_SIZE bytes and lo must not be
-- empty.
function Transaction:delete_range(cf, lo, hi)
    check_txn(self)
    local hi_ptr, hi_len = nil, 0
    if hi ~= nil and #hi > 0 then
        hi_ptr = hi
        hi_len = #hi
    end
    local result = lib.tidesdb_txn_delete_range(self._txn, cf._cf, lo, #lo, hi_ptr, hi_len)
    check_result(result, "failed to delete range")
end

-- Delete every key that begins with prefix, which must not be empty
function Transaction:delete_prefix(cf, prefix)
    check_txn(self)
    local result = lib.tidesdb_txn_delete_prefix(self._txn, cf._cf, prefix, #prefix)
    check_result(result, "failed to delete prefix")
end

-- Commit. TDB_ERR_CONFLICT and a TDB_ERR_LOCKED raised behind a backup have both aborted the
-- transaction, so what is retried is the whole transaction.
function Transaction:commit()
    check_txn(self)
    local result = lib.tidesdb_txn_commit(self._txn)
    check_result(result, "failed to commit transaction")
end

function Transaction:rollback()
    check_txn(self)
    local result = lib.tidesdb_txn_rollback(self._txn)
    check_result(result, "failed to rollback transaction")
end

-- Discard the transaction's state, committed or not, and begin it again at a new isolation
-- level and a fresh snapshot. Iterators still open under it are detached.
function Transaction:reset(isolation)
    check_txn(self)
    check_isolation(isolation, "failed to reset transaction")
    local result = lib.tidesdb_txn_reset(self._txn, isolation)
    check_result(result, "failed to reset transaction")
end

-- Bound how long this transaction may stay active, in seconds from this call, overriding
-- the database's txn_timeout_seconds. nil, zero or a negative value clears the timeout. The
-- next operation after the deadline aborts the transaction and raises TDB_ERR_TXN_EXPIRED.
function Transaction:set_timeout(seconds)
    check_txn(self)
    local result = lib.tidesdb_txn_set_timeout(self._txn, seconds or 0)
    check_result(result, "failed to set transaction timeout")
end

-- Ask for the transaction to be aborted. Its next operation, commit included, aborts it and
-- raises TDB_ERR_TXN_ABORTED. A prepared or already resolved transaction is not affected.
function Transaction:request_abort()
    check_txn(self)
    lib.tidesdb_txn_request_abort(self._txn)
end

-- The sequence ceiling the transaction's reads filter at, as uint64_t cdata. UINT64_MAX at
-- READ_UNCOMMITTED, the current sequence at READ_COMMITTED, and the sequence frozen at
-- begin for REPEATABLE_READ and stronger.
function Transaction:read_snapshot()
    check_txn(self)
    return lib.tidesdb_txn_read_snapshot(self._txn)
end

-- The lifecycle state, one of tidesdb.TxnState
function Transaction:state()
    check_txn(self)
    local state = ffi.new("tidesdb_txn_state_t[1]")
    local result = lib.tidesdb_txn_state(self._txn, state)
    check_result(result, "failed to get transaction state")
    return tonumber(state[0])
end

-- Two-phase commit, phase one. Runs the commit's conflict checks and durably logs the write
-- batch under xid, leaving the writes invisible until commit_prepared or rollback_prepared.
-- Like commit, a TDB_ERR_CONFLICT or a TDB_ERR_LOCKED behind a backup aborts the transaction.
function Transaction:prepare(xid)
    check_txn(self)
    local result = lib.tidesdb_txn_prepare(self._txn, xid, #xid)
    check_result(result, "failed to prepare transaction")
end

-- Two-phase commit, phase two. A TDB_ERR_LOCKED behind a backup or a transient I/O failure
-- leaves the transaction prepared, so the call can be made again.
function Transaction:commit_prepared()
    check_txn(self)
    local result = lib.tidesdb_txn_commit_prepared(self._txn)
    check_result(result, "failed to commit prepared transaction")
end

function Transaction:rollback_prepared()
    check_txn(self)
    local result = lib.tidesdb_txn_rollback_prepared(self._txn)
    check_result(result, "failed to rollback prepared transaction")
end

function Transaction:savepoint(name)
    check_txn(self)
    local result = lib.tidesdb_txn_savepoint(self._txn, name)
    check_result(result, "failed to create savepoint")
end

function Transaction:rollback_to_savepoint(name)
    check_txn(self)
    local result = lib.tidesdb_txn_rollback_to_savepoint(self._txn, name)
    check_result(result, "failed to rollback to savepoint")
end

function Transaction:release_savepoint(name)
    check_txn(self)
    local result = lib.tidesdb_txn_release_savepoint(self._txn, name)
    check_result(result, "failed to release savepoint")
end

function Transaction:new_iterator(cf)
    check_txn(self)
    local iter_ptr = ffi.new("tidesdb_iter_t*[1]")
    local result = lib.tidesdb_iter_new(self._txn, cf._cf, iter_ptr)
    check_result(result, "failed to create iterator")
    return Iterator.new(iter_ptr[0], self._db)
end

-- An iterator that opens only the sstables whose key range meets [lower, upper], which
-- makes a narrow scan of a large family cost what the band costs. The range is a promise
-- rather than a fence. Results are defined only inside it, so seek inside it and stop at
-- upper yourself; outside it a key that exists may read as absent.
function Transaction:new_range_iterator(cf, lower, upper)
    check_txn(self)
    local iter_ptr = ffi.new("tidesdb_iter_t*[1]")
    local result = lib.tidesdb_iter_new_range(self._txn, cf._cf, lower, #lower, upper, #upper,
        iter_ptr)
    check_result(result, "failed to create range iterator")
    return Iterator.new(iter_ptr[0], self._db)
end

-- Free the transaction, rolling it back if it is still open. Iterators still open under it
-- are detached by the library and only freeing them is left.
function Transaction:close()
    if not self._closed and self._txn ~= nil then
        lib.tidesdb_txn_free(self._txn)
        self._closed = true
        self._db._txns[self] = nil
    end
end

function Transaction:free()
    self:close()
end

tidesdb.Transaction = Transaction

-- A committed transaction synchronously invokes the column family's commit hook
-- (a LuaJIT FFI callback) from inside tidesdb_txn_commit and
-- tidesdb_txn_commit_prepared. LuaJIT cannot run an FFI callback that is reached
-- from JIT-compiled code -- once the commit trace is hot it aborts with
-- "PANIC: bad callback". Force both commit paths to stay interpreted so the hook
-- is always invoked from the interpreter. Guarded so the module still loads under
-- a plain (non-JIT) Lua interpreter.
do
    local ok, jit = pcall(require, "jit")
    if ok and jit and jit.off then
        jit.off(Transaction.commit)
        jit.off(Transaction.commit_prepared)
    end
end

-- Snapshot class. A snapshot names the database as it stood when it was taken and holds
-- the reclamation floor there while it lives, which costs what a long running transaction
-- costs. Every transaction begun at it must be freed before it is released.
local Snapshot = {}
Snapshot.__index = Snapshot

function Snapshot.new(snapshot_ptr, db)
    local self = setmetatable({}, Snapshot)
    self._snapshot = snapshot_ptr
    self._db = db
    self._released = false
    db._snapshots[self] = true
    return self
end

-- The sequence the snapshot reads at, as uint64_t cdata
function Snapshot:seq()
    if self._released then
        error(TidesDBError.new("Snapshot is released"))
    end
    return lib.tidesdb_snapshot_seq(self._snapshot)
end

function Snapshot:release()
    if not self._released and self._snapshot ~= nil then
        lib.tidesdb_snapshot_release(self._snapshot)
        self._released = true
        self._db._snapshots[self] = nil
    end
end

function Snapshot:free()
    self:release()
end

tidesdb.Snapshot = Snapshot

-- TidesDB class
local TidesDB = {}
TidesDB.__index = TidesDB

-- Open a database. Fields the config table leaves nil take the library's defaults. The
-- directory is created if it does not exist, but its parent must.
function TidesDB.new(config)
    local self = setmetatable({}, TidesDB)
    self._db = nil
    self._closed = false
    self._txns = {}
    self._iters = {}
    self._snapshots = {}
    self._hooks = {}

    local path = config.db_path
    if type(path) ~= "string" or path == "" then
        error(TidesDBError.new("db_path is required", tidesdb.TDB_ERR_INVALID_ARGS))
    end
    self._path = path

    local c_config = lib.tidesdb_default_config()
    fields_to_c(config, db_config_fields, c_config)
    -- the library copies the path during open, so the buffer only has to outlive the call
    local path_buf = ffi.new("char[?]", #path + 1, path)
    c_config.db_path = path_buf

    local db_ptr = ffi.new("tidesdb_t*[1]")
    local result = lib.tidesdb_open(c_config, db_ptr)
    check_result(result, "failed to open database")

    self._db = db_ptr[0]
    return self
end

function TidesDB.open(path, options)
    local config = {}
    for k, v in pairs(options or {}) do
        config[k] = v
    end
    config.db_path = path
    return TidesDB.new(config)
end

-- Close the database. Every iterator, transaction and snapshot still open on it is freed
-- first, in that order, since the library requires them gone before it closes.
function TidesDB:close()
    if not self._closed and self._db ~= nil then
        for iter in pairs(self._iters) do
            iter:close()
        end
        for txn in pairs(self._txns) do
            txn:close()
        end
        for snapshot in pairs(self._snapshots) do
            snapshot:release()
        end
        local db_ptr = self._db
        self._db = nil
        self._closed = true
        local result = lib.tidesdb_close(db_ptr)
        -- hooks are released only once nothing can invoke them
        for _, hook in ipairs(self._hooks) do
            hook:free()
        end
        self._hooks = {}
        check_result(result, "failed to close database")
    end
end

function TidesDB:create_column_family(name, config)
    check_db(self)
    local c_config = cf_config_to_c(config)
    local result = lib.tidesdb_create_column_family(self._db, name, c_config)
    check_result(result, "failed to create column family")
end

-- Drop a column family, deleting its data. Every handle for it is invalid afterwards.
function TidesDB:drop_column_family(name)
    check_db(self)
    local result = lib.tidesdb_drop_column_family(self._db, name)
    check_result(result, "failed to drop column family")
end

function TidesDB:rename_column_family(old_name, new_name)
    check_db(self)
    local result = lib.tidesdb_rename_column_family(self._db, old_name, new_name)
    check_result(result, "failed to rename column family")
end

-- Clone a column family to a new name. The clone is a point-in-time copy that carries
-- everything written to the source before the call.
function TidesDB:clone_column_family(source_name, dest_name)
    check_db(self)
    local result = lib.tidesdb_clone_column_family(self._db, source_name, dest_name)
    check_result(result, "failed to clone column family")
end

function TidesDB:get_column_family(name)
    check_db(self)
    local cf_ptr = lib.tidesdb_get_column_family(self._db, name)
    if cf_ptr == nil then
        error(TidesDBError.new("Column family not found: " .. name, tidesdb.TDB_ERR_NOT_FOUND))
    end
    return ColumnFamily.new(self, cf_ptr, name)
end

function TidesDB:list_column_families()
    check_db(self)
    local names_ptr = ffi.new("char**[1]")
    local count = ffi.new("int[1]")

    local result = lib.tidesdb_list_column_families(self._db, names_ptr, count)
    check_result(result, "failed to list column families")

    if count[0] == 0 then
        return {}
    end

    -- Both the array and each name are allocated by the library, so release them through
    -- tidesdb_free rather than the C runtime's free, which on Windows may be another heap.
    local names = {}
    for i = 0, count[0] - 1 do
        local str_ptr = names_ptr[0][i]
        if str_ptr ~= nil then
            table.insert(names, ffi.string(str_ptr))
            lib.tidesdb_free(str_ptr)
        end
    end
    lib.tidesdb_free(names_ptr[0])

    return names
end

function TidesDB:begin_txn()
    check_db(self)
    local txn_ptr = ffi.new("tidesdb_txn_t*[1]")
    local result = lib.tidesdb_txn_begin(self._db, txn_ptr)
    check_result(result, "failed to begin transaction")
    return Transaction.new(txn_ptr[0], self)
end

function TidesDB:begin_txn_with_isolation(isolation)
    check_db(self)
    check_isolation(isolation, "failed to begin transaction with isolation")
    local txn_ptr = ffi.new("tidesdb_txn_t*[1]")
    local result = lib.tidesdb_txn_begin_with_isolation(self._db, isolation, txn_ptr)
    check_result(result, "failed to begin transaction with isolation")
    return Transaction.new(txn_ptr[0], self)
end

-- Begin a transaction at the column family's default_isolation_level
function TidesDB:begin_txn_cf(cf)
    check_db(self)
    local txn_ptr = ffi.new("tidesdb_txn_t*[1]")
    local result = lib.tidesdb_txn_begin_cf(self._db, cf._cf, txn_ptr)
    check_result(result, "failed to begin transaction for column family")
    return Transaction.new(txn_ptr[0], self)
end

-- Take a snapshot of the database as it stands now
function TidesDB:snapshot()
    check_db(self)
    local snapshot_ptr = ffi.new("tidesdb_snapshot_t*[1]")
    local result = lib.tidesdb_snapshot_create(self._db, snapshot_ptr)
    check_result(result, "failed to create snapshot")
    return Snapshot.new(snapshot_ptr[0], self)
end

-- Begin a transaction whose reads resolve as of a snapshot. The snapshot must outlive it.
function TidesDB:begin_txn_at_snapshot(snapshot)
    check_db(self)
    if snapshot._released then
        error(TidesDBError.new("Snapshot is released"))
    end
    local txn_ptr = ffi.new("tidesdb_txn_t*[1]")
    local result = lib.tidesdb_txn_begin_at_snapshot(self._db, snapshot._snapshot, txn_ptr)
    check_result(result, "failed to begin transaction at snapshot")
    return Transaction.new(txn_ptr[0], self)
end

-- Begin a transaction reading as of a sequence, uint64_t cdata or a number. Raises
-- TDB_ERR_TOO_OLD once a collection has run below it; a sequence stays readable only while
-- an open transaction or a snapshot holds the floor under it.
function TidesDB:begin_txn_at_seq(seq)
    check_db(self)
    local txn_ptr = ffi.new("tidesdb_txn_t*[1]")
    local result = lib.tidesdb_txn_begin_at_seq(self._db, to_seq(seq), txn_ptr)
    check_result(result, "failed to begin transaction at sequence")
    return Transaction.new(txn_ptr[0], self)
end

-- The oldest sequence begin_txn_at_seq still accepts, as uint64_t cdata. It only rises.
function TidesDB:oldest_readable_seq()
    check_db(self)
    return lib.tidesdb_oldest_readable_seq(self._db)
end

-- List the transactions durably prepared before the last shutdown and never resolved, as
-- a list of {xid = string, txn = Transaction}, each txn in the PREPARED state for the
-- coordinator to finish with commit_prepared or rollback_prepared. The set is fixed when
-- the database opens, so resolve each entry once.
function TidesDB:recover_prepared()
    check_db(self)
    local count = ffi.new("int[1]")
    local result = lib.tidesdb_recover_prepared(self._db, nil, 0, count)
    check_result(result, "failed to count prepared transactions")
    local n = count[0]
    if n == 0 then
        return {}
    end
    local out = ffi.new("tidesdb_prepared_txn_t[?]", n)
    result = lib.tidesdb_recover_prepared(self._db, out, n, count)
    check_result(result, "failed to recover prepared transactions")
    local prepared = {}
    for i = 0, count[0] - 1 do
        table.insert(prepared, {
            xid = ffi.string(out[i].xid, out[i].xid_size),
            txn = Transaction.new(out[i].txn, self),
        })
    end
    return prepared
end

-- The memtable is shared by every column family, so flushing is a database operation.
-- Raises TDB_ERR_LOCKED if the flush queue had not drained when the bounded wait expired.
function TidesDB:flush_memtable()
    check_db(self)
    local result = lib.tidesdb_flush_memtable(self._db)
    check_result(result, "failed to flush memtable")
end

function TidesDB:is_flushing()
    check_db(self)
    return lib.tidesdb_is_flushing(self._db) ~= 0
end

function TidesDB:sync_wal()
    check_db(self)
    local result = lib.tidesdb_sync_wal(self._db)
    check_result(result, "failed to sync WAL")
end

-- Write a directly openable copy of the database into dir, which must be absent or empty
function TidesDB:backup(dir)
    check_db(self)
    local result = lib.tidesdb_backup(self._db, dir)
    check_result(result, "failed to create backup")
end

-- A durability barrier in the live database: flush the memtable, then force the value log,
-- the write-ahead log and the manifest to disk whatever the sync mode
function TidesDB:checkpoint()
    check_db(self)
    local result = lib.tidesdb_checkpoint(self._db)
    check_result(result, "failed to checkpoint")
end

-- Database statistics. global_seq and min_snapshot_seq are sequences and come back as
-- uint64_t cdata; every other figure is a number.
function TidesDB:get_db_stats()
    check_db(self)
    local c_stats = ffi.new("tidesdb_db_stats_t")
    local result = lib.tidesdb_get_db_stats(self._db, c_stats)
    check_result(result, "failed to get database stats")

    return {
        num_column_families = c_stats.num_column_families,
        immutable_memtable_count = c_stats.immutable_memtable_count,
        compaction_pending_count = c_stats.compaction_pending_count,
        total_sstable_count = c_stats.total_sstable_count,
        total_data_size_bytes = tonumber(c_stats.total_data_size_bytes),
        num_open_sstables = c_stats.num_open_sstables,
        global_seq = c_stats.global_seq,
        min_snapshot_seq = c_stats.min_snapshot_seq,
        active_txn_count = c_stats.active_txn_count,
        txn_memory_bytes = tonumber(c_stats.txn_memory_bytes),
        txn_commits = tonumber(c_stats.txn_commits),
        txn_conflicts = tonumber(c_stats.txn_conflicts),
        memtable_bytes = tonumber(c_stats.memtable_bytes),
        is_flushing = c_stats.is_flushing ~= 0,
        next_cf_index = tonumber(c_stats.next_cf_index),
        wal_generation = tonumber(c_stats.wal_generation),
        flush_count = tonumber(c_stats.flush_count),
        compaction_count = tonumber(c_stats.compaction_count),
        flush_bytes_written = tonumber(c_stats.flush_bytes_written),
        compaction_bytes_written = tonumber(c_stats.compaction_bytes_written),
        compaction_bytes_read = tonumber(c_stats.compaction_bytes_read),
        wal_bytes_written = tonumber(c_stats.wal_bytes_written),
        user_bytes_written = tonumber(c_stats.user_bytes_written),
        vlog_file_size = tonumber(c_stats.vlog_file_size),
        vlog_value_count = tonumber(c_stats.vlog_value_count),
        vlog_used_bytes = tonumber(c_stats.vlog_used_bytes),
        vlog_stored_bytes = tonumber(c_stats.vlog_stored_bytes),
        vlog_live_bytes = tonumber(c_stats.vlog_live_bytes),
        vlog_segment_count = tonumber(c_stats.vlog_segment_count),
        vlog_bytes_written = tonumber(c_stats.vlog_bytes_written),
        vlog_dead_bytes = tonumber(c_stats.vlog_dead_bytes),
        vlog_reclaim_calls = tonumber(c_stats.vlog_reclaim_calls),
        vlog_reclaim_passes = tonumber(c_stats.vlog_reclaim_passes),
        vlog_segments_retired = tonumber(c_stats.vlog_segments_retired),
        vlog_segments_drainable = tonumber(c_stats.vlog_segments_drainable),
        writes_throttled = tonumber(c_stats.writes_throttled),
        writes_blocked = tonumber(c_stats.writes_blocked),
        write_stall_us = tonumber(c_stats.write_stall_us),
        write_stall_ceiling_hits = tonumber(c_stats.write_stall_ceiling_hits),
    }
end

function TidesDB:get_cache_stats()
    check_db(self)
    local c_stats = ffi.new("tidesdb_cache_stats_t")
    local result = lib.tidesdb_get_cache_stats(self._db, c_stats)
    check_result(result, "failed to get cache stats")

    return {
        enabled = c_stats.enabled ~= 0,
        total_entries = tonumber(c_stats.total_entries),
        total_bytes = tonumber(c_stats.total_bytes),
        hits = tonumber(c_stats.hits),
        misses = tonumber(c_stats.misses),
        hit_rate = c_stats.hit_rate,
        num_partitions = tonumber(c_stats.num_partitions),
    }
end

-- Where writers have been made to wait since the database opened, keyed by the library's
-- short name for each reason. Each entry holds count, total_us and max_us.
function TidesDB:get_stall_stats()
    check_db(self)
    local c_stats = ffi.new("tidesdb_stall_stats_t")
    local result = lib.tidesdb_get_stall_stats(self._db, c_stats)
    check_result(result, "failed to get stall stats")

    local stats = {}
    for reason = 0, lib.TDB_STALL_COUNT - 1 do
        local stat = c_stats.reasons[reason]
        stats[tidesdb.stall_reason_name(reason)] = {
            count = tonumber(stat.count),
            total_us = tonumber(stat.total_us),
            max_us = tonumber(stat.max_us),
        }
    end
    return stats
end

-- What each class of file asked of the device since the database opened, keyed by the
-- library's short name for each class. Each entry holds ops, bytes, total_us and max_us.
function TidesDB:get_io_stats()
    check_db(self)
    local c_stats = ffi.new("tidesdb_io_stats_t")
    local result = lib.tidesdb_get_io_stats(self._db, c_stats)
    check_result(result, "failed to get io stats")

    local stats = {}
    for class = 0, lib.TDB_IO_COUNT - 1 do
        local stat = c_stats.classes[class]
        stats[tidesdb.io_class_name(class)] = {
            ops = tonumber(stat.ops),
            bytes = tonumber(stat.bytes),
            total_us = tonumber(stat.total_us),
            max_us = tonumber(stat.max_us),
        }
    end
    return stats
end

local function encoding_stats(db, fn, context)
    check_db(db)
    local out = ffi.new("tidesdb_encoding_stats_t[?]", tidesdb.MAX_ENCODING_CHAINS)
    local count = ffi.new("size_t[1]")
    local result = fn(db._db, out, tidesdb.MAX_ENCODING_CHAINS, count)
    check_result(result, context)

    local stats = {}
    for i = 0, tonumber(count[0]) - 1 do
        local e = out[i]
        local stored = tonumber(e.stored_bytes)
        local logical = tonumber(e.logical_bytes)
        table.insert(stats, {
            ids = list_from_c(e.ids, e.id_count),
            logical_bytes = logical,
            stored_bytes = stored,
            item_count = tonumber(e.item_count),
            ratio = stored > 0 and logical / stored or 0,
        })
    end
    return stats
end

-- What each encoding chain achieved on the key logs, one entry per chain the live sstables
-- were written with. ids lists the CompressionAlgorithm ids in the order applied and is
-- empty for data stored verbatim; ratio is logical_bytes over stored_bytes.
function TidesDB:get_klog_encoding_stats()
    return encoding_stats(self, lib.tidesdb_get_klog_encoding_stats,
        "failed to get klog encoding stats")
end

-- The same for the values separated into the value log
function TidesDB:get_vlog_encoding_stats()
    return encoding_stats(self, lib.tidesdb_get_vlog_encoding_stats,
        "failed to get vlog encoding stats")
end

tidesdb.TidesDB = TidesDB

-- Version
tidesdb._VERSION = "0.8.0"

return tidesdb
