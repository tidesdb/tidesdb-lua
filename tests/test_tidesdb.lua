--[[
TidesDB Lua Bindings Tests

Copyright (C) TidesDB
Licensed under the Mozilla Public License, v. 2.0

Run from the repository root with the library these bindings target on the loader's path,
or named exactly by TIDESDB_LIB:

    LUA_PATH="./src/?.lua;;" luajit tests/test_tidesdb.lua [test_name ...]

Every database is created under TIDESDB_TEST_DIR, else under TMPDIR, else under ./test_data,
in a directory of its own that is removed when the run ends. Naming tests on the command line
runs only those.
]]

local ffi = require("ffi")
local tidesdb = require("tidesdb")

-- Test utilities
local function assert_eq(a, b, msg)
    if a ~= b then
        error(string.format("%s: expected %s, got %s", msg or "assertion failed", tostring(b), tostring(a)))
    end
end

local function assert_true(cond, msg)
    if not cond then
        error(msg or "assertion failed: expected true")
    end
end

local function assert_error(fn, msg)
    local ok, err = pcall(fn)
    if ok then
        error(msg or "expected error but none was raised")
    end
    return err
end

-- Assert that fn raises a TidesDBError carrying the given code
local function assert_code(fn, code, msg)
    local err = assert_error(fn, (msg or "call") .. " should raise code " .. code)
    assert_true(type(err) == "table" and err.code ~= nil,
        (msg or "call") .. " should raise a TidesDBError, got " .. tostring(err))
    assert_eq(err.code, code, msg or "error code")
    return err
end

local test_root
do
    local base = os.getenv("TIDESDB_TEST_DIR")
    if base == nil or base == "" then
        base = os.getenv("TMPDIR")
    end
    if base == nil or base == "" then
        base = "./test_data"
    end
    test_root = base .. "/tidesdb_lua_tests"
end

-- os.execute runs cmd.exe on Windows and sh everywhere else
local is_windows = package.config:sub(1, 1) == "\\"

local function shell_quote(s)
    if is_windows then
        return '"' .. s:gsub("/", "\\") .. '"'
    end
    return "'" .. s:gsub("'", "'\\''") .. "'"
end

local function cleanup_db(path)
    if is_windows then
        os.execute("if exist " .. shell_quote(path) .. " rmdir /s /q " .. shell_quote(path))
    else
        os.execute("rm -rf " .. shell_quote(path))
    end
end

local function make_dir(path)
    if is_windows then
        os.execute("mkdir " .. shell_quote(path))
    else
        os.execute("mkdir -p " .. shell_quote(path))
    end
end

local function nap()
    if not is_windows then
        os.execute("sleep 0.1")
    end
end

-- A fresh path under the test root for a database; nothing exists there yet
local function db_path(name)
    local path = test_root .. "/" .. name
    cleanup_db(path)
    return path
end

local function open_db(name, options)
    options = options or {}
    if options.log_level == nil then
        options.log_level = tidesdb.LogLevel.LOG_WARN
    end
    return tidesdb.TidesDB.open(db_path(name), options)
end

local function sleep(seconds)
    local deadline = os.time() + seconds
    while os.time() < deadline do
        nap()
    end
end

-- Calls fn until it stops reporting TDB_ERR_LOCKED, which compaction, rename, clone and a
-- runtime config update return while a background compaction holds the family
local function retry_locked(fn)
    local deadline = os.time() + 10
    while true do
        local ok, err = pcall(fn)
        if ok then
            return
        end
        if type(err) ~= "table" or not err.is_locked or not err:is_locked() or os.time() >= deadline then
            error(err, 0)
        end
        nap()
    end
end

local function wait_for_flush(db)
    local deadline = os.time() + 10
    while db:is_flushing() and os.time() < deadline do
        nap()
    end
end

local function put_one(db, cf, key, value)
    local txn = db:begin_txn()
    txn:put(cf, key, value)
    txn:commit()
    txn:free()
end

-- Expected struct layout of tidesdb/db.h on a 64-bit target, as tests/struct_layout.c prints
-- it. LP64 and LLP64 agree here, since the structs use no long.
local expected_layout = {
    tidesdb_commit_op_t = {
        sizeof = 48,
        key = 0,
        key_size = 8,
        value = 16,
        value_size = 24,
        ttl = 32,
        is_delete = 40,
    },
    tidesdb_column_family_config_t = {
        sizeof = 224,
        name = 0,
        level_size_ratio = 128,
        min_levels = 136,
        dividing_level_offset = 140,
        keep_values_inline = 144,
        btree_klog_block_size = 152,
        encoding_pipeline = 160,
        encoding_count = 168,
        enable_bloom_filter = 172,
        bloom_fpr = 176,
        default_isolation_level = 184,
        l1_file_count_trigger = 188,
        tombstone_density_trigger = 192,
        tombstone_density_min_entries = 200,
        commit_hook_fn = 208,
        commit_hook_ctx = 216,
    },
    tidesdb_config_t = {
        sizeof = 120,
        db_path = 0,
        num_flush_threads = 8,
        num_compaction_threads = 12,
        log_level = 16,
        block_cache_size = 24,
        max_open_sstables = 32,
        log_to_file = 40,
        log_truncation_at = 48,
        memtable_write_buffer_size = 56,
        memtable_skip_list_max_level = 64,
        memtable_skip_list_probability = 68,
        memtable_sync_mode = 72,
        memtable_sync_interval_us = 80,
        value_separation_threshold = 88,
        vlog_segment_size = 96,
        memtable_l0_queue_stall_threshold = 104,
        memtable_idle_flush_seconds = 108,
        txn_timeout_seconds = 112,
    },
    tidesdb_cf_stats_t = {
        sizeof = 616,
        num_levels = 0,
        config = 8,
        level_sizes = 232,
        level_num_sstables = 296,
        level_key_counts = 328,
        level_tombstone_counts = 392,
        total_keys = 456,
        total_data_size = 464,
        avg_key_size = 472,
        avg_value_size = 480,
        read_amp = 488,
        btree_total_nodes = 496,
        btree_max_height = 504,
        btree_avg_height = 512,
        total_tombstones = 520,
        tombstone_ratio = 528,
        max_sst_density = 536,
        max_sst_density_level = 544,
        wal_bytes_written = 552,
        flush_bytes_written = 560,
        compaction_bytes_written = 568,
        compaction_bytes_read = 576,
        user_bytes_written = 584,
        compaction_count = 592,
        unflushed_key_count = 600,
        filter_resident_bytes = 608,
    },
    tidesdb_cache_stats_t = {
        sizeof = 56,
        enabled = 0,
        total_entries = 8,
        total_bytes = 16,
        hits = 24,
        misses = 32,
        hit_rate = 40,
        num_partitions = 48,
    },
    tidesdb_encoding_stats_t = {
        sizeof = 40,
        ids = 0,
        id_count = 8,
        logical_bytes = 16,
        stored_bytes = 24,
        item_count = 32,
    },
    tidesdb_db_stats_t = {
        sizeof = 288,
        num_column_families = 0,
        immutable_memtable_count = 4,
        compaction_pending_count = 8,
        total_sstable_count = 12,
        total_data_size_bytes = 16,
        num_open_sstables = 24,
        global_seq = 32,
        min_snapshot_seq = 40,
        active_txn_count = 48,
        txn_memory_bytes = 56,
        txn_commits = 64,
        txn_conflicts = 72,
        memtable_bytes = 80,
        is_flushing = 88,
        next_cf_index = 92,
        wal_generation = 96,
        flush_count = 104,
        compaction_count = 112,
        flush_bytes_written = 120,
        compaction_bytes_written = 128,
        compaction_bytes_read = 136,
        wal_bytes_written = 144,
        user_bytes_written = 152,
        vlog_file_size = 160,
        vlog_value_count = 168,
        vlog_used_bytes = 176,
        vlog_stored_bytes = 184,
        vlog_live_bytes = 192,
        vlog_segment_count = 200,
        vlog_bytes_written = 208,
        vlog_dead_bytes = 216,
        vlog_reclaim_calls = 224,
        vlog_reclaim_passes = 232,
        vlog_segments_retired = 240,
        vlog_segments_drainable = 248,
        writes_throttled = 256,
        writes_blocked = 264,
        write_stall_us = 272,
        write_stall_ceiling_hits = 280,
    },
    tidesdb_prepared_txn_t = {
        sizeof = 24,
        txn = 0,
        xid = 8,
        xid_size = 16,
    },
    tidesdb_stall_stat_t = {
        sizeof = 24,
        count = 0,
        total_us = 8,
        max_us = 16,
    },
    tidesdb_stall_stats_t = {
        sizeof = 120,
        reasons = 0,
    },
    tidesdb_io_stat_t = {
        sizeof = 32,
        ops = 0,
        bytes = 8,
        total_us = 16,
        max_us = 24,
    },
    tidesdb_io_stats_t = {
        sizeof = 96,
        classes = 0,
    },
    tidesdb_range_stats_t = {
        sizeof = 24,
        sstables_overlapping = 0,
        estimated_keys = 8,
        keys_exact = 16,
    },
    time_t = {
        sizeof = 8,
    },
}

-- Test cases
local tests = {}

function tests.test_struct_layout()
    -- The FFI fills these structs in place, so every size and offset must match the C
    -- compiler's. TIDESDB_LAYOUT_FILE names the output of tests/struct_layout.c built on this
    -- machine; without it the table above is checked, which holds for 64-bit targets.
    local layout = nil
    local layout_file = os.getenv("TIDESDB_LAYOUT_FILE")
    if layout_file and layout_file ~= "" then
        layout = {}
        local fh = assert(io.open(layout_file, "r"))
        for line in fh:lines() do
            local struct, field, value = line:match("^(%S+) (%S+) (%d+)$")
            if struct then
                layout[struct] = layout[struct] or {}
                layout[struct][field] = tonumber(value)
            end
        end
        fh:close()
    elseif ffi.abi("64bit") then
        layout = expected_layout
    end
    assert_true(layout ~= nil, "no layout to compare against on a 32-bit target, set TIDESDB_LAYOUT_FILE")

    local checked = 0
    for struct, fields in pairs(layout) do
        for field, value in pairs(fields) do
            if field == "sizeof" then
                assert_eq(ffi.sizeof(struct), value, "sizeof " .. struct)
            else
                assert_eq(ffi.offsetof(struct, field), value, "offsetof " .. struct .. "." .. field)
            end
            checked = checked + 1
        end
    end
    assert_true(checked > 100, "layout table should cover every struct field")
    print("PASS: test_struct_layout")
end

function tests.test_library_loaded()
    -- The loader refuses a library without the calls TidesDB 10.3.0 added, so the one bound
    -- here is new enough. Where the process maps are readable, also check it is the exact
    -- file TIDESDB_LIB names rather than a stale install on the search path.
    assert_eq(tidesdb.TIDESDB_VERSION, "10.3.0", "bound TidesDB release")
    assert_true(tidesdb._VERSION ~= nil, "binding version")
    local wanted = os.getenv("TIDESDB_LIB")
    local maps = io.open("/proc/self/maps", "r")
    if wanted and wanted ~= "" and maps then
        local real = io.popen("readlink -f " .. shell_quote(wanted)):read("*l")
        local text = maps:read("*a")
        maps:close()
        assert_true(text:find(real, 1, true) ~= nil, "process should map " .. tostring(real))
        for path in text:gmatch("(%S*libtidesdb[^%s]*)") do
            assert_eq(path, real, "every mapped libtidesdb")
        end
    elseif maps then
        maps:close()
    end
    print("PASS: test_library_loaded")
end

function tests.test_error_codes()
    local codes = {
        TDB_SUCCESS = 0,
        TDB_ERR_MEMORY = -1,
        TDB_ERR_INVALID_ARGS = -2,
        TDB_ERR_NOT_FOUND = -3,
        TDB_ERR_IO = -4,
        TDB_ERR_CORRUPTION = -5,
        TDB_ERR_EXISTS = -6,
        TDB_ERR_CONFLICT = -7,
        TDB_ERR_TOO_LARGE = -8,
        TDB_ERR_MEMORY_LIMIT = -9,
        TDB_ERR_INVALID_DB = -10,
        TDB_ERR_UNKNOWN = -11,
        TDB_ERR_LOCKED = -12,
        TDB_ERR_READONLY = -13,
        TDB_ERR_TXN_EXPIRED = -14,
        TDB_ERR_NO_SPACE = -15,
        TDB_ERR_TXN_ABORTED = -16,
        TDB_ERR_TOO_OLD = -17,
        TDB_ERR_ROOT_EXECUTION = -18,
    }
    local unknown = tidesdb.strerror(-11)
    for name, code in pairs(codes) do
        assert_eq(tidesdb[name], code, name)
        local text = tidesdb.strerror(code)
        assert_true(type(text) == "string" and text ~= "", name .. " should have a description")
        if code ~= tidesdb.TDB_ERR_UNKNOWN then
            assert_true(text ~= unknown, name .. " should be described by the library, got " .. text)
        end
    end
    -- removed v9 codes are gone, and their values now mean something else
    assert_eq(tidesdb.TDB_ERR_BUSY, nil, "TDB_ERR_BUSY removed")
    assert_eq(tidesdb.TDB_ERR_PRECONDITION, nil, "TDB_ERR_PRECONDITION removed")
    assert_eq(tidesdb.strerror(-19), unknown, "an unrecognised code describes itself as unknown")

    local err = tidesdb.TidesDBError.from_code(tidesdb.TDB_ERR_LOCKED, "ctx")
    assert_eq(err.code, -12, "error code preserved")
    assert_true(err.message:find("ctx", 1, true) == 1, "context leads the message")
    assert_true(err.message:find(tidesdb.strerror(-12), 1, true) ~= nil, "library message used")
    assert_true(err:is_locked(), "is_locked")
    assert_true(not err:is_conflict(), "not is_conflict")
    assert_true(tidesdb.TidesDBError.from_code(-3):is_not_found(), "is_not_found")
    assert_true(tidesdb.TidesDBError.from_code(-7):is_conflict(), "is_conflict")
    assert_true(tostring(err):find("TidesDBError", 1, true) == 1, "tostring")
    print("PASS: test_error_codes")
end

function tests.test_enums()
    assert_eq(tidesdb.CompressionAlgorithm.NONE, 0, "NONE")
    assert_eq(tidesdb.CompressionAlgorithm.SNAPPY, 1, "SNAPPY")
    assert_eq(tidesdb.CompressionAlgorithm.LZ4, 2, "LZ4")
    assert_eq(tidesdb.CompressionAlgorithm.ZSTD, 3, "ZSTD")
    assert_eq(tidesdb.CompressionAlgorithm.LZ4_FAST, 4, "LZ4_FAST")
    assert_eq(tidesdb.LogLevel.LOG_NONE, 0, "LOG_NONE")
    assert_eq(tidesdb.LogLevel.LOG_TRACE, 1, "LOG_TRACE")
    assert_eq(tidesdb.LogLevel.LOG_INFO, 2, "LOG_INFO")
    assert_eq(tidesdb.LogLevel.LOG_WARN, 3, "LOG_WARN")
    assert_eq(tidesdb.LogLevel.LOG_ERROR, 4, "LOG_ERROR")
    assert_eq(tidesdb.SyncMode.SYNC_INTERVAL, 2, "SYNC_INTERVAL")
    assert_eq(tidesdb.IsolationLevel.SNAPSHOT, 3, "SNAPSHOT")
    assert_eq(tidesdb.TxnState.ABORTED, 3, "ABORTED")
    assert_eq(tidesdb.stall_reason_name(tidesdb.StallReason.WAL_APPEND), "wal_append", "stall name")
    assert_eq(tidesdb.stall_reason_name(tidesdb.StallReason.MANIFEST_COMMIT), "manifest_commit", "stall name")
    assert_eq(tidesdb.stall_reason_name(99), "unknown", "stall name outside the enum")
    assert_eq(tidesdb.io_class_name(tidesdb.IoClass.SSTABLE), "sstable", "io name")
    assert_eq(tidesdb.io_class_name(tidesdb.IoClass.VLOG), "vlog", "io name")
    assert_eq(tidesdb.io_class_name(99), "unknown", "io name outside the enum")
    assert_eq(tidesdb.Comparator, nil, "comparators removed")
    print("PASS: test_enums")
end

function tests.test_default_config()
    local cfg = tidesdb.default_config()
    assert_eq(cfg.db_path, "", "db_path")
    for _, field in ipairs({"num_flush_threads", "num_compaction_threads", "log_level",
            "block_cache_size", "max_open_sstables", "log_truncation_at",
            "memtable_write_buffer_size", "memtable_skip_list_max_level",
            "memtable_skip_list_probability", "memtable_sync_mode", "memtable_sync_interval_us",
            "value_separation_threshold", "vlog_segment_size",
            "memtable_l0_queue_stall_threshold", "memtable_idle_flush_seconds",
            "txn_timeout_seconds"}) do
        assert_true(type(cfg[field]) == "number", field .. " should be a number")
    end
    assert_eq(cfg.log_to_file, false, "log_to_file")
    assert_true(cfg.num_flush_threads > 0, "num_flush_threads")
    for _, removed in ipairs({"max_memory_usage", "unified_memtable", "max_concurrent_flushes",
            "finish_compactions_on_close", "object_store"}) do
        assert_eq(cfg[removed], nil, removed .. " removed")
    end

    local cf = tidesdb.default_column_family_config()
    for _, field in ipairs({"level_size_ratio", "min_levels", "dividing_level_offset",
            "btree_klog_block_size", "bloom_fpr", "default_isolation_level",
            "l1_file_count_trigger", "tombstone_density_trigger",
            "tombstone_density_min_entries"}) do
        assert_true(type(cf[field]) == "number", field .. " should be a number")
    end
    assert_true(type(cf.enable_bloom_filter) == "boolean", "enable_bloom_filter")
    assert_true(type(cf.keep_values_inline) == "boolean", "keep_values_inline")
    assert_eq(#cf.encoding_pipeline, 0, "default pipeline stores data verbatim")
    for _, removed in ipairs({"write_buffer_size", "comparator_name", "sync_mode", "use_btree",
            "compression_algorithm", "klog_value_threshold", "object_lazy_compaction"}) do
        assert_eq(cf[removed], nil, removed .. " removed")
    end
    print("PASS: test_default_config")
end

function tests.test_open_close()
    local db = open_db("open_close")
    assert_true(db ~= nil, "database should be opened")
    db:close()
    db:close() -- closing twice is a no-op
    assert_error(function() db:begin_txn() end, "a closed database refuses calls")
    print("PASS: test_open_close")
end

function tests.test_open_config()
    -- every database level field reaches the library
    local db = tidesdb.TidesDB.new({
        db_path = db_path("open_config"),
        num_flush_threads = 1,
        num_compaction_threads = 1,
        log_level = tidesdb.LogLevel.LOG_ERROR,
        block_cache_size = 8 * 1024 * 1024,
        max_open_sstables = 128,
        log_to_file = true,
        log_truncation_at = 1024 * 1024,
        memtable_write_buffer_size = 4 * 1024 * 1024,
        memtable_skip_list_max_level = 16,
        memtable_skip_list_probability = 0.5,
        memtable_sync_mode = tidesdb.SyncMode.SYNC_INTERVAL,
        memtable_sync_interval_us = 50000,
        value_separation_threshold = 512,
        vlog_segment_size = 64 * 1024 * 1024,
        memtable_l0_queue_stall_threshold = 8,
        memtable_idle_flush_seconds = 0,
        txn_timeout_seconds = 30,
    })
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "k", "v")
    db:close()
    local fh = io.open(test_root .. "/open_config/LOG", "r")
    assert_true(fh ~= nil, "log_to_file should write LOG inside the database directory")
    fh:close()

    assert_code(function() tidesdb.TidesDB.new({}) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "db_path is required")
    print("PASS: test_open_config")
end

function tests.test_open_locked()
    local db = open_db("open_locked")
    assert_code(function()
        tidesdb.TidesDB.open(test_root .. "/open_locked", { log_level = tidesdb.LogLevel.LOG_NONE })
    end, tidesdb.TDB_ERR_LOCKED, "a second open of the same directory")
    db:close()
    print("PASS: test_open_locked")
end

function tests.test_column_family_operations()
    local db = open_db("cf")

    local cf_config = tidesdb.default_column_family_config()
    db:create_column_family("test_cf", cf_config)
    db:create_column_family("other_cf")

    local cf = db:get_column_family("test_cf")
    assert_eq(cf.name, "test_cf", "column family name")

    local cfs = db:list_column_families()
    table.sort(cfs)
    assert_eq(#cfs, 2, "two column families")
    assert_eq(cfs[1], "other_cf", "listed name")
    assert_eq(cfs[2], "test_cf", "listed name")

    assert_code(function() db:create_column_family("test_cf") end, tidesdb.TDB_ERR_EXISTS,
        "creating an existing name")
    assert_code(function() db:get_column_family("missing") end, tidesdb.TDB_ERR_NOT_FOUND,
        "getting a missing family")

    db:drop_column_family("test_cf")
    db:drop_column_family("other_cf")
    assert_eq(#db:list_column_families(), 0, "no column families after drops")
    assert_code(function() db:drop_column_family("test_cf") end, tidesdb.TDB_ERR_NOT_FOUND,
        "dropping a missing family")
    assert_eq(db.delete_column_family, nil, "delete_column_family removed")

    db:close()
    print("PASS: test_column_family_operations")
end

function tests.test_put_get_delete()
    local db = open_db("crud")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    txn:put(cf, "key1", "value1")
    txn:put(cf, "key2", "value2")
    txn:put(cf, "empty", "")
    txn:put(cf, "bin\0key", "bin\0value")
    txn:commit()
    txn:free()

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cf, "key1"), "value1", "get key1")
    assert_eq(read_txn:get(cf, "key2"), "value2", "get key2")
    assert_eq(read_txn:get(cf, "empty"), "", "an empty value is present")
    assert_eq(read_txn:get(cf, "bin\0key"), "bin\0value", "embedded zero bytes survive")
    read_txn:free()

    local del_txn = db:begin_txn()
    del_txn:delete(cf, "key1")
    del_txn:commit()
    del_txn:free()

    local verify_txn = db:begin_txn()
    local err = assert_code(function()
        verify_txn:get(cf, "key1")
    end, tidesdb.TDB_ERR_NOT_FOUND, "deleted key")
    assert_true(err:is_not_found(), "is_not_found")
    verify_txn:free()

    local bad = db:begin_txn()
    assert_code(function() bad:put(cf, "", "v") end, tidesdb.TDB_ERR_INVALID_ARGS, "empty key")
    bad:free()

    db:close()
    print("PASS: test_put_get_delete")
end

function tests.test_get_notrack_and_contains()
    local db = open_db("notrack")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "present", "v")

    local txn = db:begin_txn()
    assert_eq(txn:get_notrack(cf, "present"), "v", "get_notrack reads the value")
    assert_code(function() txn:get_notrack(cf, "absent") end, tidesdb.TDB_ERR_NOT_FOUND,
        "get_notrack of an absent key")
    assert_eq(txn:contains(cf, "present"), true, "contains a present key")
    assert_eq(txn:contains(cf, "absent"), false, "contains an absent key")
    txn:put(cf, "own", "w")
    assert_eq(txn:contains(cf, "own"), true, "contains sees its own write")
    txn:free()

    -- a REPEATABLE_READ commit validates what it read with get, but not what it probed
    local reader = db:begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
    assert_eq(reader:get_notrack(cf, "present"), "v", "probe")
    assert_eq(reader:contains(cf, "present"), true, "probe")
    put_one(db, cf, "present", "changed")
    reader:put(cf, "other", "x")
    reader:commit()
    reader:free()

    local tracked = db:begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
    assert_eq(tracked:get(cf, "present"), "changed", "tracked read")
    put_one(db, cf, "present", "again")
    tracked:put(cf, "other", "y")
    assert_code(function() tracked:commit() end, tidesdb.TDB_ERR_CONFLICT,
        "a tracked read that changed")
    tracked:free()

    db:close()
    print("PASS: test_get_notrack_and_contains")
end

function tests.test_transaction_rollback()
    local db = open_db("rollback")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    put_one(db, cf, "key1", "initial")

    local txn2 = db:begin_txn()
    txn2:put(cf, "key1", "modified")
    txn2:rollback()
    assert_eq(txn2:state(), tidesdb.TxnState.ABORTED, "rolled back state")
    txn2:free()

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cf, "key1"), "initial", "value should be unchanged after rollback")
    read_txn:free()

    db:close()
    print("PASS: test_transaction_rollback")
end

function tests.test_iterator()
    local db = open_db("iter")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    txn:put(cf, "a", "1")
    txn:put(cf, "b", "2")
    txn:put(cf, "c", "3")
    txn:commit()
    txn:free()

    local read_txn = db:begin_txn()
    local iter = read_txn:new_iterator(cf)
    assert_eq(iter:seek_to_first(), true, "positioned on the first entry")

    local keys = {}
    while iter:valid() do
        table.insert(keys, iter:key() .. "=" .. iter:value())
        iter:next()
    end
    assert_eq(table.concat(keys, ","), "a=1,b=2,c=3", "forward order")
    assert_eq(iter:next(), false, "stepping past the end leaves the iterator invalid")

    keys = {}
    iter:seek_to_last()
    while iter:valid() do
        table.insert(keys, iter:key())
        iter:prev()
    end
    assert_eq(table.concat(keys, ","), "c,b,a", "backward order")

    assert_eq(iter:seek("d"), false, "seek past the last key")
    assert_true(not iter:valid(), "invalid after seeking past the end")
    assert_code(function() iter:key() end, tidesdb.TDB_ERR_NOT_FOUND, "key when invalid")

    iter:free()
    assert_true(not iter:valid(), "a freed iterator is invalid")
    assert_error(function() iter:seek_to_first() end, "a freed iterator refuses calls")
    read_txn:free()

    db:close()
    print("PASS: test_iterator")
end

function tests.test_iterator_seek()
    local db = open_db("iter_seek")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    for i = 1, 5 do
        txn:put(cf, string.format("key:%04d", i), "val" .. i)
    end
    txn:commit()
    txn:free()

    local read_txn = db:begin_txn()
    local iter = read_txn:new_iterator(cf)

    iter:seek("key:0003")
    assert_true(iter:valid(), "iterator should be valid after seek")
    assert_eq(iter:key(), "key:0003", "seek should find exact key")

    iter:seek_for_prev("key:0004")
    assert_true(iter:valid(), "iterator should be valid after seek_for_prev")
    assert_eq(iter:key(), "key:0004", "seek_for_prev should find exact key")

    iter:seek("key:0002x")
    assert_eq(iter:key(), "key:0003", "seek should find next key >= target")

    iter:seek_for_prev("key:0002x")
    assert_eq(iter:key(), "key:0002", "seek_for_prev should find previous key <= target")

    iter:free()
    read_txn:free()

    db:close()
    print("PASS: test_iterator_seek")
end

function tests.test_iterator_key_value()
    local db = open_db("iter_kv")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    txn:put(cf, "alpha", "one")
    txn:put(cf, "beta", "two")
    txn:put(cf, "gamma", "three")
    txn:commit()
    txn:free()

    local read_txn = db:begin_txn()
    local iter = read_txn:new_iterator(cf)
    iter:seek_to_first()

    local count = 0
    local pairs_found = {}
    while iter:valid() do
        local k, v = iter:key_value()
        pairs_found[k] = v
        count = count + 1
        iter:next()
    end

    assert_eq(count, 3, "should iterate over 3 entries with key_value")
    assert_eq(pairs_found["alpha"], "one", "key_value should return correct pair for alpha")
    assert_eq(pairs_found["beta"], "two", "key_value should return correct pair for beta")
    assert_eq(pairs_found["gamma"], "three", "key_value should return correct pair for gamma")

    iter:free()
    read_txn:free()

    db:close()
    print("PASS: test_iterator_key_value")
end

function tests.test_range_iterator()
    local db = open_db("range_iter")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    -- spread the keys over several sstables so the range has some to leave out
    for batch = 0, 3 do
        local txn = db:begin_txn()
        for i = batch * 25, batch * 25 + 24 do
            txn:put(cf, string.format("k%03d", i), "v" .. i)
        end
        txn:commit()
        txn:free()
        db:flush_memtable()
    end
    wait_for_flush(db)

    local txn = db:begin_txn()
    local iter = txn:new_range_iterator(cf, "k030", "k039")
    iter:seek("k030")
    local keys = {}
    while iter:valid() do
        local key = iter:key()
        if key > "k039" then
            break
        end
        table.insert(keys, key)
        iter:next()
    end
    assert_eq(#keys, 10, "range iterator yields the band")
    assert_eq(keys[1], "k030", "first key of the band")
    assert_eq(keys[10], "k039", "last key of the band")
    iter:free()
    txn:free()

    db:close()
    print("PASS: test_range_iterator")
end

function tests.test_iterator_outlives_transaction()
    local db = open_db("iter_detach")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "k", "v")

    local txn = db:begin_txn()
    local iter = txn:new_iterator(cf)
    iter:seek_to_first()
    assert_true(iter:valid(), "positioned")
    txn:free()
    -- freeing the transaction detaches the iterator, which reads invalid and refuses calls
    assert_true(not iter:valid(), "a detached iterator is invalid")
    assert_code(function() iter:seek_to_first() end, tidesdb.TDB_ERR_INVALID_ARGS,
        "a detached iterator")
    iter:free()

    db:close()
    print("PASS: test_iterator_outlives_transaction")
end

function tests.test_close_frees_open_handles()
    local db = open_db("close_handles")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "k", "v")

    local txn = db:begin_txn()
    txn:put(cf, "pending", "x")
    local iter = txn:new_iterator(cf)
    iter:seek_to_first()
    local snapshot = db:snapshot()
    local at = db:begin_txn_at_snapshot(snapshot)

    -- nothing is freed by the caller; close frees the iterator, the transactions and the
    -- snapshot in the order the library needs
    db:close()
    assert_true(txn._closed and at._closed and iter._closed and snapshot._released,
        "close freed every open handle")
    assert_error(function() txn:get(cf, "k") end, "a transaction freed by close refuses calls")

    local reopened = tidesdb.TidesDB.open(test_root .. "/close_handles",
        { log_level = tidesdb.LogLevel.LOG_WARN })
    local rcf = reopened:get_column_family("c")
    local check = reopened:begin_txn()
    assert_eq(check:get(rcf, "k"), "v", "committed data survives")
    assert_eq(check:contains(rcf, "pending"), false, "an uncommitted write was rolled back")
    check:free()
    reopened:close()
    print("PASS: test_close_frees_open_handles")
end

function tests.test_savepoints()
    local db = open_db("savepoint")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    txn:put(cf, "key1", "value1")

    txn:savepoint("sp1")
    txn:put(cf, "key2", "value2")
    txn:rollback_to_savepoint("sp1")

    txn:savepoint("sp2")
    txn:release_savepoint("sp2")
    assert_code(function() txn:rollback_to_savepoint("sp2") end, tidesdb.TDB_ERR_NOT_FOUND,
        "a released savepoint")
    assert_code(function() txn:release_savepoint("never") end, tidesdb.TDB_ERR_NOT_FOUND,
        "an unknown savepoint")

    txn:put(cf, "key3", "value3")
    txn:commit()
    txn:free()

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cf, "key1"), "value1", "key1 should exist")
    assert_eq(read_txn:get(cf, "key3"), "value3", "key3 should exist")
    assert_code(function()
        read_txn:get(cf, "key2")
    end, tidesdb.TDB_ERR_NOT_FOUND, "key2 should not exist")
    read_txn:free()

    db:close()
    print("PASS: test_savepoints")
end

function tests.test_isolation_levels()
    local db = open_db("isolation")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    for name, level in pairs(tidesdb.IsolationLevel) do
        local txn = db:begin_txn_with_isolation(level)
        txn:put(cf, "key_" .. name, "value")
        txn:commit()
        txn:free()
    end
    assert_code(function() db:begin_txn_with_isolation(99) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "an isolation level above the enum")
    assert_code(function() db:begin_txn_with_isolation(-1) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "an isolation level below the enum")
    assert_code(function() db:begin_txn_with_isolation(nil) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "a missing isolation level")

    -- READ_COMMITTED sees a commit made after it began, REPEATABLE_READ does not
    local rc = db:begin_txn_with_isolation(tidesdb.IsolationLevel.READ_COMMITTED)
    local rr = db:begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
    put_one(db, cf, "later", "v")
    assert_eq(rc:get(cf, "later"), "v", "read committed sees the later commit")
    assert_code(function() rr:get(cf, "later") end, tidesdb.TDB_ERR_NOT_FOUND,
        "repeatable read keeps its snapshot")
    rc:free()
    rr:free()

    -- READ_UNCOMMITTED reads with no ceiling
    local ru = db:begin_txn_with_isolation(tidesdb.IsolationLevel.READ_UNCOMMITTED)
    assert_eq(ru:read_snapshot(), 0xffffffffffffffffULL, "read uncommitted ceiling is UINT64_MAX")
    ru:free()

    db:close()
    print("PASS: test_isolation_levels")
end

function tests.test_snapshot_conflict()
    local db = open_db("conflict")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "k", "0")

    local a = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    local b = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    a:put(cf, "k", "a")
    b:put(cf, "k", "b")
    a:commit()
    local err = assert_code(function() b:commit() end, tidesdb.TDB_ERR_CONFLICT,
        "first committer wins")
    assert_true(err:is_conflict(), "is_conflict")
    assert_eq(b:state(), tidesdb.TxnState.ABORTED, "a conflict aborts the transaction")
    a:free()
    b:free()

    assert_true(db:get_db_stats().txn_conflicts >= 1, "txn_conflicts counts the refusal")
    db:close()
    print("PASS: test_snapshot_conflict")
end

function tests.test_begin_txn_cf()
    local db = open_db("begin_cf")
    db:create_column_family("rr", { default_isolation_level = tidesdb.IsolationLevel.REPEATABLE_READ })
    db:create_column_family("rc", { default_isolation_level = tidesdb.IsolationLevel.READ_COMMITTED })
    local rr = db:get_column_family("rr")
    local rc = db:get_column_family("rc")

    local t_rr = db:begin_txn_cf(rr)
    local t_rc = db:begin_txn_cf(rc)
    put_one(db, rr, "k", "v")
    -- the REPEATABLE_READ default freezes the ceiling at begin, READ_COMMITTED re-reads it
    assert_true(t_rr:read_snapshot() < t_rc:read_snapshot(), "frozen ceiling stays behind")
    assert_code(function() t_rr:get(rr, "k") end, tidesdb.TDB_ERR_NOT_FOUND,
        "the family's default isolation applies")
    assert_eq(t_rc:get(rr, "k"), "v", "read committed sees the commit")
    t_rr:free()
    t_rc:free()

    db:close()
    print("PASS: test_begin_txn_cf")
end

function tests.test_stats()
    local db = open_db("stats")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    for i = 1, 100 do
        txn:put(cf, string.format("key%03d", i), "value" .. i)
    end
    txn:commit()
    txn:free()

    local before = cf:get_stats()
    assert_eq(before.name, "test_cf", "stats name")
    assert_eq(before.unflushed_key_count, 100, "keys still in the memtable")

    db:flush_memtable()
    wait_for_flush(db)

    local stats = cf:get_stats()
    assert_true(stats.num_levels >= 1, "num_levels should be >= 1 after a flush")
    assert_eq(#stats.level_sizes, stats.num_levels, "level_sizes length")
    assert_eq(#stats.level_num_sstables, stats.num_levels, "level_num_sstables length")
    assert_eq(#stats.level_key_counts, stats.num_levels, "level_key_counts length")
    assert_eq(#stats.level_tombstone_counts, stats.num_levels, "level_tombstone_counts length")
    assert_eq(stats.total_keys, 100, "total_keys")
    assert_true(stats.total_data_size > 0, "total_data_size")
    assert_true(stats.avg_key_size > 0, "avg_key_size")
    assert_true(stats.avg_value_size > 0, "avg_value_size")
    assert_true(stats.read_amp >= 1, "read_amp")
    assert_true(stats.btree_total_nodes > 0, "btree_total_nodes")
    assert_true(stats.btree_max_height >= 1, "btree_max_height")
    assert_true(stats.btree_avg_height > 0, "btree_avg_height")
    assert_true(stats.filter_resident_bytes >= 0, "filter_resident_bytes")
    assert_true(stats.config ~= nil, "stats carry the config")
    for _, removed in ipairs({"memtable_size", "hit_rate", "use_btree", "flush_count"}) do
        assert_eq(stats[removed], nil, removed .. " removed")
    end

    local cache_stats = db:get_cache_stats()
    assert_true(type(cache_stats.enabled) == "boolean", "enabled")
    assert_true(cache_stats.total_entries >= 0, "total_entries should be >= 0")
    assert_true(cache_stats.num_partitions > 0, "num_partitions")
    assert_true(cache_stats.hit_rate >= 0 and cache_stats.hit_rate <= 1, "hit_rate")

    db:close()
    print("PASS: test_stats")
end

function tests.test_get_db_stats()
    local db = open_db("db_stats")
    db:create_column_family("cf_a")
    db:create_column_family("cf_b")
    local cf_a = db:get_column_family("cf_a")
    local cf_b = db:get_column_family("cf_b")

    local txn = db:begin_txn()
    txn:put(cf_a, "key1", "value1")
    txn:put(cf_b, "key2", string.rep("x", 4096))
    txn:commit()
    txn:free()

    local open_txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
    local s = db:get_db_stats()
    assert_eq(s.num_column_families, 2, "num_column_families")
    assert_true(ffi.istype("uint64_t", s.global_seq), "global_seq is uint64_t cdata")
    assert_true(ffi.istype("uint64_t", s.min_snapshot_seq), "min_snapshot_seq is uint64_t cdata")
    assert_true(s.global_seq >= 1, "global_seq advanced")
    assert_eq(s.min_snapshot_seq, open_txn:read_snapshot(), "an open transaction holds the floor")
    assert_true(s.active_txn_count >= 1, "active_txn_count")
    assert_eq(s.txn_commits, 1, "txn_commits")
    assert_true(s.memtable_bytes > 0, "memtable_bytes")
    assert_true(type(s.is_flushing) == "boolean", "is_flushing")
    assert_true(s.next_cf_index >= 2, "next_cf_index")
    assert_true(s.user_bytes_written > 0, "user_bytes_written")
    assert_true(s.wal_bytes_written > 0, "wal_bytes_written")
    assert_true(s.vlog_value_count >= 1, "a value above the separation threshold is in the vlog")
    assert_true(s.vlog_file_size > 0, "vlog_file_size")
    for _, field in ipairs({"immutable_memtable_count", "compaction_pending_count",
            "total_sstable_count", "total_data_size_bytes", "num_open_sstables",
            "txn_memory_bytes", "wal_generation", "flush_count", "compaction_count",
            "flush_bytes_written", "compaction_bytes_written", "compaction_bytes_read",
            "vlog_used_bytes", "vlog_stored_bytes", "vlog_live_bytes", "vlog_segment_count",
            "vlog_bytes_written", "vlog_dead_bytes", "vlog_reclaim_calls", "vlog_reclaim_passes",
            "vlog_segments_retired", "vlog_segments_drainable", "writes_throttled",
            "writes_blocked", "write_stall_us", "write_stall_ceiling_hits"}) do
        assert_true(type(s[field]) == "number" and s[field] >= 0, field)
    end
    for _, removed in ipairs({"total_memory", "object_store_enabled", "replica_mode",
            "unified_memtable_enabled", "uwal_bytes_written"}) do
        assert_eq(s[removed], nil, removed .. " removed")
    end
    open_txn:free()

    db:close()
    print("PASS: test_get_db_stats")
end

function tests.test_stall_and_io_stats()
    local db = open_db("stall_io", { memtable_sync_mode = tidesdb.SyncMode.SYNC_FULL })
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    for i = 1, 20 do
        put_one(db, cf, "k" .. i, "v")
    end
    db:flush_memtable()
    wait_for_flush(db)

    local stalls = db:get_stall_stats()
    for _, name in ipairs({"wal_append", "rotate_lock", "rotate_work", "admission", "manifest_commit"}) do
        local stat = stalls[name]
        assert_true(stat ~= nil, "stall reason " .. name)
        assert_true(stat.count >= 0 and stat.total_us >= 0 and stat.max_us >= 0, name .. " figures")
    end
    assert_true(stalls.manifest_commit.count >= 1, "a flush commits the manifest")

    local io = db:get_io_stats()
    for _, name in ipairs({"sstable", "wal", "vlog"}) do
        local stat = io[name]
        assert_true(stat ~= nil, "io class " .. name)
        assert_true(stat.ops >= 0 and stat.bytes >= 0 and stat.total_us >= 0 and stat.max_us >= 0,
            name .. " figures")
    end
    assert_true(io.wal.ops >= 1 and io.wal.bytes > 0, "commits wrote the wal")
    assert_true(io.sstable.ops >= 1, "the flush wrote an sstable")

    db:close()
    print("PASS: test_stall_and_io_stats")
end

function tests.test_encoding_pipeline_and_stats()
    local db = open_db("encoding")
    local algo = tidesdb.CompressionAlgorithm.NONE
    for _, candidate in ipairs({tidesdb.CompressionAlgorithm.LZ4, tidesdb.CompressionAlgorithm.ZSTD,
            tidesdb.CompressionAlgorithm.SNAPPY}) do
        if tidesdb.compression_available(candidate) then
            algo = candidate
            break
        end
    end
    assert_true(tidesdb.compression_available(tidesdb.CompressionAlgorithm.NONE), "NONE is always available")

    db:create_column_family("plain")
    db:create_column_family("packed", { compression_algorithm = algo })
    local packed = db:get_column_family("packed")
    local expected = {}
    if algo ~= tidesdb.CompressionAlgorithm.NONE then
        expected = {algo}
    end
    assert_eq(#packed:get_stats().config.encoding_pipeline, #expected, "pipeline length")
    assert_eq(packed:get_stats().config.encoding_pipeline[1], expected[1], "pipeline stage")
    assert_eq(#db:get_column_family("plain"):get_stats().config.encoding_pipeline, 0, "default pipeline")

    local txn = db:begin_txn()
    for i = 1, 200 do
        txn:put(packed, string.format("key%04d", i), string.rep("compressible ", 20))
        txn:put(packed, string.format("big%04d", i), string.rep("separated value ", 128))
    end
    txn:commit()
    txn:free()
    db:flush_memtable()
    wait_for_flush(db)

    local klog = db:get_klog_encoding_stats()
    assert_true(#klog >= 1, "key log encoding stats")
    local found = false
    for _, e in ipairs(klog) do
        assert_true(e.logical_bytes >= 0 and e.stored_bytes >= 0 and e.item_count >= 0, "figures")
        if #e.ids == #expected and e.ids[1] == expected[1] then
            found = true
            assert_true(e.item_count >= 1, "the chain wrote an sstable")
            if e.stored_bytes > 0 then
                assert_eq(e.ratio, e.logical_bytes / e.stored_bytes, "ratio")
            end
        end
    end
    assert_true(found, "the family's chain is reported")
    local vlog = db:get_vlog_encoding_stats()
    assert_true(#vlog >= 1, "value log encoding stats")
    assert_true(vlog[1].item_count >= 1, "separated values are counted")

    -- a pipeline is at most ENCODING_PIPELINE_MAX stages
    local long = {}
    for i = 1, tidesdb.ENCODING_PIPELINE_MAX + 1 do
        long[i] = tidesdb.CompressionAlgorithm.LZ4
    end
    assert_code(function() db:create_column_family("too_long", { encoding_pipeline = long }) end,
        tidesdb.TDB_ERR_INVALID_ARGS, "a pipeline past the stage limit")

    db:close()
    print("PASS: test_encoding_pipeline_and_stats")
end

function tests.test_cardinality_and_range_stats()
    local db = open_db("range_stats")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    for i = 1, 100 do
        txn:put(cf, string.format("key:%04d", i), string.format("value:%04d", i))
    end
    txn:commit()
    txn:free()

    -- the count is memtable aware, so nothing has to be flushed for it to be real
    local rs = cf:range_stats("key:0001", "key:0011")
    assert_eq(rs.estimated_keys, 10, "ten live keys in [key:0001, key:0011)")
    assert_eq(rs.keys_exact, true, "a small range is counted exactly")
    assert_true(rs.sstables_overlapping >= 0, "sstables_overlapping")

    db:flush_memtable()
    wait_for_flush(db)
    rs = cf:range_stats("key:0001", "key:0101")
    assert_eq(rs.estimated_keys, 100, "the whole range after a flush")
    assert_true(rs.sstables_overlapping >= 1, "the flushed sstable overlaps")

    local estimate = cf:estimate_cardinality()
    assert_true(type(estimate) == "number", "estimate is a number")
    assert_true(estimate >= 90 and estimate <= 110, "estimate near 100, got " .. estimate)
    assert_eq(cf.range_cost, nil, "range_cost removed")

    db:close()
    print("PASS: test_cardinality_and_range_stats")
end

function tests.test_rename_column_family()
    local db = open_db("rename_cf")
    db:create_column_family("old_cf")

    local cf = db:get_column_family("old_cf")
    put_one(db, cf, "key1", "value1")

    retry_locked(function() db:rename_column_family("old_cf", "new_cf") end)

    assert_code(function()
        db:get_column_family("old_cf")
    end, tidesdb.TDB_ERR_NOT_FOUND, "old_cf should not exist after rename")

    local new_cf = db:get_column_family("new_cf")
    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(new_cf, "key1"), "value1", "data should be preserved after rename")
    -- the old handle still refers to the renamed family
    assert_eq(read_txn:get(cf, "key1"), "value1", "an old handle follows the rename")
    read_txn:free()
    assert_eq(cf:get_stats().name, "new_cf", "stats report the current name")

    db:close()
    print("PASS: test_rename_column_family")
end

function tests.test_clone_column_family()
    local db = open_db("clone_cf")
    db:create_column_family("source_cf")
    local cf = db:get_column_family("source_cf")

    local txn = db:begin_txn()
    txn:put(cf, "key1", "value1")
    txn:put(cf, "key2", "value2")
    txn:commit()
    txn:free()

    retry_locked(function() db:clone_column_family("source_cf", "cloned_cf") end)
    local cloned_cf = db:get_column_family("cloned_cf")

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cloned_cf, "key1"), "value1", "cloned key1 should have correct value")
    assert_eq(read_txn:get(cloned_cf, "key2"), "value2", "cloned key2 should have correct value")
    read_txn:free()

    put_one(db, cloned_cf, "key3", "value3")

    local verify_txn = db:begin_txn()
    assert_eq(verify_txn:get(cloned_cf, "key3"), "value3", "key3 should exist in clone")
    assert_code(function()
        verify_txn:get(cf, "key3")
    end, tidesdb.TDB_ERR_NOT_FOUND, "key3 should not exist in source")
    verify_txn:free()

    assert_code(function()
        db:clone_column_family("source_cf", "cloned_cf")
    end, tidesdb.TDB_ERR_EXISTS, "cloning to existing name should fail")
    assert_code(function()
        db:clone_column_family("missing", "elsewhere")
    end, tidesdb.TDB_ERR_NOT_FOUND, "cloning a missing source")

    db:close()
    print("PASS: test_clone_column_family")
end

function tests.test_is_flushing_compacting()
    local db = open_db("flush_compact")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    assert_true(type(db:is_flushing()) == "boolean", "is_flushing should return boolean")
    assert_true(type(cf:is_compacting()) == "boolean", "is_compacting should return boolean")
    assert_eq(cf.flush_memtable, nil, "flush_memtable moved to the database")
    assert_eq(cf.is_flushing, nil, "is_flushing moved to the database")

    put_one(db, cf, "k", "v")
    db:flush_memtable()
    wait_for_flush(db)
    assert_eq(db:is_flushing(), false, "idle after the flush drains")
    assert_eq(cf:is_compacting(), false, "no compaction running")

    db:close()
    print("PASS: test_is_flushing_compacting")
end

function tests.test_compact()
    local db = open_db("compact")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    for batch = 1, 3 do
        local txn = db:begin_txn()
        for i = 1, 50 do
            txn:put(cf, string.format("k%04d", i), "v" .. batch)
        end
        txn:commit()
        txn:free()
        db:flush_memtable()
    end
    wait_for_flush(db)

    local before = cf:get_stats().compaction_count
    retry_locked(function() cf:compact() end)
    assert_true(cf:get_stats().compaction_count > before, "compact ran a pass")

    local txn = db:begin_txn()
    assert_eq(txn:get(cf, "k0010"), "v3", "the newest version survives compaction")
    txn:free()

    db:close()
    print("PASS: test_compact")
end

function tests.test_compact_range()
    local db = open_db("compact_range")
    db:create_column_family("cr_cf")
    local cf = db:get_column_family("cr_cf")

    for batch = 1, 4 do
        local txn = db:begin_txn()
        for i = 1, 50 do
            txn:put(cf, string.format("key:%02d:%04d", batch, i), string.format("v:%d", i))
        end
        txn:commit()
        txn:free()
        db:flush_memtable()
    end
    wait_for_flush(db)

    retry_locked(function() cf:compact_range("key:01:0001", "key:02:0050") end)

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cf, "key:04:0010"), "v:10", "key outside compacted range should be unchanged")
    assert_eq(read_txn:get(cf, "key:01:0010"), "v:10", "key inside compacted range survives")
    read_txn:free()

    assert_code(function()
        cf:compact_range(nil, nil)
    end, tidesdb.TDB_ERR_INVALID_ARGS, "both nil endpoints should fail")
    assert_code(function()
        cf:compact_range("", "")
    end, tidesdb.TDB_ERR_INVALID_ARGS, "both empty endpoints should fail")

    retry_locked(function() cf:compact_range(nil, "key:01:0050") end)
    retry_locked(function() cf:compact_range("key:04:0001", nil) end)

    db:close()
    print("PASS: test_compact_range")
end

function tests.test_sync_wal_and_checkpoint()
    local path = db_path("sync_checkpoint")
    local db = tidesdb.TidesDB.open(path, {
        log_level = tidesdb.LogLevel.LOG_WARN,
        memtable_sync_mode = tidesdb.SyncMode.SYNC_NONE,
    })
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    txn:put(cf, "key1", "value1")
    txn:put(cf, "key2", "value2")
    txn:commit()
    txn:free()

    db:sync_wal()
    assert_eq(cf:get_stats().unflushed_key_count, 2, "sync_wal does not flush")

    -- checkpoint flushes the memtable to L1 and forces everything to disk in place
    db:checkpoint()
    local stats = cf:get_stats()
    assert_eq(stats.unflushed_key_count, 0, "checkpoint flushed the memtable")
    assert_eq(stats.total_keys, 2, "the keys are in an sstable")

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cf, "key1"), "value1", "key1 readable after checkpoint")
    read_txn:free()
    db:close()

    local reopened = tidesdb.TidesDB.open(path, { log_level = tidesdb.LogLevel.LOG_WARN })
    local rcf = reopened:get_column_family("test_cf")
    local check = reopened:begin_txn()
    assert_eq(check:get(rcf, "key2"), "value2", "data survives a reopen")
    check:free()
    reopened:close()
    print("PASS: test_sync_wal_and_checkpoint")
end

function tests.test_backup()
    local db = open_db("backup")
    local backup_path = db_path("backup_copy")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    put_one(db, cf, "key1", "value1")

    db:backup(backup_path)
    -- a backup goes only into an absent or empty directory
    assert_error(function() db:backup(backup_path) end, "backup into a non-empty directory")

    put_one(db, cf, "key2", "after")
    db:close()

    local backup_db = tidesdb.TidesDB.open(backup_path, { log_level = tidesdb.LogLevel.LOG_WARN })
    local backup_cf = backup_db:get_column_family("test_cf")
    local read_txn = backup_db:begin_txn()
    assert_eq(read_txn:get(backup_cf, "key1"), "value1", "backup should contain original data")
    assert_eq(read_txn:contains(backup_cf, "key2"), false, "a later write is not in the backup")
    read_txn:free()

    backup_db:close()
    print("PASS: test_backup")
end

function tests.test_update_runtime_config()
    local db = open_db("runtime_config")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local config = cf:get_stats().config
    config.l1_file_count_trigger = 9
    config.bloom_fpr = 0.005
    config.keep_values_inline = true
    retry_locked(function() cf:update_runtime_config(config, false) end)

    local updated = cf:get_stats().config
    assert_eq(updated.l1_file_count_trigger, 9, "l1_file_count_trigger should be updated")
    assert_eq(updated.bloom_fpr, 0.005, "bloom_fpr should be updated")
    assert_eq(updated.keep_values_inline, true, "keep_values_inline should be updated")
    assert_eq(updated.level_size_ratio, config.level_size_ratio, "other fields kept")

    config.level_size_ratio = 1
    assert_code(function() cf:update_runtime_config(config) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "a level_size_ratio below 2")

    db:close()
    print("PASS: test_update_runtime_config")
end

function tests.test_cf_config_roundtrip()
    local db = open_db("cf_config")
    local config = {
        level_size_ratio = 8,
        min_levels = 3,
        dividing_level_offset = 2,
        keep_values_inline = true,
        btree_klog_block_size = 8192,
        enable_bloom_filter = false,
        bloom_fpr = 0.05,
        default_isolation_level = tidesdb.IsolationLevel.SERIALIZABLE,
        l1_file_count_trigger = 6,
        tombstone_density_trigger = 0.25,
        tombstone_density_min_entries = 256,
    }
    db:create_column_family("c", config)
    local got = db:get_column_family("c"):get_stats().config
    for k, v in pairs(config) do
        assert_eq(got[k], v, k .. " round trip")
    end
    db:close()

    -- the configuration is persisted with the family
    local reopened = tidesdb.TidesDB.open(test_root .. "/cf_config", { log_level = tidesdb.LogLevel.LOG_WARN })
    got = reopened:get_column_family("c"):get_stats().config
    assert_eq(got.btree_klog_block_size, 8192, "persisted btree_klog_block_size")
    assert_eq(got.tombstone_density_trigger, 0.25, "persisted tombstone_density_trigger")
    reopened:close()
    print("PASS: test_cf_config_roundtrip")
end

function tests.test_transaction_reset()
    local db = open_db("txn_reset")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    txn:put(cf, "key1", "value1")
    txn:commit()
    assert_eq(txn:state(), tidesdb.TxnState.COMMITTED, "committed")

    txn:reset(tidesdb.IsolationLevel.READ_COMMITTED)
    assert_eq(txn:state(), tidesdb.TxnState.ACTIVE, "active again after reset")
    txn:put(cf, "key2", "value2")
    txn:commit()

    assert_code(function() txn:reset(99) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "reset to an isolation level outside the enum")
    txn:reset(tidesdb.IsolationLevel.SERIALIZABLE)
    txn:put(cf, "key3", "value3")
    txn:commit()

    txn:free()

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cf, "key1"), "value1", "key1 should exist after reset")
    assert_eq(read_txn:get(cf, "key2"), "value2", "key2 should exist after reset")
    assert_eq(read_txn:get(cf, "key3"), "value3", "key3 should exist after reset")
    read_txn:free()

    db:close()
    print("PASS: test_transaction_reset")
end

function tests.test_transaction_state()
    local db = open_db("txn_state")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    local txn = db:begin_txn()
    assert_eq(txn:state(), tidesdb.TxnState.ACTIVE, "active")
    txn:put(cf, "k", "v")
    txn:commit()
    assert_eq(txn:state(), tidesdb.TxnState.COMMITTED, "committed")
    assert_code(function() txn:commit() end, tidesdb.TDB_ERR_INVALID_ARGS, "committing twice")
    txn:free()
    assert_error(function() txn:state() end, "a freed transaction refuses calls")

    db:close()
    print("PASS: test_transaction_state")
end

function tests.test_multi_cf_transaction()
    local db = open_db("multi_cf")
    db:create_column_family("cf_a")
    db:create_column_family("cf_b")
    local cf_a = db:get_column_family("cf_a")
    local cf_b = db:get_column_family("cf_b")

    local txn = db:begin_txn()
    txn:put(cf_a, "user:1", "Alice")
    txn:put(cf_b, "order:1", "user:1|item:A")
    txn:commit()
    txn:free()

    local read_txn = db:begin_txn()
    assert_eq(read_txn:get(cf_a, "user:1"), "Alice", "cf_a should have user data")
    assert_eq(read_txn:get(cf_b, "order:1"), "user:1|item:A", "cf_b should have order data")
    assert_code(function()
        read_txn:get(cf_b, "user:1")
    end, tidesdb.TDB_ERR_NOT_FOUND, "user:1 should not exist in cf_b")
    read_txn:free()

    db:close()
    print("PASS: test_multi_cf_transaction")
end

function tests.test_txn_single_delete()
    local db = open_db("single_delete")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local txn = db:begin_txn()
    txn:put(cf, "sd_key", "sd_value")
    txn:put(cf, "keep_key", "keep_value")
    txn:commit()
    txn:free()

    local del_txn = db:begin_txn()
    del_txn:single_delete(cf, "sd_key")
    del_txn:commit()
    del_txn:free()

    local verify_txn = db:begin_txn()
    assert_code(function()
        verify_txn:get(cf, "sd_key")
    end, tidesdb.TDB_ERR_NOT_FOUND, "sd_key should not exist after single_delete")
    assert_eq(verify_txn:get(cf, "keep_key"), "keep_value", "unrelated key should remain after single_delete")
    verify_txn:free()

    local closed_txn = db:begin_txn()
    closed_txn:free()
    assert_error(function()
        closed_txn:single_delete(cf, "any_key")
    end, "single_delete on closed transaction should error")

    db:close()
    print("PASS: test_txn_single_delete")
end

function tests.test_delete_range_and_prefix()
    local db = open_db("range_delete")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    local txn = db:begin_txn()
    for _, k in ipairs({"a1", "b1", "b2", "c1", "user:1", "user:2", "users", "x1", "y1"}) do
        txn:put(cf, k, "v")
    end
    txn:commit()
    txn:free()

    local del = db:begin_txn()
    del:delete_range(cf, "b", "c")
    del:delete_prefix(cf, "user:")
    del:delete_range(cf, "x")
    -- a write buffered after the range delete survives it
    del:put(cf, "y2", "new")
    del:commit()
    del:free()

    local check = db:begin_txn()
    local present = {}
    local iter = check:new_iterator(cf)
    iter:seek_to_first()
    while iter:valid() do
        table.insert(present, iter:key())
        iter:next()
    end
    iter:free()
    assert_eq(table.concat(present, ","), "a1,c1,users,y2", "what the deletes left")
    check:free()

    local bad = db:begin_txn()
    assert_code(function() bad:delete_range(cf, "", "z") end, tidesdb.TDB_ERR_INVALID_ARGS,
        "an empty lower bound")
    assert_code(function() bad:delete_prefix(cf, "") end, tidesdb.TDB_ERR_INVALID_ARGS,
        "an empty prefix")
    local long = string.rep("k", tidesdb.MAX_RANGE_BOUND_SIZE + 1)
    assert_code(function() bad:delete_range(cf, long, nil) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "a bound past MAX_RANGE_BOUND_SIZE")
    assert_code(function() bad:delete_prefix(cf, long) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "a prefix past MAX_RANGE_BOUND_SIZE")
    bad:free()

    db:close()
    print("PASS: test_delete_range_and_prefix")
end

function tests.test_ttl()
    local db = open_db("ttl")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    local now = os.time()
    local txn = db:begin_txn()
    txn:put(cf, "forever", "v")
    txn:put(cf, "zero", "v", 0)
    txn:put(cf, "minute", "v", 60)
    txn:put(cf, "short", "v", 1)
    txn:commit()
    txn:free()

    local read = db:begin_txn()
    assert_eq(read:get_ttl(cf, "forever"), -1, "no ttl never expires")
    assert_eq(read:get_ttl(cf, "zero"), -1, "a zero ttl never expires")
    local deadline = read:get_ttl(cf, "minute")
    assert_true(deadline >= now + 59 and deadline <= os.time() + 61,
        "ttl is a lifetime from the write, stored as an absolute deadline, got " .. deadline)
    assert_code(function() read:get_ttl(cf, "absent") end, tidesdb.TDB_ERR_NOT_FOUND, "absent key")

    local iter = read:new_iterator(cf)
    iter:seek("minute")
    assert_eq(iter:key(), "minute", "positioned")
    assert_eq(iter:ttl(), deadline, "iterator reads the same deadline")
    iter:seek("forever")
    assert_eq(iter:ttl(), -1, "iterator reads no expiry")
    iter:free()
    read:free()

    -- the engine clock ticks once a second, so allow a couple of seconds past the deadline
    sleep(3)
    local later = db:begin_txn()
    assert_code(function() later:get(cf, "short") end, tidesdb.TDB_ERR_NOT_FOUND,
        "an expired key reads as absent")
    assert_eq(later:get(cf, "minute"), "v", "a live key still reads")
    later:free()

    db:close()
    print("PASS: test_ttl")
end

function tests.test_large_ttl_not_truncated()
    -- the lifetime travels as time_t; one past 2^32 seconds must not wrap to a small value,
    -- which would make the key expire at once
    local db = open_db("large_ttl")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    local lifetime = 4294968296 -- 2^32 + 1000, low 32 bits = 1000
    local txn = db:begin_txn()
    txn:put(cf, "k", "v", lifetime)
    txn:commit()
    txn:free()

    local rtxn = db:begin_txn()
    assert_eq(rtxn:get(cf, "k"), "v", "key with far-future TTL must not be treated as expired")
    assert_true(rtxn:get_ttl(cf, "k") > os.time() + lifetime - 10, "deadline kept its high bits")
    rtxn:free()

    db:close()
    print("PASS: test_large_ttl_not_truncated")
end

function tests.test_txn_timeout()
    local db = open_db("txn_timeout")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    local txn = db:begin_txn()
    txn:set_timeout(1)
    txn:put(cf, "k", "v")
    sleep(3)
    assert_code(function() txn:put(cf, "k2", "v") end, tidesdb.TDB_ERR_TXN_EXPIRED,
        "an operation after the deadline")
    assert_eq(txn:state(), tidesdb.TxnState.ABORTED, "expiry aborts the transaction")
    txn:free()

    -- nil clears the timeout
    local cleared = db:begin_txn()
    cleared:set_timeout(1)
    cleared:set_timeout(nil)
    cleared:put(cf, "k", "v")
    cleared:commit()
    cleared:free()

    db:close()
    print("PASS: test_txn_timeout")
end

function tests.test_request_abort()
    local db = open_db("request_abort")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    local txn = db:begin_txn()
    txn:put(cf, "k", "v")
    txn:request_abort()
    assert_code(function() txn:commit() end, tidesdb.TDB_ERR_TXN_ABORTED, "commit after an abort request")
    txn:free()

    local check = db:begin_txn()
    assert_eq(check:contains(cf, "k"), false, "the aborted write never landed")
    check:free()

    -- a prepared transaction has voted and is not affected
    local prepared = db:begin_txn()
    prepared:put(cf, "p", "v")
    prepared:prepare("xid-abort")
    prepared:request_abort()
    prepared:commit_prepared()
    prepared:free()
    check = db:begin_txn()
    assert_eq(check:get(cf, "p"), "v", "the prepared transaction committed")
    check:free()

    db:close()
    print("PASS: test_request_abort")
end

function tests.test_snapshot_read()
    local db = open_db("snapshot")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "k", "old")

    local snapshot = db:snapshot()
    local seq = snapshot:seq()
    assert_true(ffi.istype("uint64_t", seq), "snapshot seq is uint64_t cdata")
    put_one(db, cf, "k", "new")
    put_one(db, cf, "added", "x")

    local at = db:begin_txn_at_snapshot(snapshot)
    assert_eq(at:get(cf, "k"), "old", "reads as of the snapshot")
    assert_eq(at:contains(cf, "added"), false, "a later key is invisible")
    assert_eq(at:read_snapshot(), seq, "the transaction reads at the snapshot's sequence")
    at:free()

    assert_true(db:get_db_stats().min_snapshot_seq <= seq, "the snapshot holds the floor")
    snapshot:release()
    snapshot:release() -- releasing twice is a no-op
    assert_error(function() snapshot:seq() end, "a released snapshot refuses calls")
    assert_error(function() db:begin_txn_at_snapshot(snapshot) end, "beginning at a released snapshot")

    db:close()
    print("PASS: test_snapshot_read")
end

function tests.test_begin_txn_at_seq()
    local db = open_db("at_seq")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "k", "old")

    -- an open repeatable read transaction holds the floor under its sequence
    local holder = db:begin_txn_with_isolation(tidesdb.IsolationLevel.REPEATABLE_READ)
    local seq = holder:read_snapshot()
    put_one(db, cf, "k", "new")
    db:flush_memtable()
    wait_for_flush(db)

    assert_true(db:oldest_readable_seq() <= seq, "the held sequence is still readable")
    local at = db:begin_txn_at_seq(seq)
    assert_eq(at:get(cf, "k"), "old", "reads as of the sequence")
    at:free()
    holder:free()

    -- a plain number is accepted too
    local at_num = db:begin_txn_at_seq(tonumber(seq))
    at_num:free()

    -- with nothing holding it, a flush collects below the old sequence
    for round = 1, 3 do
        put_one(db, cf, "k", "v" .. round)
        db:flush_memtable()
    end
    wait_for_flush(db)
    local oldest = db:oldest_readable_seq()
    assert_true(ffi.istype("uint64_t", oldest), "oldest_readable_seq is uint64_t cdata")
    assert_true(oldest > seq, "the floor rose past the released sequence")
    assert_code(function() db:begin_txn_at_seq(seq) end, tidesdb.TDB_ERR_TOO_OLD,
        "a sequence below the oldest readable one")
    assert_code(function() db:begin_txn_at_seq(-1) end, tidesdb.TDB_ERR_INVALID_ARGS,
        "a negative sequence")

    db:close()
    print("PASS: test_begin_txn_at_seq")
end

function tests.test_two_phase_commit()
    local db = open_db("two_phase")
    db:create_column_family("c")
    local cf = db:get_column_family("c")

    local txn = db:begin_txn()
    txn:put(cf, "committed", "v")
    txn:prepare("xid-1")
    assert_eq(txn:state(), tidesdb.TxnState.PREPARED, "prepared")
    local check = db:begin_txn()
    assert_eq(check:contains(cf, "committed"), false, "prepared writes stay invisible")
    check:free()
    txn:commit_prepared()
    assert_eq(txn:state(), tidesdb.TxnState.COMMITTED, "committed")
    txn:free()

    local rolled = db:begin_txn()
    rolled:put(cf, "rolled", "v")
    rolled:prepare("xid-2")
    rolled:rollback_prepared()
    assert_eq(rolled:state(), tidesdb.TxnState.ABORTED, "rolled back")
    rolled:free()

    check = db:begin_txn()
    assert_eq(check:get(cf, "committed"), "v", "phase two committed")
    assert_eq(check:contains(cf, "rolled"), false, "phase two rolled back")
    check:free()

    local unprepared = db:begin_txn()
    unprepared:put(cf, "x", "v")
    assert_code(function() unprepared:commit_prepared() end, tidesdb.TDB_ERR_INVALID_ARGS,
        "commit_prepared on an unprepared transaction")
    assert_code(function() unprepared:prepare("") end, tidesdb.TDB_ERR_INVALID_ARGS, "an empty xid")
    unprepared:free()

    -- prepare runs the commit's conflict checks
    local a = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    a:put(cf, "hot", "a")
    put_one(db, cf, "hot", "other")
    assert_code(function() a:prepare("xid-3") end, tidesdb.TDB_ERR_CONFLICT, "prepare conflict")
    a:free()

    db:close()
    print("PASS: test_two_phase_commit")
end

function tests.test_recover_prepared()
    local path = db_path("recover_prepared")
    local db = tidesdb.TidesDB.open(path, { log_level = tidesdb.LogLevel.LOG_WARN })
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    assert_eq(#db:recover_prepared(), 0, "nothing in doubt on a fresh database")

    for _, xid in ipairs({"commit-me", "roll-me"}) do
        local txn = db:begin_txn()
        txn:put(cf, xid, "v")
        txn:prepare(xid)
        txn:free() -- left in doubt
    end
    db:close()

    db = tidesdb.TidesDB.open(path, { log_level = tidesdb.LogLevel.LOG_WARN })
    cf = db:get_column_family("c")
    local prepared = db:recover_prepared()
    assert_eq(#prepared, 2, "both in-doubt transactions are listed")
    for _, p in ipairs(prepared) do
        assert_eq(p.txn:state(), tidesdb.TxnState.PREPARED, "recovered in the prepared state")
        if p.xid == "commit-me" then
            p.txn:commit_prepared()
        else
            assert_eq(p.xid, "roll-me", "xid survives the restart")
            p.txn:rollback_prepared()
        end
        p.txn:free()
    end

    local check = db:begin_txn()
    assert_eq(check:get(cf, "commit-me"), "v", "recovered commit applied")
    assert_eq(check:contains(cf, "roll-me"), false, "recovered rollback discarded")
    check:free()
    db:close()

    db = tidesdb.TidesDB.open(path, { log_level = tidesdb.LogLevel.LOG_WARN })
    assert_eq(#db:recover_prepared(), 0, "resolved transactions are not listed again")
    db:close()
    print("PASS: test_recover_prepared")
end

function tests.test_get_latest()
    local db = open_db("get_latest")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "k", "v1")

    local txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    put_one(db, cf, "k", "v2")
    assert_eq(txn:get(cf, "k"), "v1", "get reads the snapshot")
    local value, seq = txn:get_latest(cf, "k")
    assert_eq(value, "v2", "get_latest reads the newest committed version")
    assert_true(ffi.istype("uint64_t", seq), "the sequence is uint64_t cdata")
    assert_true(seq > txn:read_snapshot(), "the sequence is past the snapshot")

    local absent, absent_seq = txn:get_latest(cf, "missing")
    assert_eq(absent, nil, "an absent key reads as nil")
    assert_true(ffi.istype("uint64_t", absent_seq), "a sequence comes back for an absent key too")

    txn:put(cf, "own", "mine")
    assert_eq(txn:get_latest(cf, "own"), "mine", "the transaction's own write")
    txn:free()

    -- below SNAPSHOT isolation it is get with a sequence of 0
    local rc = db:begin_txn_with_isolation(tidesdb.IsolationLevel.READ_COMMITTED)
    local rc_value, rc_seq = rc:get_latest(cf, "k")
    assert_eq(rc_value, "v2", "read committed latest")
    assert_eq(rc_seq, 0ULL, "a zero sequence below snapshot isolation")
    rc:free()

    db:close()
    print("PASS: test_get_latest")
end

-- A SNAPSHOT transaction that writes a key another transaction committed after its
-- snapshot conflicts. Taking the write base from get_latest moves the check to versions
-- committed after that read, so the same commit succeeds.
function tests.test_set_write_base_allows_commit()
    local db = open_db("write_base_ok")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "row", "0")

    -- without a write base the commit conflicts
    local plain = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    put_one(db, cf, "row", "1")
    plain:get_latest(cf, "row")
    plain:put(cf, "row", "plain")
    assert_code(function() plain:commit() end, tidesdb.TDB_ERR_CONFLICT,
        "a write over a commit past the snapshot")
    plain:free()

    -- with the base from get_latest the same sequence of events commits
    local txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    put_one(db, cf, "row", "2")
    local current, seq = txn:get_latest(cf, "row")
    assert_eq(current, "2", "the latest committed value")
    txn:put(cf, "row", current .. "+1")
    txn:set_write_base(cf, "row", seq)
    txn:commit()
    txn:free()

    local check = db:begin_txn()
    assert_eq(check:get(cf, "row"), "2+1", "the write based on the latest read landed")
    check:free()

    db:close()
    print("PASS: test_set_write_base_allows_commit")
end

-- The write base excuses only what the get_latest read saw. A commit to the key after that
-- read is still a conflict.
function tests.test_set_write_base_later_commit_conflicts()
    local db = open_db("write_base_later")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "row", "0")

    local txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    put_one(db, cf, "row", "1")
    local _, seq = txn:get_latest(cf, "row")
    put_one(db, cf, "row", "late")
    txn:put(cf, "row", "mine")
    txn:set_write_base(cf, "row", seq)
    assert_code(function() txn:commit() end, tidesdb.TDB_ERR_CONFLICT,
        "a commit later than the base")
    txn:free()

    local check = db:begin_txn()
    assert_eq(check:get(cf, "row"), "late", "the later commit stands")
    check:free()

    db:close()
    print("PASS: test_set_write_base_later_commit_conflicts")
end

-- A base names a committed sequence. One above what has committed would excuse commits the
-- write never saw, so it is refused.
function tests.test_set_write_base_above_committed_refused()
    local db = open_db("write_base_future")
    db:create_column_family("c")
    local cf = db:get_column_family("c")
    put_one(db, cf, "row", "0")

    local txn = db:begin_txn_with_isolation(tidesdb.IsolationLevel.SNAPSHOT)
    local _, seq = txn:get_latest(cf, "row")
    txn:put(cf, "row", "mine")
    local committed = db:get_db_stats().global_seq
    assert_code(function() txn:set_write_base(cf, "row", committed + 1000) end,
        tidesdb.TDB_ERR_INVALID_ARGS, "a base above what has committed")
    assert_code(function() txn:set_write_base(cf, "row", -1) end,
        tidesdb.TDB_ERR_INVALID_ARGS, "a negative base")
    -- the transaction is still usable with a valid base
    txn:set_write_base(cf, "row", seq)
    txn:commit()
    txn:free()

    db:close()
    print("PASS: test_set_write_base_above_committed_refused")
end

function tests.test_commit_hook()
    -- an ffi callback with a ctx pointer, the form the binding has always accepted
    local db = open_db("commit_hook")
    db:create_column_family("test_cf")
    local cf = db:get_column_family("test_cf")

    local hook_called = 0
    local hook_ops_count = 0
    local hook_seq = 0
    local hook_keys = {}
    local hook_had_delete = false
    local ctx_seen = nil
    local marker = ffi.new("int[1]", 42)

    local hook = ffi.cast("tidesdb_commit_hook_fn", function(ops, num_ops, commit_seq, ctx)
        hook_called = hook_called + 1
        hook_ops_count = hook_ops_count + num_ops
        hook_seq = tonumber(commit_seq)
        ctx_seen = ffi.cast("int*", ctx)[0]
        for i = 0, num_ops - 1 do
            table.insert(hook_keys, ffi.string(ops[i].key, ops[i].key_size))
            if ops[i].is_delete ~= 0 then
                hook_had_delete = true
            end
        end
        return 0
    end)

    cf:set_commit_hook(hook, marker)

    local txn = db:begin_txn()
    txn:put(cf, "key1", "value1")
    txn:put(cf, "key2", "value2")
    txn:commit()
    txn:free()

    assert_eq(hook_called, 1, "commit hook should have been called")
    assert_eq(hook_ops_count, 2, "hook should have received 2 ops")
    assert_true(hook_seq > 0, "commit_seq should be > 0")
    assert_eq(ctx_seen, 42, "ctx is passed through")
    assert_eq(table.concat(hook_keys, ","), "key1,key2", "hook keys")

    local del_txn = db:begin_txn()
    del_txn:delete(cf, "key1")
    del_txn:commit()
    del_txn:free()
    assert_true(hook_had_delete, "hook should have received a delete operation")

    local calls_before_clear = hook_called
    cf:clear_commit_hook()
    put_one(db, cf, "key3", "value3")
    assert_eq(hook_called, calls_before_clear, "hook should not fire after clearing")

    db:close()
    hook:free()
    print("PASS: test_commit_hook")
end

function tests.test_commit_hook_lua_function()
    local db = open_db("commit_hook_lua")
    db:create_column_family("c")
    db:create_column_family("quiet")
    local cf = db:get_column_family("c")
    local quiet = db:get_column_family("quiet")

    local batches = {}
    cf:set_commit_hook(function(ops, commit_seq)
        table.insert(batches, {ops = ops, seq = commit_seq})
        return 0
    end)

    local now = os.time()
    local txn = db:begin_txn()
    txn:put(cf, "a", "1")
    txn:put(cf, "b", "2", 60)
    txn:put(quiet, "q", "x")
    txn:commit()
    txn:free()

    assert_eq(#batches, 1, "one batch for the family")
    local ops = batches[1].ops
    assert_eq(#ops, 2, "only this family's ops")
    assert_true(ffi.istype("uint64_t", batches[1].seq), "commit_seq is uint64_t cdata")
    assert_eq(ops[1].key, "a", "key")
    assert_eq(ops[1].value, "1", "value")
    assert_eq(ops[1].ttl, -1, "no expiry")
    assert_eq(ops[1].is_delete, false, "a put")
    assert_eq(ops[1].range_end, nil, "no range end on a put")
    assert_true(ops[2].ttl >= now + 59 and ops[2].ttl <= os.time() + 61,
        "the hook sees the absolute deadline")

    local del = db:begin_txn()
    del:delete(cf, "a")
    del:delete_range(cf, "k", "m")
    del:delete_prefix(cf, "user:")
    del:delete_range(cf, "z")
    del:commit()
    del:free()

    ops = batches[2].ops
    assert_true(batches[2].seq > batches[1].seq, "commit_seq rises")
    assert_eq(#ops, 4, "four deletes")
    for _, op in ipairs(ops) do
        assert_eq(op.is_delete, true, "a delete")
        assert_eq(op.value, nil, "no value on a delete")
    end
    assert_eq(ops[1].key, "a", "point delete key")
    assert_eq(ops[1].range_end, nil, "a point delete has no range end")
    assert_eq(ops[2].key, "k", "range delete lower bound")
    assert_eq(ops[2].range_end, "m", "range delete upper bound")
    assert_eq(ops[3].key, "user:", "prefix delete lower bound")
    assert_eq(ops[3].range_end, "user;", "prefix delete runs to the first key past the prefix")
    assert_eq(ops[4].key, "z", "open range delete lower bound")
    assert_eq(ops[4].range_end, nil, "an open range carries no upper bound")

    -- phase two of a prepared transaction fires the hook too
    local prepared = db:begin_txn()
    prepared:put(cf, "p", "v")
    prepared:prepare("xid-hook")
    assert_eq(#batches, 2, "prepare does not fire the hook")
    prepared:commit_prepared()
    prepared:free()
    assert_eq(#batches, 3, "commit_prepared fires the hook")
    assert_eq(batches[3].ops[1].key, "p", "the prepared write")

    -- an error in the hook is a failed hook, which does not undo the commit
    cf:set_commit_hook(function()
        error("hook failure")
    end)
    put_one(db, cf, "after_error", "v")
    local check = db:begin_txn()
    assert_eq(check:get(cf, "after_error"), "v", "the commit stands")
    check:free()

    -- many commits keep reaching the hook from the interpreter
    local count = 0
    cf:set_commit_hook(function()
        count = count + 1
    end)
    for i = 1, 300 do
        put_one(db, cf, "loop" .. i, "v")
    end
    assert_eq(count, 300, "every commit reached the hook")

    cf:clear_commit_hook()
    put_one(db, cf, "quiet_now", "v")
    assert_eq(count, 300, "a cleared hook is not called")

    db:close()
    print("PASS: test_commit_hook_lua_function")
end

function tests.test_tombstone_cf_config_roundtrip()
    local defaults = tidesdb.default_column_family_config()
    assert_true(defaults.tombstone_density_trigger ~= nil, "tombstone_density_trigger should exist in defaults")
    assert_true(defaults.tombstone_density_min_entries >= 0, "tombstone_density_min_entries default")

    local db = open_db("tombstone_cfg")
    db:create_column_family("ts_cf", {
        tombstone_density_trigger = 0.5,
        tombstone_density_min_entries = 256,
    })

    local stats = db:get_column_family("ts_cf"):get_stats()
    assert_eq(stats.config.tombstone_density_trigger, 0.5, "tombstone_density_trigger round-trip")
    assert_eq(stats.config.tombstone_density_min_entries, 256, "tombstone_density_min_entries round-trip")

    db:close()
    print("PASS: test_tombstone_cf_config_roundtrip")
end

function tests.test_tombstone_stats_after_deletes()
    local db = open_db("tombstone_stats")
    db:create_column_family("ts_cf")
    local cf = db:get_column_family("ts_cf")

    local n = 100
    local insert_txn = db:begin_txn()
    for i = 1, n do
        insert_txn:put(cf, string.format("key:%04d", i), string.format("value:%04d", i))
    end
    insert_txn:commit()
    insert_txn:free()
    db:flush_memtable()

    local del_txn = db:begin_txn()
    for i = 1, n / 2 do
        del_txn:delete(cf, string.format("key:%04d", i))
    end
    del_txn:commit()
    del_txn:free()
    db:flush_memtable()
    wait_for_flush(db)

    local stats = cf:get_stats()
    assert_true(stats.total_tombstones > 0, "total_tombstones should be > 0 after deletes")
    assert_true(stats.tombstone_ratio >= 0 and stats.tombstone_ratio <= 1, "tombstone_ratio in [0, 1]")
    assert_true(stats.max_sst_density >= 0 and stats.max_sst_density <= 1, "max_sst_density in [0, 1]")
    assert_true(stats.max_sst_density_level >= 0, "max_sst_density_level")
    assert_eq(#stats.level_tombstone_counts, stats.num_levels, "level_tombstone_counts length should match num_levels")

    db:close()
    print("PASS: test_tombstone_stats_after_deletes")
end

function tests.test_write_amplification_stats()
    local db = open_db("wa_stats")
    db:create_column_family("wa_cf")
    local cf = db:get_column_family("wa_cf")

    for i = 1, 20 do
        put_one(db, cf, "key" .. i, "value" .. i)
    end
    db:flush_memtable()
    wait_for_flush(db)

    local stats = cf:get_stats()
    assert_true(stats.wal_bytes_written > 0, "cf wal_bytes_written")
    assert_true(stats.flush_bytes_written > 0, "cf flush_bytes_written")
    assert_true(stats.compaction_bytes_written >= 0, "cf compaction_bytes_written")
    assert_true(stats.compaction_bytes_read >= 0, "cf compaction_bytes_read")
    assert_true(stats.user_bytes_written > 0, "cf user_bytes_written")
    assert_true(stats.compaction_count >= 0, "cf compaction_count")

    local db_stats = db:get_db_stats()
    assert_true(db_stats.wal_bytes_written >= stats.wal_bytes_written, "the measured wal total covers the share")
    assert_true(db_stats.flush_bytes_written > 0, "db flush_bytes_written")
    assert_true(db_stats.flush_count >= 1, "db flush_count")
    assert_true(db_stats.user_bytes_written > 0, "db user_bytes_written")

    db:close()
    print("PASS: test_write_amplification_stats")
end

function tests.test_raise_open_file_limit()
    local current = tidesdb.raise_open_file_limit(0)
    assert_true(type(current) == "number", "raise_open_file_limit should return a number")
    assert_true(current > 0, "current open-file ceiling should be > 0")

    -- asking for the current ceiling changes nothing, so no limit is moved by the test
    local after = tidesdb.raise_open_file_limit(current)
    assert_eq(after, current, "the ceiling in effect afterward")
    print("PASS: test_raise_open_file_limit")
end

function tests.test_removed_v9_api()
    for _, name in ipairs({"init", "finalize", "load_config_from_ini", "save_config_to_ini",
            "default_objstore_config", "objstore_fs_create", "objstore_s3_create",
            "objstore_s3_create_config", "builtin_comparators"}) do
        assert_eq(tidesdb[name], nil, name .. " removed")
    end
    for _, name in ipairs({"purge", "cancel_background_work", "register_comparator",
            "get_comparator", "promote_to_primary", "delete_column_family"}) do
        assert_eq(tidesdb.TidesDB[name], nil, "TidesDB:" .. name .. " removed")
    end
    for _, name in ipairs({"purge", "range_cost", "flush_memtable", "is_flushing", "sync_wal"}) do
        assert_eq(tidesdb.ColumnFamily[name], nil, "ColumnFamily:" .. name .. " removed")
    end
    print("PASS: test_removed_v9_api")
end

-- Run the tests in name order, or only the ones named on the command line
local function run_tests()
    print("Running TidesDB Lua tests...")
    print("Test data under " .. test_root)
    print("")

    cleanup_db(test_root)
    make_dir(test_root)

    local names = {}
    if arg and #arg > 0 then
        for _, name in ipairs(arg) do
            assert(tests[name], "no test named " .. name)
            table.insert(names, name)
        end
    else
        for name in pairs(tests) do
            table.insert(names, name)
        end
        table.sort(names)
    end

    local passed = 0
    local failed = 0

    for _, name in ipairs(names) do
        local ok, err = pcall(tests[name])
        if ok then
            passed = passed + 1
        else
            failed = failed + 1
            print(string.format("FAIL: %s - %s", name, tostring(err)))
        end
    end

    cleanup_db(test_root)

    print("")
    print(string.format("Results: %d passed, %d failed", passed, failed))

    if failed > 0 then
        os.exit(1)
    end
end

run_tests()
