/*
 * TidesDB Lua Bindings struct layout reference
 *
 * Copyright (C) TidesDB
 * Licensed under the Mozilla Public License, v. 2.0
 *
 * Prints the size of every public struct in tidesdb/db.h and the offset of every field, one
 * per line, in the form the layout test in test_tidesdb.lua reads. The LuaJIT FFI fills these
 * structs in place, so the declarations in src/tidesdb.lua must match the C compiler's layout
 * exactly. Build it against the installed header and point TIDESDB_LAYOUT_FILE at its output
 * to have the test compare the FFI against this compiler rather than the table it carries.
 *
 *   cc -I<prefix>/include tests/struct_layout.c -o struct_layout
 *   ./struct_layout > layout.txt
 *   TIDESDB_LAYOUT_FILE=layout.txt luajit tests/test_tidesdb.lua
 */
#include <stddef.h>
#include <stdio.h>
#include <tidesdb/db.h>

/* printed through unsigned long, since the msvcrt printf of older MinGW lacks %zu */
#define SIZE(type) printf("%s sizeof %lu\n", #type, (unsigned long)sizeof(type))
#define FIELD(type, field) \
    printf("%s %s %lu\n", #type, #field, (unsigned long)offsetof(type, field))

int main(void)
{
    SIZE(tidesdb_commit_op_t);
    FIELD(tidesdb_commit_op_t, key);
    FIELD(tidesdb_commit_op_t, key_size);
    FIELD(tidesdb_commit_op_t, value);
    FIELD(tidesdb_commit_op_t, value_size);
    FIELD(tidesdb_commit_op_t, ttl);
    FIELD(tidesdb_commit_op_t, is_delete);

    SIZE(tidesdb_column_family_config_t);
    FIELD(tidesdb_column_family_config_t, name);
    FIELD(tidesdb_column_family_config_t, level_size_ratio);
    FIELD(tidesdb_column_family_config_t, min_levels);
    FIELD(tidesdb_column_family_config_t, dividing_level_offset);
    FIELD(tidesdb_column_family_config_t, keep_values_inline);
    FIELD(tidesdb_column_family_config_t, btree_klog_block_size);
    FIELD(tidesdb_column_family_config_t, encoding_pipeline);
    FIELD(tidesdb_column_family_config_t, encoding_count);
    FIELD(tidesdb_column_family_config_t, enable_bloom_filter);
    FIELD(tidesdb_column_family_config_t, bloom_fpr);
    FIELD(tidesdb_column_family_config_t, default_isolation_level);
    FIELD(tidesdb_column_family_config_t, l1_file_count_trigger);
    FIELD(tidesdb_column_family_config_t, tombstone_density_trigger);
    FIELD(tidesdb_column_family_config_t, tombstone_density_min_entries);
    FIELD(tidesdb_column_family_config_t, commit_hook_fn);
    FIELD(tidesdb_column_family_config_t, commit_hook_ctx);

    SIZE(tidesdb_config_t);
    FIELD(tidesdb_config_t, db_path);
    FIELD(tidesdb_config_t, num_flush_threads);
    FIELD(tidesdb_config_t, num_compaction_threads);
    FIELD(tidesdb_config_t, log_level);
    FIELD(tidesdb_config_t, block_cache_size);
    FIELD(tidesdb_config_t, max_open_sstables);
    FIELD(tidesdb_config_t, log_to_file);
    FIELD(tidesdb_config_t, log_truncation_at);
    FIELD(tidesdb_config_t, memtable_write_buffer_size);
    FIELD(tidesdb_config_t, memtable_skip_list_max_level);
    FIELD(tidesdb_config_t, memtable_skip_list_probability);
    FIELD(tidesdb_config_t, memtable_sync_mode);
    FIELD(tidesdb_config_t, memtable_sync_interval_us);
    FIELD(tidesdb_config_t, value_separation_threshold);
    FIELD(tidesdb_config_t, vlog_segment_size);
    FIELD(tidesdb_config_t, memtable_l0_queue_stall_threshold);
    FIELD(tidesdb_config_t, memtable_idle_flush_seconds);
    FIELD(tidesdb_config_t, txn_timeout_seconds);

    SIZE(tidesdb_cf_stats_t);
    FIELD(tidesdb_cf_stats_t, num_levels);
    FIELD(tidesdb_cf_stats_t, config);
    FIELD(tidesdb_cf_stats_t, level_sizes);
    FIELD(tidesdb_cf_stats_t, level_num_sstables);
    FIELD(tidesdb_cf_stats_t, level_key_counts);
    FIELD(tidesdb_cf_stats_t, level_tombstone_counts);
    FIELD(tidesdb_cf_stats_t, total_keys);
    FIELD(tidesdb_cf_stats_t, total_data_size);
    FIELD(tidesdb_cf_stats_t, avg_key_size);
    FIELD(tidesdb_cf_stats_t, avg_value_size);
    FIELD(tidesdb_cf_stats_t, read_amp);
    FIELD(tidesdb_cf_stats_t, btree_total_nodes);
    FIELD(tidesdb_cf_stats_t, btree_max_height);
    FIELD(tidesdb_cf_stats_t, btree_avg_height);
    FIELD(tidesdb_cf_stats_t, total_tombstones);
    FIELD(tidesdb_cf_stats_t, tombstone_ratio);
    FIELD(tidesdb_cf_stats_t, max_sst_density);
    FIELD(tidesdb_cf_stats_t, max_sst_density_level);
    FIELD(tidesdb_cf_stats_t, wal_bytes_written);
    FIELD(tidesdb_cf_stats_t, flush_bytes_written);
    FIELD(tidesdb_cf_stats_t, compaction_bytes_written);
    FIELD(tidesdb_cf_stats_t, compaction_bytes_read);
    FIELD(tidesdb_cf_stats_t, user_bytes_written);
    FIELD(tidesdb_cf_stats_t, compaction_count);
    FIELD(tidesdb_cf_stats_t, unflushed_key_count);
    FIELD(tidesdb_cf_stats_t, filter_resident_bytes);

    SIZE(tidesdb_cache_stats_t);
    FIELD(tidesdb_cache_stats_t, enabled);
    FIELD(tidesdb_cache_stats_t, total_entries);
    FIELD(tidesdb_cache_stats_t, total_bytes);
    FIELD(tidesdb_cache_stats_t, hits);
    FIELD(tidesdb_cache_stats_t, misses);
    FIELD(tidesdb_cache_stats_t, hit_rate);
    FIELD(tidesdb_cache_stats_t, num_partitions);

    SIZE(tidesdb_encoding_stats_t);
    FIELD(tidesdb_encoding_stats_t, ids);
    FIELD(tidesdb_encoding_stats_t, id_count);
    FIELD(tidesdb_encoding_stats_t, logical_bytes);
    FIELD(tidesdb_encoding_stats_t, stored_bytes);
    FIELD(tidesdb_encoding_stats_t, item_count);

    SIZE(tidesdb_db_stats_t);
    FIELD(tidesdb_db_stats_t, num_column_families);
    FIELD(tidesdb_db_stats_t, immutable_memtable_count);
    FIELD(tidesdb_db_stats_t, compaction_pending_count);
    FIELD(tidesdb_db_stats_t, total_sstable_count);
    FIELD(tidesdb_db_stats_t, total_data_size_bytes);
    FIELD(tidesdb_db_stats_t, num_open_sstables);
    FIELD(tidesdb_db_stats_t, global_seq);
    FIELD(tidesdb_db_stats_t, min_snapshot_seq);
    FIELD(tidesdb_db_stats_t, active_txn_count);
    FIELD(tidesdb_db_stats_t, txn_memory_bytes);
    FIELD(tidesdb_db_stats_t, txn_commits);
    FIELD(tidesdb_db_stats_t, txn_conflicts);
    FIELD(tidesdb_db_stats_t, memtable_bytes);
    FIELD(tidesdb_db_stats_t, is_flushing);
    FIELD(tidesdb_db_stats_t, next_cf_index);
    FIELD(tidesdb_db_stats_t, wal_generation);
    FIELD(tidesdb_db_stats_t, flush_count);
    FIELD(tidesdb_db_stats_t, compaction_count);
    FIELD(tidesdb_db_stats_t, flush_bytes_written);
    FIELD(tidesdb_db_stats_t, compaction_bytes_written);
    FIELD(tidesdb_db_stats_t, compaction_bytes_read);
    FIELD(tidesdb_db_stats_t, wal_bytes_written);
    FIELD(tidesdb_db_stats_t, user_bytes_written);
    FIELD(tidesdb_db_stats_t, vlog_file_size);
    FIELD(tidesdb_db_stats_t, vlog_value_count);
    FIELD(tidesdb_db_stats_t, vlog_used_bytes);
    FIELD(tidesdb_db_stats_t, vlog_stored_bytes);
    FIELD(tidesdb_db_stats_t, vlog_live_bytes);
    FIELD(tidesdb_db_stats_t, vlog_segment_count);
    FIELD(tidesdb_db_stats_t, vlog_bytes_written);
    FIELD(tidesdb_db_stats_t, vlog_dead_bytes);
    FIELD(tidesdb_db_stats_t, vlog_reclaim_calls);
    FIELD(tidesdb_db_stats_t, vlog_reclaim_passes);
    FIELD(tidesdb_db_stats_t, vlog_segments_retired);
    FIELD(tidesdb_db_stats_t, vlog_segments_drainable);
    FIELD(tidesdb_db_stats_t, writes_throttled);
    FIELD(tidesdb_db_stats_t, writes_blocked);
    FIELD(tidesdb_db_stats_t, write_stall_us);
    FIELD(tidesdb_db_stats_t, write_stall_ceiling_hits);

    SIZE(tidesdb_prepared_txn_t);
    FIELD(tidesdb_prepared_txn_t, txn);
    FIELD(tidesdb_prepared_txn_t, xid);
    FIELD(tidesdb_prepared_txn_t, xid_size);

    SIZE(tidesdb_stall_stat_t);
    FIELD(tidesdb_stall_stat_t, count);
    FIELD(tidesdb_stall_stat_t, total_us);
    FIELD(tidesdb_stall_stat_t, max_us);

    SIZE(tidesdb_stall_stats_t);
    FIELD(tidesdb_stall_stats_t, reasons);

    SIZE(tidesdb_io_stat_t);
    FIELD(tidesdb_io_stat_t, ops);
    FIELD(tidesdb_io_stat_t, bytes);
    FIELD(tidesdb_io_stat_t, total_us);
    FIELD(tidesdb_io_stat_t, max_us);

    SIZE(tidesdb_io_stats_t);
    FIELD(tidesdb_io_stats_t, classes);

    SIZE(tidesdb_range_stats_t);
    FIELD(tidesdb_range_stats_t, sstables_overlapping);
    FIELD(tidesdb_range_stats_t, estimated_keys);
    FIELD(tidesdb_range_stats_t, keys_exact);

    SIZE(time_t);
    return 0;
}
