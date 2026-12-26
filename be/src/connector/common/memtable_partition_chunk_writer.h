// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "column/sorting/sort_permute.h"
#include "common/thread/threadpool.h"
#include "connector/common/chunk_memtable.h"
#include "connector/common/partition_chunk_writer.h"

namespace starrocks {
class MemTracker;
} // namespace starrocks

namespace starrocks::connector {

// Computes a global sort permutation across `chunks` using only the sort-key columns specified
// by `sort_ordering`, avoiding merging or copying non-key columns. When `key_evaluators` is
// non-empty, `key_evaluators[k]` evaluates the k-th sort key on each chunk; otherwise
// `sort_ordering.sort_key_idxes[k]` indexes directly into chunk columns.
Status sort_chunks_to_permutation(const std::vector<ChunkPtr>& chunks, const SortOrdering& sort_ordering,
                                  std::span<ColumnEvaluator* const> key_evaluators, const std::atomic<bool>& cancelled,
                                  Permutation* permutation);

// PartitionChunkWriter backed by an active ChunkMemTable and an optional per-writer SERIAL
// ThreadPoolToken on ConnectorSinkMemTableExecutor.
//
// Key properties:
// - Lazy file open: defers file creation until the first non-empty MemTable batch flushes.
// - Column-at-a-time row group flush via FileWriter::write_batch() (Parquet AppendRowGroup/NextColumn).
// - Bounded in-flight async flush queue with non-blocking SinkMemoryManager backpressure.
// - Single-owner threading invariant: the operator thread owns _active_memtable, while the
//   SERIAL flush token exclusively owns _file_writer and _out_stream (until abort/shutdown).
class MemTablePartitionChunkWriter final : public PartitionChunkWriter {
public:
    MemTablePartitionChunkWriter(std::string partition, std::vector<int8_t> partition_field_null_list,
                                 const std::shared_ptr<BufferPartitionChunkWriterContext>& ctx);

    ~MemTablePartitionChunkWriter() override;

    Status init() override;

    Status write(const ChunkPtr& chunk) override;

    Status flush() override;

    Status wait_flush() override;

    Status finish() override;

    Status abort(const Status& cause) override;

    bool is_finished() override;

    int64_t get_written_bytes() override;

    int64_t get_flushable_bytes() override;

    int64_t get_inflight_flush_bytes() const override { return _inflight_flush_bytes.load(std::memory_order_relaxed); }

    bool has_inflight_backpressure() const override {
        return _flush_token != nullptr &&
               _inflight_flush_count.load(std::memory_order_acquire) >= _max_inflight_flushes;
    }

    bool attach_inflight_memory_tracker(const std::shared_ptr<std::atomic<int64_t>>& tracker) override;

    int64_t memtable_max_bytes() const { return _memtable_max_bytes; }

    int32_t inflight_flush_count() const { return _inflight_flush_count.load(std::memory_order_acquire); }

private:
    struct InflightFlushState;

    bool _is_sorted() const { return _sort_ordering != nullptr && !_sort_ordering->sort_key_idxes.empty(); }

    int64_t _active_memtable_budget_bytes() const;

    Status _ensure_sort_key_evaluators();

    Status _wait_for_inflight_slot();

    Status _seal_and_submit(bool close_file, bool wait_for_slot);

    Status _execute_flush(MemTableBatch batch, bool close_file);

    Status _execute_flush_catching(MemTableBatch batch, bool close_file) noexcept;

    void _abort_after_flush_failure(const Status& st) noexcept;

    void _release_inflight_accounting(int64_t batch_bytes, bool close_file) noexcept;

    ChunkMemTable _active_memtable;
    int64_t _rowgroup_target_bytes = 0;
    int64_t _memtable_max_bytes = 0;
    int32_t _max_inflight_flushes = 1;
    RuntimeState* _state = nullptr;
    ThreadPool* _encode_thread_pool = nullptr;
    std::unique_ptr<ThreadPoolToken> _flush_token;
    MemTracker* _mem_tracker = nullptr;

    std::shared_ptr<std::vector<std::unique_ptr<ColumnEvaluator>>> _source_column_evaluators;
    std::shared_ptr<SortOrdering> _sort_ordering;
    std::vector<std::unique_ptr<ColumnEvaluator>> _sort_key_evaluators;
    bool _sort_key_evaluators_initialized = false;

    std::atomic<int64_t> _inflight_flush_bytes{0};
    std::atomic<int32_t> _inflight_flush_count{0};
    std::atomic<int32_t> _pending_close_flushes{0};
    std::atomic<int64_t> _written_bytes{0};
    std::atomic<int64_t> _flushable_file_bytes{0};
    std::atomic<bool> _shutting_down{false};
    bool _has_submitted_flush = false;

    // Shared atomic counter owned by PartitionChunkWriterMemoryManager (updated under _flush_mutex).
    std::shared_ptr<std::atomic<int64_t>> _inflight_memory_tracker;
    std::atomic<const std::atomic<int64_t>*> _attached_tracker_raw{nullptr};

    mutable std::mutex _flush_mutex;
    std::condition_variable _flush_cv;
};

} // namespace starrocks::connector
