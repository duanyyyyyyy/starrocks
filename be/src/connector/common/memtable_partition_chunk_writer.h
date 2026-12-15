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
#include <string>
#include <vector>

#include "common/thread/threadpool.h"
#include "connector/common/chunk_memtable.h"
#include "connector/common/partition_chunk_writer.h"

namespace starrocks {
class MemTracker;
} // namespace starrocks

namespace starrocks::connector {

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

private:
    Status _wait_for_inflight_slot();

    Status _seal_and_submit(bool close_file);

    Status _execute_flush(MemTableBatch batch, bool close_file);

    ChunkMemTable _active_memtable;
    int64_t _memtable_max_bytes = 0;
    int32_t _max_inflight_flushes = 1;
    std::unique_ptr<ThreadPoolToken> _flush_token;
    MemTracker* _mem_tracker = nullptr;

    std::atomic<int64_t> _inflight_flush_bytes{0};
    std::atomic<int32_t> _inflight_flush_count{0};
    std::atomic<int32_t> _pending_close_flushes{0};
    std::atomic<int64_t> _written_bytes{0};
    std::atomic<int64_t> _flushable_file_bytes{0};
    bool _has_submitted_flush = false;

    mutable std::mutex _flush_mutex;
    std::condition_variable _flush_cv;
};

} // namespace starrocks::connector
