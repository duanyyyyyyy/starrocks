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

#include "connector/common/memtable_partition_chunk_writer.h"

#include <algorithm>
#include <utility>

#include "base/time/monotime.h"
#include "base/utility/defer_op.h"
#include "common/config_connector_sink_fwd.h"
#include "connector/common/connector_sink_executor.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {

MemTablePartitionChunkWriter::MemTablePartitionChunkWriter(
        std::string partition, std::vector<int8_t> partition_field_null_list,
        const std::shared_ptr<BufferPartitionChunkWriterContext>& ctx)
        : PartitionChunkWriter(std::move(partition), std::move(partition_field_null_list), ctx) {
    const int64_t preferred = _file_writer_factory != nullptr ? _file_writer_factory->preferred_memtable_bytes() : 0;
    const int64_t cfg_max = config::connector_sink_memtable_max_bytes;
    if (preferred > 0 && cfg_max > 0) {
        _memtable_max_bytes = std::min(preferred, cfg_max);
    } else {
        _memtable_max_bytes = std::max<int64_t>(preferred, cfg_max);
    }
    _max_inflight_flushes = std::max<int32_t>(1, config::connector_sink_memtable_max_inflight_flushes);
    if (ctx->memtable_executor != nullptr) {
        _flush_token = ctx->memtable_executor->create_token();
    }
    if (ctx->state != nullptr) {
        _mem_tracker = ctx->state->instance_mem_tracker();
    }
}

MemTablePartitionChunkWriter::~MemTablePartitionChunkWriter() {
    if (_flush_token != nullptr) {
        _flush_token->shutdown();
    }
}

Status MemTablePartitionChunkWriter::init() {
    // Defer file creation until the first non-empty MemTable batch flushes so empty or
    // aborted partitions never open empty remote files.
    return Status::OK();
}

Status MemTablePartitionChunkWriter::write(const ChunkPtr& chunk) {
    RETURN_IF_ERROR(status());
    if (chunk == nullptr || chunk->num_rows() == 0) {
        return Status::OK();
    }
    _active_memtable.append(chunk);
    if (_memtable_max_bytes > 0 && _active_memtable.bytes_usage() >= _memtable_max_bytes) {
        return _seal_and_submit(false /* close_file */);
    }
    return Status::OK();
}

Status MemTablePartitionChunkWriter::flush() {
    if (Status st = status(); !st.ok()) {
        return abort(st);
    }
    return _seal_and_submit(true /* close_file */);
}

Status MemTablePartitionChunkWriter::wait_flush() {
    if (_flush_token != nullptr) {
        record_error(_flush_token->wait());
    }
    return status();
}

Status MemTablePartitionChunkWriter::finish() {
    if (Status st = status(); !st.ok()) {
        return abort(st);
    }
    return _seal_and_submit(true /* close_file */);
}

Status MemTablePartitionChunkWriter::abort(const Status& cause) {
    record_error(cause);
    _active_memtable.clear();
    if (_flush_token != nullptr) {
        // Cancel queued flush tasks and wait for any currently running task to exit before
        // touching _file_writer / _out_stream on the caller thread.
        _flush_token->shutdown();
        _inflight_flush_bytes.store(0, std::memory_order_relaxed);
        _pending_close_flushes.store(0, std::memory_order_release);
        {
            std::lock_guard<std::mutex> l(_flush_mutex);
            _inflight_flush_count.store(0, std::memory_order_release);
        }
        _flush_cv.notify_all();
    }
    _flushable_file_bytes.store(0, std::memory_order_relaxed);
    _written_bytes.store(0, std::memory_order_relaxed);
    return PartitionChunkWriter::abort(cause);
}

bool MemTablePartitionChunkWriter::is_finished() {
    if (_flush_token == nullptr) {
        return true;
    }
    // Non-blocking poll: ConnectorSinkOperator::is_finished() runs on PipelineDriverPoller,
    // so blocking per partition writer would stall polling across all drivers.
    auto res = _flush_token->wait_for(MonoDelta::FromMilliseconds(0));
    if (!res.idle) {
        return false;
    }
    record_error(res.status);
    return true;
}

int64_t MemTablePartitionChunkWriter::get_written_bytes() {
    return _active_memtable.bytes_usage() + _inflight_flush_bytes.load(std::memory_order_relaxed) +
           _written_bytes.load(std::memory_order_relaxed);
}

int64_t MemTablePartitionChunkWriter::get_flushable_bytes() {
    if (_pending_close_flushes.load(std::memory_order_acquire) > 0) {
        return _active_memtable.bytes_usage();
    }
    return _active_memtable.bytes_usage() + _flushable_file_bytes.load(std::memory_order_relaxed);
}

Status MemTablePartitionChunkWriter::_wait_for_inflight_slot() {
    if (_flush_token == nullptr) {
        return Status::OK();
    }
    std::unique_lock<std::mutex> l(_flush_mutex);
    _flush_cv.wait(l, [&] {
        return _inflight_flush_count.load(std::memory_order_acquire) < _max_inflight_flushes || !status().ok();
    });
    return status();
}

Status MemTablePartitionChunkWriter::_seal_and_submit(bool close_file) {
    RETURN_IF_ERROR(status());
    MemTableBatch batch = _active_memtable.seal();
    if (batch.empty() && !close_file) {
        return Status::OK();
    }
    if (batch.empty() && close_file && !_has_submitted_flush && _file_writer == nullptr) {
        return Status::OK();
    }
    if (close_file) {
        // Immediately drop flushable file bytes so SinkMemoryManager::kill_victim() will not
        // repeatedly pick this writer while the async close task is running.
        _flushable_file_bytes.store(0, std::memory_order_relaxed);
    }
    if (_flush_token == nullptr) {
        _has_submitted_flush = true;
        Status st = _execute_flush(std::move(batch), close_file);
        if (!st.ok()) {
            return abort(st);
        }
        return Status::OK();
    }

    if (!close_file) {
        RETURN_IF_ERROR(_wait_for_inflight_slot());
    }

    const int64_t batch_bytes = batch.bytes_usage;
    _inflight_flush_bytes.fetch_add(batch_bytes, std::memory_order_relaxed);
    _inflight_flush_count.fetch_add(1, std::memory_order_release);
    if (close_file) {
        _pending_close_flushes.fetch_add(1, std::memory_order_release);
    }
    _has_submitted_flush = true;

    auto shared_batch = std::make_shared<MemTableBatch>(std::move(batch));
    auto task = std::make_shared<MemTableFlushTask>(
            [this, shared_batch = std::move(shared_batch), batch_bytes, close_file]() mutable {
                DeferOp release([&]() {
                    shared_batch->clear();
                    _inflight_flush_bytes.fetch_sub(batch_bytes, std::memory_order_relaxed);
                    if (close_file) {
                        _pending_close_flushes.fetch_sub(1, std::memory_order_release);
                    }
                    {
                        std::lock_guard<std::mutex> l(_flush_mutex);
                        _inflight_flush_count.fetch_sub(1, std::memory_order_release);
                    }
                    _flush_cv.notify_all();
                });
                Status st = _execute_flush(std::move(*shared_batch), close_file);
                if (!st.ok()) {
                    record_error(st);
                    (void)PartitionChunkWriter::abort(st);
                    _flushable_file_bytes.store(0, std::memory_order_relaxed);
                    _written_bytes.store(0, std::memory_order_relaxed);
                }
            },
            _mem_tracker);

    Status submit_st = _flush_token->submit(std::move(task));
    if (!submit_st.ok()) {
        _inflight_flush_bytes.fetch_sub(batch_bytes, std::memory_order_relaxed);
        if (close_file) {
            _pending_close_flushes.fetch_sub(1, std::memory_order_release);
        }
        {
            std::lock_guard<std::mutex> l(_flush_mutex);
            _inflight_flush_count.fetch_sub(1, std::memory_order_release);
        }
        _flush_cv.notify_all();
        return abort(submit_st);
    }
    return Status::OK();
}

Status MemTablePartitionChunkWriter::_execute_flush(MemTableBatch batch, bool close_file) {
    RETURN_IF_ERROR(status());
    if (!batch.empty()) {
        RETURN_IF_ERROR(create_file_writer_if_needed());
        {
            SCOPED_TIMER(_sink_profile ? _sink_profile->write_file_timer : nullptr);
            RETURN_IF_ERROR(_file_writer->write_batch(batch.chunks));
        }
        // Release chunk memory immediately after row-group encoding.
        batch.clear();
    }
    if (_file_writer != nullptr) {
        const int64_t written = _file_writer->get_written_bytes();
        if (close_file || (_max_file_size > 0 && written >= _max_file_size)) {
            RETURN_IF_ERROR(commit_file());
            _written_bytes.store(0, std::memory_order_relaxed);
            _flushable_file_bytes.store(0, std::memory_order_relaxed);
        } else {
            _written_bytes.store(written, std::memory_order_relaxed);
            _flushable_file_bytes.store(_file_writer->get_allocated_bytes(), std::memory_order_relaxed);
        }
    } else {
        _written_bytes.store(0, std::memory_order_relaxed);
        _flushable_file_bytes.store(0, std::memory_order_relaxed);
    }
    return Status::OK();
}

PartitionChunkWriterPtr BufferPartitionChunkWriterFactory::create(std::string partition,
                                                                  std::vector<int8_t> partition_field_null_list) const {
    if (config::enable_connector_sink_memtable && _ctx->file_writer_factory != nullptr &&
        _ctx->file_writer_factory->preferred_memtable_bytes() > 0) {
        return std::make_shared<MemTablePartitionChunkWriter>(std::move(partition),
                                                              std::move(partition_field_null_list), _ctx);
    }
    return std::make_shared<BufferPartitionChunkWriter>(std::move(partition), std::move(partition_field_null_list),
                                                        _ctx);
}

} // namespace starrocks::connector
