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
#include <exception>
#include <limits>
#include <new>
#include <utility>

#include "base/time/monotime.h"
#include "base/utility/defer_op.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/sorting/sorting.h"
#include "common/config_connector_sink_fwd.h"
#include "connector/common/connector_sink_executor.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {
namespace {

constexpr size_t kMinSortedRowGroupRows = 4096;
// Parquet rowgroup_size is configured in compressed bytes (typically ~3x smaller than
// uncompressed Chunk bytes), so scale the row-group slice budget for already-buffered sorted
// batches to avoid splitting a single sorted file into undersized row groups.
constexpr int64_t kSortedRowGroupUncompressedMultiplier = 3;
// Auxiliary memory per row during sorted flush: PermutationItem (8B) + Tie (1B) + sort scratch (~15B).
// Accounted once a sorted MemTable holds at least kMinSortedRowGroupRows so narrow-column tables
// (e.g. a single INT column) stay within the configured MemTable memory budget.
constexpr int64_t kSortedSortOverheadBytesPerRow = 24;

} // namespace

Status sort_chunks_to_permutation(const std::vector<ChunkPtr>& chunks, const SortOrdering& sort_ordering,
                                  std::span<ColumnEvaluator* const> key_evaluators, const std::atomic<bool>& cancelled,
                                  Permutation* permutation) {
    DCHECK(permutation != nullptr);
    permutation->clear();
    if (chunks.empty()) {
        return Status::OK();
    }

    size_t total_rows = 0;
    for (const auto& chunk : chunks) {
        if (chunk != nullptr) {
            total_rows += chunk->num_rows();
        }
    }
    if (total_rows > static_cast<size_t>(std::numeric_limits<int>::max())) {
        return Status::NotSupported(
                fmt::format("cannot sort {} rows in a single MemTable batch (exceeds int32 limit)", total_rows));
    }

    permutation->reserve(total_rows);
    for (size_t chunk_idx = 0; chunk_idx < chunks.size(); ++chunk_idx) {
        if (chunks[chunk_idx] == nullptr) {
            continue;
        }
        const size_t num_rows = chunks[chunk_idx]->num_rows();
        for (size_t row_idx = 0; row_idx < num_rows; ++row_idx) {
            permutation->emplace_back(static_cast<uint32_t>(chunk_idx), static_cast<uint32_t>(row_idx));
        }
    }
    if (total_rows <= 1 || sort_ordering.sort_key_idxes.empty()) {
        return Status::OK();
    }

    const size_t num_keys = sort_ordering.sort_key_idxes.size();
    DCHECK_EQ(num_keys, sort_ordering.sort_descs.num_columns());
    if (!key_evaluators.empty()) {
        DCHECK_EQ(key_evaluators.size(), num_keys);
    }

    std::vector<Columns> vertical_chunks(chunks.size());
    SortDescs active_sort_descs;
    active_sort_descs.descs.reserve(num_keys);

    for (size_t key_pos = 0; key_pos < num_keys; ++key_pos) {
        const uint32_t col_idx = sort_ordering.sort_key_idxes[key_pos];
        std::vector<ColumnPtr> key_cols(chunks.size());
        bool all_only_null = true;
        bool any_nullable = false;
        const Column* sample_non_only_null = nullptr;

        for (size_t chunk_idx = 0; chunk_idx < chunks.size(); ++chunk_idx) {
            const auto& chunk = chunks[chunk_idx];
            if (chunk == nullptr || chunk->num_rows() == 0) {
                continue;
            }
            ColumnPtr col;
            if (!key_evaluators.empty()) {
                ASSIGN_OR_RETURN(col, key_evaluators[key_pos]->evaluate(chunk.get()));
            } else {
                col = chunk->get_column_by_index(col_idx);
            }
            if (col->is_nullable() || col->only_null()) {
                any_nullable = true;
            }
            if (!col->only_null()) {
                all_only_null = false;
                if (col->is_constant()) {
                    col = ColumnHelper::unpack_and_duplicate_const_column(col->size(), std::move(col));
                }
                if (sample_non_only_null == nullptr) {
                    sample_non_only_null = col.get();
                }
            }
            key_cols[chunk_idx] = std::move(col);
        }

        // If every row in every non-empty chunk is NULL for this sort key, it cannot distinguish any rows.
        if (all_only_null) {
            continue;
        }

        for (size_t chunk_idx = 0; chunk_idx < chunks.size(); ++chunk_idx) {
            auto& col = key_cols[chunk_idx];
            if (col == nullptr) {
                col = sample_non_only_null->clone_empty();
            } else if (col->only_null()) {
                const size_t nrows = col->size();
                if (!key_evaluators.empty()) {
                    col = ColumnHelper::materialize_const_column(key_evaluators[key_pos]->type(), nrows,
                                                                 std::move(col));
                } else {
                    auto typed_null = sample_non_only_null->clone_empty();
                    if (!typed_null->is_nullable()) {
                        typed_null = NullableColumn::create(std::move(typed_null), NullColumn::create());
                    }
                    [[maybe_unused]] bool ok = typed_null->append_nulls(nrows);
                    DCHECK(ok);
                    col = std::move(typed_null);
                }
            }
            if (any_nullable && !col->is_nullable()) {
                col = NullableColumn::create(col, NullColumn::create(col->size(), 0));
            }
            // sort_vertical_columns() calls fill_null_with_default() in place on nullable columns;
            // clone only when the column actually contains NULLs and is shared externally.
            if (col->is_nullable() && col->has_null() && col->use_count() > 1) {
                col = col->clone();
            }
            vertical_chunks[chunk_idx].push_back(std::move(col));
        }
        active_sort_descs.descs.push_back(sort_ordering.sort_descs.get_column_desc(key_pos));
    }

    if (active_sort_descs.descs.empty()) {
        return Status::OK();
    }

    return sort_vertical_chunks(cancelled, vertical_chunks, active_sort_descs, *permutation, permutation->size(),
                                false);
}

// Idempotent RAII guard owned by an async MemTableFlushTask (and briefly by _seal_and_submit
// across submit()). Guarantees inflight counters and live memory-manager deltas are released
// exactly once across normal completion, exceptions, ThreadPool/Token cancellation, submit()
// failure/throw, or unexpected task destruction without run()/cancel().
struct MemTablePartitionChunkWriter::InflightFlushState {
    MemTablePartitionChunkWriter* writer = nullptr;
    MemTableBatch batch;
    int64_t batch_bytes = 0;
    bool close_file = false;
    std::atomic<bool> released{true};
    std::atomic<bool> submitted{false};

    InflightFlushState(MemTablePartitionChunkWriter* w, MemTableBatch b, int64_t bytes, bool close)
            : writer(w), batch(std::move(b)), batch_bytes(bytes), close_file(close) {}

    ~InflightFlushState() {
        if (!released.load(std::memory_order_acquire)) {
            on_cancel(submitted.load(std::memory_order_acquire));
        }
    }

    void release_after_run() noexcept {
        if (released.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        batch.clear();
        writer->_release_inflight_accounting(batch_bytes, close_file);
    }

    void release_before_submit() noexcept {
        if (released.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        batch.clear();
        writer->_release_inflight_accounting(batch_bytes, close_file);
    }

    void on_cancel(bool record_abort_error) noexcept {
        if (released.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        batch.clear();
        if (record_abort_error && !writer->_shutting_down.load(std::memory_order_acquire)) {
            try {
                writer->record_error(Status::Aborted("MemTable async flush task was cancelled before execution"));
            } catch (...) {
            }
        }
        writer->_release_inflight_accounting(batch_bytes, close_file);
    }
};

MemTablePartitionChunkWriter::MemTablePartitionChunkWriter(
        std::string partition, std::vector<int8_t> partition_field_null_list,
        const std::shared_ptr<BufferPartitionChunkWriterContext>& ctx)
        : PartitionChunkWriter(std::move(partition), std::move(partition_field_null_list), ctx),
          _state(ctx->state),
          _source_column_evaluators(ctx->column_evaluators),
          _sort_ordering(ctx->sort_ordering) {
    const int64_t preferred = _file_writer_factory != nullptr ? _file_writer_factory->preferred_memtable_bytes() : 0;
    const int64_t cfg_max = config::connector_sink_memtable_max_bytes;
    if (preferred > 0 && cfg_max > 0) {
        _rowgroup_target_bytes = std::min(preferred, cfg_max);
    } else {
        _rowgroup_target_bytes = std::max<int64_t>(preferred, cfg_max);
    }
    if (_is_sorted()) {
        // Bound sorted MemTable accumulation strictly by the configured MemTable/rowgroup budget
        // (never expanding to 1 GiB _max_file_size) so sort peak RAM stays bounded while each
        // flushed batch commits an independent globally-sorted output file. Still honor a smaller
        // _max_file_size when explicitly configured.
        if (_rowgroup_target_bytes > 0 && _max_file_size > 0) {
            _memtable_max_bytes = std::min(_rowgroup_target_bytes, _max_file_size);
        } else {
            _memtable_max_bytes = _rowgroup_target_bytes > 0 ? _rowgroup_target_bytes : _max_file_size;
        }
    } else {
        _memtable_max_bytes = _rowgroup_target_bytes;
    }
    _max_inflight_flushes = std::max<int32_t>(1, config::connector_sink_memtable_max_inflight_flushes);
    if (ctx->memtable_executor != nullptr) {
        _encode_thread_pool = ctx->memtable_executor->get_thread_pool();
        _flush_token = ctx->memtable_executor->create_token();
    }
    if (ctx->state != nullptr) {
        _mem_tracker = ctx->state->instance_mem_tracker();
    }
}

MemTablePartitionChunkWriter::~MemTablePartitionChunkWriter() {
    // Suppress external _error_handler callbacks during destruction: the owning sink's mutex
    // and status may already have been destroyed in reverse member order.
    _shutting_down.store(true, std::memory_order_release);
    if (_flush_token != nullptr) {
        _flush_token->shutdown();
        std::unique_lock<std::mutex> l(_flush_mutex);
        _flush_cv.wait(l, [&] { return _inflight_flush_count.load(std::memory_order_acquire) == 0; });
    }
    (void)attach_inflight_memory_tracker(nullptr);
}

int64_t MemTablePartitionChunkWriter::_active_memtable_budget_bytes() const {
    int64_t bytes = _active_memtable.bytes_usage();
    if (_is_sorted() && _active_memtable.num_rows() >= static_cast<int64_t>(kMinSortedRowGroupRows)) {
        bytes += _active_memtable.num_rows() * kSortedSortOverheadBytesPerRow;
    }
    return bytes;
}

bool MemTablePartitionChunkWriter::attach_inflight_memory_tracker(
        const std::shared_ptr<std::atomic<int64_t>>& tracker) {
    if (_attached_tracker_raw.load(std::memory_order_acquire) == tracker.get()) {
        return true;
    }
    std::lock_guard<std::mutex> l(_flush_mutex);
    if (_inflight_memory_tracker == tracker) {
        return true;
    }
    const int64_t current = _inflight_flush_bytes.load(std::memory_order_relaxed);
    if (_inflight_memory_tracker != nullptr && current != 0) {
        _inflight_memory_tracker->fetch_sub(current, std::memory_order_relaxed);
    }
    _inflight_memory_tracker = tracker;
    _attached_tracker_raw.store(tracker.get(), std::memory_order_release);
    if (_inflight_memory_tracker != nullptr && current != 0) {
        _inflight_memory_tracker->fetch_add(current, std::memory_order_relaxed);
    }
    return true;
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
    if (_memtable_max_bytes > 0 && _active_memtable_budget_bytes() >= _memtable_max_bytes) {
        return _seal_and_submit(_is_sorted() /* close_file */, true /* wait_for_slot */);
    }
    return Status::OK();
}

Status MemTablePartitionChunkWriter::flush() {
    if (Status st = status(); !st.ok()) {
        return abort(st);
    }
    return _seal_and_submit(true /* close_file */, false /* wait_for_slot */);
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
    return _seal_and_submit(true /* close_file */, false /* wait_for_slot */);
}

Status MemTablePartitionChunkWriter::abort(const Status& cause) {
    record_error(cause);
    _active_memtable.clear();
    if (_flush_token != nullptr) {
        // Cancel queued flush tasks and wait for any running or concurrently-cancelling task
        // to release its inflight accounting before touching _file_writer / _out_stream.
        _flush_token->shutdown();
        std::unique_lock<std::mutex> l(_flush_mutex);
        _flush_cv.wait(l, [&] { return _inflight_flush_count.load(std::memory_order_acquire) == 0; });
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

Status MemTablePartitionChunkWriter::_ensure_sort_key_evaluators() {
    if (_sort_key_evaluators_initialized || !_is_sorted() || _source_column_evaluators == nullptr) {
        _sort_key_evaluators_initialized = true;
        return Status::OK();
    }
    _sort_key_evaluators.clear();
    _sort_key_evaluators.reserve(_sort_ordering->sort_key_idxes.size());
    for (uint32_t idx : _sort_ordering->sort_key_idxes) {
        if (idx >= _source_column_evaluators->size()) {
            return Status::InternalError(fmt::format("sort key index {} out of range for {} column evaluators", idx,
                                                     _source_column_evaluators->size()));
        }
        auto eval = (*_source_column_evaluators)[idx]->clone();
        RETURN_IF_ERROR(eval->init());
        _sort_key_evaluators.push_back(std::move(eval));
    }
    _sort_key_evaluators_initialized = true;
    return Status::OK();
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

void MemTablePartitionChunkWriter::_release_inflight_accounting(int64_t batch_bytes, bool close_file) noexcept {
    // Update counters, notify live memory manager, and signal _flush_cv while holding _flush_mutex
    // so ~MemTablePartitionChunkWriter() / abort() cannot finish waking and destroy _flush_cv
    // before notify_all() returns.
    std::lock_guard<std::mutex> l(_flush_mutex);
    _inflight_flush_bytes.fetch_sub(batch_bytes, std::memory_order_relaxed);
    if (_inflight_memory_tracker != nullptr && batch_bytes != 0) {
        _inflight_memory_tracker->fetch_sub(batch_bytes, std::memory_order_relaxed);
    }
    if (close_file) {
        _pending_close_flushes.fetch_sub(1, std::memory_order_release);
    }
    _inflight_flush_count.fetch_sub(1, std::memory_order_release);
    _flush_cv.notify_all();
}

Status MemTablePartitionChunkWriter::_execute_flush_catching(MemTableBatch batch, bool close_file) noexcept {
    try {
        return _execute_flush(std::move(batch), close_file);
    } catch (const std::bad_alloc&) {
        batch.clear();
        try {
            return Status::InternalError("MemTable async flush threw std::bad_alloc");
        } catch (...) {
            return Status::InternalError("");
        }
    } catch (const std::exception& e) {
        batch.clear();
        try {
            return Status::InternalError(fmt::format("MemTable async flush threw exception: {}", e.what()));
        } catch (...) {
            try {
                return Status::InternalError("MemTable async flush threw std::exception");
            } catch (...) {
                return Status::InternalError("");
            }
        }
    } catch (...) {
        batch.clear();
        try {
            return Status::InternalError("MemTable async flush threw unknown exception");
        } catch (...) {
            return Status::InternalError("");
        }
    }
}

void MemTablePartitionChunkWriter::_abort_after_flush_failure(const Status& st) noexcept {
    try {
        record_error(st);
        // Call base PartitionChunkWriter::abort directly (never virtual abort(), which calls
        // _flush_token->shutdown() and would abort on check_not_pool_thread_unlocked()).
        (void)PartitionChunkWriter::abort(st);
    } catch (const std::exception& e) {
        try {
            record_error(
                    Status::InternalError(fmt::format("MemTable async flush abort threw exception: {}", e.what())));
        } catch (...) {
        }
    } catch (...) {
        try {
            record_error(Status::InternalError("MemTable async flush abort threw unknown exception"));
        } catch (...) {
        }
    }
    _flushable_file_bytes.store(0, std::memory_order_relaxed);
    _written_bytes.store(0, std::memory_order_relaxed);
}

Status MemTablePartitionChunkWriter::_seal_and_submit(bool close_file, bool wait_for_slot) {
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
        Status st = _execute_flush_catching(std::move(batch), close_file);
        if (!st.ok()) {
            return abort(st);
        }
        return Status::OK();
    }

    if (wait_for_slot) {
        RETURN_IF_ERROR(_wait_for_inflight_slot());
    }

    const int64_t batch_bytes = batch.bytes_usage;
    // Allocate state and task BEFORE incrementing inflight counters so an allocation failure
    // leaves inflight accounting untouched.
    auto state = std::make_shared<InflightFlushState>(this, std::move(batch), batch_bytes, close_file);
    auto task = std::make_shared<MemTableFlushTask>(
            [this, state, close_file]() noexcept {
                DeferOp release([&]() noexcept { state->release_after_run(); });
                Status st = _execute_flush_catching(std::move(state->batch), close_file);
                if (!st.ok()) {
                    _abort_after_flush_failure(st);
                }
            },
            _mem_tracker, [state]() noexcept { state->on_cancel(/*record_abort_error=*/true); });

    {
        std::lock_guard<std::mutex> l(_flush_mutex);
        _inflight_flush_bytes.fetch_add(batch_bytes, std::memory_order_relaxed);
        if (_inflight_memory_tracker != nullptr && batch_bytes != 0) {
            _inflight_memory_tracker->fetch_add(batch_bytes, std::memory_order_relaxed);
        }
        if (close_file) {
            _pending_close_flushes.fetch_add(1, std::memory_order_release);
        }
        _inflight_flush_count.fetch_add(1, std::memory_order_release);
    }
    state->released.store(false, std::memory_order_release);
    state->submitted.store(true, std::memory_order_release);
    _has_submitted_flush = true;

    // Keep local `state` alive across submit(): if submit() returns an error status, we release
    // cleanly without recording a synthetic Aborted error and let abort(submit_st) record the
    // exact submit status. If submit() throws, ~InflightFlushState() still records Aborted and
    // releases all inflight accounting.
    Status submit_st = _flush_token->submit(std::move(task));
    if (!submit_st.ok()) {
        state->release_before_submit();
        return abort(submit_st);
    }
    return Status::OK();
}

Status MemTablePartitionChunkWriter::_execute_flush(MemTableBatch batch, bool close_file) {
    RETURN_IF_ERROR(status());
    if (!batch.empty()) {
        if (_is_sorted()) {
            RETURN_IF_ERROR(_ensure_sort_key_evaluators());
            std::vector<ColumnEvaluator*> key_eval_ptrs;
            key_eval_ptrs.reserve(_sort_key_evaluators.size());
            for (const auto& eval : _sort_key_evaluators) {
                key_eval_ptrs.push_back(eval.get());
            }
            static const std::atomic<bool> kNotCancelled{false};
            const std::atomic<bool>& cancelled = _state != nullptr ? _state->cancelled_ref() : kNotCancelled;

            Permutation perm;
            {
                SCOPED_TIMER(_sink_profile ? _sink_profile->sort_timer : nullptr);
                RETURN_IF_ERROR(
                        sort_chunks_to_permutation(batch.chunks, *_sort_ordering, key_eval_ptrs, cancelled, &perm));
            }
            RETURN_IF_ERROR(create_file_writer_if_needed());
            if (_encode_thread_pool != nullptr && _file_writer != nullptr) {
                _file_writer->set_encode_thread_pool(_encode_thread_pool,
                                                     config::connector_sink_memtable_column_encode_threads);
            }

            size_t rg_rows = perm.size();
            const int64_t sorted_rg_budget =
                    _rowgroup_target_bytes > 0 ? _rowgroup_target_bytes * kSortedRowGroupUncompressedMultiplier : 0;
            if (sorted_rg_budget > 0 && batch.bytes_usage > sorted_rg_budget && batch.num_rows > 0) {
                const double avg_bytes_per_row =
                        static_cast<double>(batch.bytes_usage) / static_cast<double>(batch.num_rows);
                if (avg_bytes_per_row > 0) {
                    rg_rows = std::max<size_t>(kMinSortedRowGroupRows,
                                               static_cast<size_t>(sorted_rg_budget / avg_bytes_per_row));
                }
            }

            {
                SCOPED_TIMER(_sink_profile ? _sink_profile->write_file_timer : nullptr);
                for (size_t offset = 0; offset < perm.size(); offset += rg_rows) {
                    const size_t n = std::min(rg_rows, perm.size() - offset);
                    const std::span<const PermutationItem> slice(perm.data() + offset, n);
                    RETURN_IF_ERROR(_file_writer->write_batch(batch.chunks, slice));
                }
            }
            perm.clear();
            batch.clear();
            close_file = true;
        } else {
            RETURN_IF_ERROR(create_file_writer_if_needed());
            if (_encode_thread_pool != nullptr && _file_writer != nullptr) {
                _file_writer->set_encode_thread_pool(_encode_thread_pool,
                                                     config::connector_sink_memtable_column_encode_threads);
            }
            {
                SCOPED_TIMER(_sink_profile ? _sink_profile->write_file_timer : nullptr);
                RETURN_IF_ERROR(_file_writer->write_batch(batch.chunks));
            }
            // Release chunk memory immediately after row-group encoding.
            batch.clear();
        }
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

bool SpillPartitionChunkWriter::attach_inflight_memory_tracker(const std::shared_ptr<std::atomic<int64_t>>& tracker) {
    return _memtable_writer != nullptr && _memtable_writer->attach_inflight_memory_tracker(tracker);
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
