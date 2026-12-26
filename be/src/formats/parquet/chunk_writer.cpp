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

#include "formats/parquet/chunk_writer.h"

#include <fmt/format.h>
#include <parquet/file_writer.h>
#include <parquet/schema.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <numeric>
#include <utility>

#include "base/time/timezone_utils.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "common/compiler_util.h"
#include "common/statusor.h"
#include "common/thread/threadpool.h"
#include "exprs/function_context.h"
#include "formats/parquet/column_chunk_writer.h"
#include "formats/parquet/level_builder.h"
#include "runtime/current_thread.h"

namespace starrocks::parquet {
namespace {

constexpr size_t kFusedGatherSliceRows = 4096;
constexpr int32_t kDefaultMaxParallelEncodeThreads = 8;

int column_encode_weight(const TypeDescriptor& type) {
    switch (type.type) {
    case TYPE_CHAR:
    case TYPE_VARCHAR:
    case TYPE_BINARY:
    case TYPE_VARBINARY:
    case TYPE_JSON:
    case TYPE_ARRAY:
    case TYPE_MAP:
    case TYPE_STRUCT:
    case TYPE_VARIANT:
        return 3;
    case TYPE_DECIMAL128:
    case TYPE_DATETIME:
    case TYPE_TIME:
    case TYPE_BIGINT:
    case TYPE_DOUBLE:
    case TYPE_DECIMAL64:
        return 2;
    default:
        return 1;
    }
}

// Cooperative, deadlock-free parallel column encoder.
// The caller thread always participates in draining `next_idx`, and only waits for helper tasks
// that have already begun executing (`active_helpers > 0`). Helper tasks still queued in the
// thread pool observe `cancelled == true` on entry and return immediately without touching any
// caller-owned state, making thread-pool starvation deadlock impossible even at 100% saturation.
struct ParallelColumnEncodeState {
    std::vector<size_t> col_order;
    std::function<Status(size_t)> encode_col;
    std::atomic<size_t> next_idx{0};
    std::atomic<bool> has_error{false};
    std::mutex mu;
    std::condition_variable cv;
    int active_helpers{0};
    bool cancelled{false};
    Status first_error;
    // Pre-allocated fallbacks so recording an error under OOM or unknown exceptions cannot throw.
    Status fallback_oom_error{Status::MemoryAllocFailed("write rowgroup error: out of memory")};
    Status fallback_unknown_error{Status::InternalError("write rowgroup error: unknown exception")};

    void run_work_loop() noexcept {
        const size_t num_cols = col_order.size();
        while (!has_error.load(std::memory_order_acquire)) {
            const size_t order_idx = next_idx.fetch_add(1, std::memory_order_relaxed);
            if (order_idx >= num_cols) {
                break;
            }
            const size_t col_idx = col_order[order_idx];
            Status st;
            bool use_oom_fallback = false;
            bool use_unknown_fallback = false;
            try {
                st = encode_col(col_idx);
            } catch (const std::exception& e) {
                try {
                    st = Status::IOError(fmt::format("write rowgroup error: {}", e.what()));
                } catch (...) {
                    use_oom_fallback = true;
                }
            } catch (...) {
                use_unknown_fallback = true;
            }
            if (!st.ok() || use_oom_fallback || use_unknown_fallback) {
                has_error.store(true, std::memory_order_release);
                std::lock_guard<std::mutex> lg(mu);
                if (first_error.ok()) {
                    if (!st.ok()) {
                        first_error = std::move(st);
                    } else if (use_oom_fallback) {
                        first_error = std::move(fallback_oom_error);
                    } else {
                        first_error = std::move(fallback_unknown_error);
                    }
                }
                break;
            }
        }
    }
};

Status run_parallel_columns(const std::vector<TypeDescriptor>& type_descs, ThreadPool* pool, int32_t max_threads,
                            std::function<Status(size_t)> encode_col) {
    return run_parallel_columns_with_submitter(
            type_descs, pool->max_threads(), max_threads,
            [pool](std::function<void()> task) { return pool->submit_func(std::move(task)); }, std::move(encode_col));
}

// Normalize evaluated columns for a single schema field across chunks so every entry in
// `raw_cols` is non-null, non-const, and shares identical nullability (required by
// materialize_column_by_permutation).
void normalize_columns_for_permutation(const TypeDescriptor& type_desc, std::vector<ColumnPtr>& eval_cols,
                                       std::vector<const Column*>& raw_cols) {
    bool any_nullable = false;
    const Column* sample_non_null = nullptr;
    for (auto& col : eval_cols) {
        if (col == nullptr) {
            continue;
        }
        if (UNLIKELY(col->is_constant())) {
            col = LevelBuilder::materialize_if_const(type_desc, std::move(col));
        }
        if (col->is_nullable()) {
            any_nullable = true;
        }
        if (sample_non_null == nullptr) {
            sample_non_null = col.get();
        }
    }

    raw_cols.resize(eval_cols.size(), nullptr);
    for (size_t k = 0; k < eval_cols.size(); ++k) {
        if (eval_cols[k] == nullptr) {
            eval_cols[k] = sample_non_null != nullptr ? sample_non_null->clone_empty()
                                                      : ColumnHelper::create_column(type_desc, any_nullable);
        }
        if (any_nullable && !eval_cols[k]->is_nullable()) {
            eval_cols[k] = NullableColumn::create(eval_cols[k], NullColumn::create(eval_cols[k]->size(), 0));
        }
        raw_cols[k] = eval_cols[k].get();
    }
}

} // namespace

Status run_parallel_columns_with_submitter(const std::vector<TypeDescriptor>& type_descs, int32_t pool_max_threads,
                                           int32_t max_threads,
                                           const std::function<Status(std::function<void()>)>& submit_func,
                                           std::function<Status(size_t)> encode_col) {
    const size_t num_cols = type_descs.size();
    if (num_cols == 0) {
        return Status::OK();
    }

    auto state = std::make_shared<ParallelColumnEncodeState>();
    state->col_order.resize(num_cols);
    std::iota(state->col_order.begin(), state->col_order.end(), size_t{0});
    // Longest-Processing-Time-first ordering starts variable-length string/binary columns first
    // so they do not become stragglers at the end of a row group.
    std::stable_sort(state->col_order.begin(), state->col_order.end(), [&](size_t lhs, size_t rhs) {
        return column_encode_weight(type_descs[lhs]) > column_encode_weight(type_descs[rhs]);
    });
    state->encode_col = std::move(encode_col);

    const int32_t pool_max = std::max(1, pool_max_threads);
    const int32_t requested = max_threads > 0 ? max_threads : std::min(kDefaultMaxParallelEncodeThreads, pool_max);
    const size_t effective_threads =
            std::min<size_t>(num_cols, static_cast<size_t>(std::max(1, std::min(requested, pool_max))));
    const size_t num_helpers = effective_threads > 1 ? effective_threads - 1 : 0;

    {
        // Install the RAII guard *before* submitting the first helper so every exit path
        // (normal completion, submit failure, or exception thrown mid-submission) stops
        // running helpers from claiming more columns, cancels queued helpers, and waits for
        // all active helpers to finish before returning/unwinding into caller stack frames.
        // Kept in an inner scope so it executes strictly *before* reading `state->first_error`.
        DeferOp cancel_and_wait([&]() {
            state->has_error.store(true, std::memory_order_release);
            std::unique_lock<std::mutex> ul(state->mu);
            state->cancelled = true;
            state->cv.wait(ul, [&]() { return state->active_helpers == 0; });
            state->encode_col = nullptr;
        });

        MemTracker* mem_tracker = CurrentThread::mem_tracker();
        for (size_t h = 0; h < num_helpers; ++h) {
            Status submit_st = submit_func([state, mem_tracker]() {
                {
                    std::lock_guard<std::mutex> lg(state->mu);
                    if (state->cancelled) {
                        return;
                    }
                    ++state->active_helpers;
                }
                DeferOp done_guard([&]() {
                    std::lock_guard<std::mutex> lg(state->mu);
                    if (--state->active_helpers == 0 && state->cancelled) {
                        state->cv.notify_one();
                    }
                });
                if (mem_tracker != nullptr) {
                    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(mem_tracker);
                    state->run_work_loop();
                } else {
                    state->run_work_loop();
                }
            });
            if (!submit_st.ok()) {
                break;
            }
        }

        state->run_work_loop();
    }

    return std::move(state->first_error);
}

ChunkWriter::ChunkWriter(::parquet::RowGroupWriter* rg_writer, std::vector<TypeDescriptor> type_descs,
                         std::shared_ptr<::parquet::schema::GroupNode> schema,
                         std::function<StatusOr<ColumnPtr>(Chunk*, size_t)> eval_func, std::string timezone,
                         bool use_legacy_decimal_encoding, bool use_int96_timestamp_encoding)
        : _rg_writer(rg_writer),
          _type_descs(std::move(type_descs)),
          _schema(std::move(schema)),
          _eval_func(std::move(eval_func)),
          _timezone(std::move(timezone)),
          _use_legacy_decimal_encoding(use_legacy_decimal_encoding),
          _use_int96_timestamp_encoding(use_int96_timestamp_encoding) {
    int num_columns = rg_writer != nullptr ? rg_writer->num_columns() : 0;
    _estimated_buffered_bytes.resize(num_columns, 0);
}

ChunkWriter::~ChunkWriter() = default;

void ChunkWriter::reset(::parquet::RowGroupWriter* rg_writer) {
    _rg_writer = rg_writer;
    if (rg_writer != nullptr) {
        _estimated_buffered_bytes.assign(rg_writer->num_columns(), 0);
    } else {
        _estimated_buffered_bytes.clear();
    }
}

Status ChunkWriter::validate_required_columns(const std::vector<ChunkPtr>& chunks) {
    RETURN_IF_ERROR(_ensure_initialized());
    if (!_has_required_fields) {
        return Status::OK();
    }
    for (size_t i = 0; i < _type_descs.size(); ++i) {
        const auto& field = _schema->field(static_cast<int>(i));
        if (!field->is_required()) {
            continue;
        }
        for (const auto& chunk : chunks) {
            if (chunk == nullptr || chunk->num_rows() == 0) {
                continue;
            }
            ASSIGN_OR_RETURN(ColumnPtr col, _eval_func(chunk.get(), i));
            if (col->has_null()) {
                return Status::DataQualityError(fmt::format("NULL value in non-nullable column '{}'", field->name()));
            }
        }
    }
    return Status::OK();
}

Status ChunkWriter::validate_required_columns(const std::vector<ChunkPtr>& chunks,
                                              std::span<const PermutationItem> permutation) {
    RETURN_IF_ERROR(_ensure_initialized());
    if (!_has_required_fields || permutation.empty()) {
        return Status::OK();
    }
    for (size_t i = 0; i < _type_descs.size(); ++i) {
        const auto& field = _schema->field(static_cast<int>(i));
        if (!field->is_required()) {
            continue;
        }
        std::vector<ColumnPtr> eval_cols(chunks.size());
        bool any_has_null = false;
        for (size_t k = 0; k < chunks.size(); ++k) {
            if (chunks[k] == nullptr || chunks[k]->num_rows() == 0) {
                continue;
            }
            ASSIGN_OR_RETURN(eval_cols[k], _eval_func(chunks[k].get(), i));
            if (eval_cols[k]->has_null()) {
                any_has_null = true;
            }
        }
        if (!any_has_null) {
            continue;
        }
        for (const auto& item : permutation) {
            DCHECK_LT(item.chunk_index, eval_cols.size());
            const auto& col = eval_cols[item.chunk_index];
            DCHECK(col != nullptr);
            if (col->is_null(item.index_in_chunk)) {
                return Status::DataQualityError(fmt::format("NULL value in non-nullable column '{}'", field->name()));
            }
        }
    }
    return Status::OK();
}

Status ChunkWriter::_ensure_initialized() {
    if (LIKELY(_initialized)) {
        return Status::OK();
    }
    cctz::time_zone ctz;
    if (!TimezoneUtils::find_cctz_time_zone(_timezone, ctz)) {
        return Status::InternalError(fmt::format("can not find cctz time zone {}", _timezone));
    }
    _level_builders.clear();
    _level_builders.reserve(_type_descs.size());
    _has_required_fields = false;
    for (size_t i = 0; i < _type_descs.size(); i++) {
        const auto& field = _schema->field(static_cast<int>(i));
        if (field->is_required()) {
            _has_required_fields = true;
        }
        _level_builders.push_back(std::make_unique<LevelBuilder>(
                _type_descs[i], field, ctz, _use_legacy_decimal_encoding, _use_int96_timestamp_encoding));
    }
    if (_has_required_fields) {
        _required_columns.resize(_type_descs.size());
    }
    _initialized = true;
    return Status::OK();
}

Status ChunkWriter::write(Chunk* chunk) {
    RETURN_IF_ERROR(_ensure_initialized());
    LevelBuilderContext ctx(chunk->num_rows());

    // Writes out all leaf parquet columns to the RowGroupWriter. Each leaf column is written fully before
    // the next column is written. Columns are written in DFS order.
    int leaf_column_idx = 0;

    auto write_leaf_column = [&](const LevelBuilderResult& result) {
        auto leaf_column_writer = ColumnChunkWriter(_rg_writer->column(leaf_column_idx));
        leaf_column_writer.write(result);
        _estimated_buffered_bytes[leaf_column_idx] = leaf_column_writer.estimated_buffered_value_bytes();
        ++leaf_column_idx;
    };

    // Check required fields before writing any column: writing is column-at-a-time, so failing
    // midway would leave earlier columns already appended to the row group. Only required
    // fields are evaluated up front; optional ones cannot fail this check and stay lazy so we
    // do not hold every evaluated column alive at once.
    if (_has_required_fields) {
        for (size_t i = 0; i < _type_descs.size(); i++) {
            const auto& field = _schema->field(static_cast<int>(i));
            if (!field->is_required()) {
                continue;
            }
            ASSIGN_OR_RETURN(_required_columns[i], _eval_func(chunk, i));
            if (_required_columns[i]->has_null()) {
                for (size_t j = 0; j <= i; j++) {
                    _required_columns[j].reset();
                }
                return Status::DataQualityError(fmt::format("NULL value in non-nullable column '{}'", field->name()));
            }
        }
    }

    for (size_t i = 0; i < _type_descs.size(); i++) {
        ColumnPtr col;
        if (_has_required_fields && _schema->field(static_cast<int>(i))->is_required()) {
            col = std::move(_required_columns[i]);
        } else {
            ASSIGN_OR_RETURN(col, _eval_func(chunk, i));
        }
        RETURN_IF_ERROR(_level_builders[i]->write(ctx, col, write_leaf_column));
    }

    return Status::OK();
}

Status ChunkWriter::write_columns(const std::vector<ChunkPtr>& chunks, bool all_single_leaf_columns) {
    RETURN_IF_ERROR(_ensure_initialized());
    DCHECK(_rg_writer != nullptr);

    if (all_single_leaf_columns) {
        for (size_t i = 0; i < _type_descs.size(); ++i) {
            auto* col_writer = _rg_writer->NextColumn();
            ColumnChunkWriter leaf_writer(col_writer);
            auto write_leaf_column = [&leaf_writer](const LevelBuilderResult& result) { leaf_writer.write(result); };
            for (const auto& chunk : chunks) {
                if (chunk == nullptr || chunk->num_rows() == 0) {
                    continue;
                }
                ASSIGN_OR_RETURN(ColumnPtr col, _eval_func(chunk.get(), i));
                LevelBuilderContext ctx(chunk->num_rows());
                RETURN_IF_ERROR(_level_builders[i]->write(ctx, col, write_leaf_column));
            }
        }
        return Status::OK();
    }

    DCHECK_EQ(chunks.size(), 1);
    const auto& chunk = chunks[0];
    if (chunk != nullptr && chunk->num_rows() > 0) {
        LevelBuilderContext ctx(chunk->num_rows());
        auto write_leaf_column = [this](const LevelBuilderResult& result) {
            ColumnChunkWriter(_rg_writer->NextColumn()).write(result);
        };
        for (size_t i = 0; i < _type_descs.size(); ++i) {
            ASSIGN_OR_RETURN(ColumnPtr col, _eval_func(chunk.get(), i));
            RETURN_IF_ERROR(_level_builders[i]->write(ctx, col, write_leaf_column));
        }
    }
    return Status::OK();
}

Status ChunkWriter::write_columns_parallel(const std::vector<ChunkPtr>& chunks, ThreadPool* pool, int32_t max_threads) {
    RETURN_IF_ERROR(_ensure_initialized());
    DCHECK(_rg_writer != nullptr);
    DCHECK(pool != nullptr);

    const size_t num_cols = _type_descs.size();
    std::vector<::parquet::ColumnWriter*> col_writers(num_cols, nullptr);
    for (size_t i = 0; i < num_cols; ++i) {
        col_writers[i] = _rg_writer->column(static_cast<int>(i));
    }

    return run_parallel_columns(_type_descs, pool, max_threads, [&](size_t col_idx) -> Status {
        ColumnChunkWriter leaf_writer(col_writers[col_idx]);
        auto write_leaf_column = [&leaf_writer](const LevelBuilderResult& result) { leaf_writer.write(result); };
        for (const auto& chunk : chunks) {
            if (chunk == nullptr || chunk->num_rows() == 0) {
                continue;
            }
            ASSIGN_OR_RETURN(ColumnPtr col, _eval_func(chunk.get(), col_idx));
            LevelBuilderContext ctx(chunk->num_rows());
            RETURN_IF_ERROR(_level_builders[col_idx]->write(ctx, col, write_leaf_column));
        }
        return Status::OK();
    });
}

Status ChunkWriter::write_columns_by_permutation(const std::vector<ChunkPtr>& chunks,
                                                 std::span<const PermutationItem> permutation,
                                                 bool all_single_leaf_columns) {
    RETURN_IF_ERROR(_ensure_initialized());
    DCHECK(_rg_writer != nullptr);
    if (chunks.empty() || permutation.empty()) {
        return Status::OK();
    }

    const size_t total_rows = permutation.size();
    const size_t slice_cap = std::min(kFusedGatherSliceRows, total_rows);

    if (all_single_leaf_columns) {
        for (size_t i = 0; i < _type_descs.size(); ++i) {
            std::vector<ColumnPtr> eval_cols(chunks.size());
            for (size_t k = 0; k < chunks.size(); ++k) {
                if (chunks[k] != nullptr && chunks[k]->num_rows() > 0) {
                    ASSIGN_OR_RETURN(eval_cols[k], _eval_func(chunks[k].get(), i));
                }
            }
            std::vector<const Column*> raw_cols;
            normalize_columns_for_permutation(_type_descs[i], eval_cols, raw_cols);

            auto* col_writer = _rg_writer->NextColumn();
            ColumnChunkWriter leaf_writer(col_writer);
            auto write_leaf_column = [&leaf_writer](const LevelBuilderResult& result) { leaf_writer.write(result); };

            ASSIGN_OR_RETURN(bool handled,
                             _level_builders[i]->write_by_permutation(raw_cols, permutation, write_leaf_column));
            if (handled) {
                continue;
            }

            MutableColumnPtr scratch = raw_cols[0]->clone_empty();
            scratch->reserve(slice_cap);

            for (size_t offset = 0; offset < total_rows; offset += kFusedGatherSliceRows) {
                const size_t n = std::min(kFusedGatherSliceRows, total_rows - offset);
                scratch->reset_column();
                materialize_column_by_permutation(scratch.get(), raw_cols, permutation.subspan(offset, n));
                LevelBuilderContext ctx(n);
                RETURN_IF_ERROR(_level_builders[i]->write(ctx, scratch, write_leaf_column));
            }
        }
        return Status::OK();
    }

    // Multi-leaf nested schemas (STRUCT / MAP / VARIANT) write into a buffered row group
    // slice-by-slice without materializing a full sorted copy of all chunks.
    const size_t num_cols = _type_descs.size();
    std::vector<std::vector<ColumnPtr>> eval_cols(num_cols, std::vector<ColumnPtr>(chunks.size()));
    std::vector<std::vector<const Column*>> raw_cols(num_cols);
    std::vector<MutableColumnPtr> scratch_cols(num_cols);
    for (size_t i = 0; i < num_cols; ++i) {
        for (size_t k = 0; k < chunks.size(); ++k) {
            if (chunks[k] != nullptr && chunks[k]->num_rows() > 0) {
                ASSIGN_OR_RETURN(eval_cols[i][k], _eval_func(chunks[k].get(), i));
            }
        }
        normalize_columns_for_permutation(_type_descs[i], eval_cols[i], raw_cols[i]);
        scratch_cols[i] = raw_cols[i][0]->clone_empty();
        scratch_cols[i]->reserve(slice_cap);
    }

    for (size_t offset = 0; offset < total_rows; offset += kFusedGatherSliceRows) {
        const size_t n = std::min(kFusedGatherSliceRows, total_rows - offset);
        const auto slice = permutation.subspan(offset, n);
        LevelBuilderContext ctx(n);
        int leaf_column_idx = 0;
        auto write_leaf_column = [&](const LevelBuilderResult& result) {
            auto leaf_column_writer = ColumnChunkWriter(_rg_writer->column(leaf_column_idx));
            leaf_column_writer.write(result);
            _estimated_buffered_bytes[leaf_column_idx] = leaf_column_writer.estimated_buffered_value_bytes();
            ++leaf_column_idx;
        };
        for (size_t i = 0; i < num_cols; ++i) {
            scratch_cols[i]->reset_column();
            materialize_column_by_permutation(scratch_cols[i].get(), raw_cols[i], slice);
            RETURN_IF_ERROR(_level_builders[i]->write(ctx, scratch_cols[i], write_leaf_column));
        }
    }
    return Status::OK();
}

Status ChunkWriter::write_columns_by_permutation_parallel(const std::vector<ChunkPtr>& chunks,
                                                          std::span<const PermutationItem> permutation,
                                                          ThreadPool* pool, int32_t max_threads) {
    RETURN_IF_ERROR(_ensure_initialized());
    DCHECK(_rg_writer != nullptr);
    DCHECK(pool != nullptr);
    if (chunks.empty() || permutation.empty()) {
        return Status::OK();
    }

    const size_t num_cols = _type_descs.size();
    const size_t total_rows = permutation.size();
    const size_t slice_cap = std::min(kFusedGatherSliceRows, total_rows);

    std::vector<::parquet::ColumnWriter*> col_writers(num_cols, nullptr);
    for (size_t i = 0; i < num_cols; ++i) {
        col_writers[i] = _rg_writer->column(static_cast<int>(i));
    }

    return run_parallel_columns(_type_descs, pool, max_threads, [&](size_t col_idx) -> Status {
        std::vector<ColumnPtr> eval_cols(chunks.size());
        for (size_t k = 0; k < chunks.size(); ++k) {
            if (chunks[k] != nullptr && chunks[k]->num_rows() > 0) {
                ASSIGN_OR_RETURN(eval_cols[k], _eval_func(chunks[k].get(), col_idx));
            }
        }
        std::vector<const Column*> raw_cols;
        normalize_columns_for_permutation(_type_descs[col_idx], eval_cols, raw_cols);

        ColumnChunkWriter leaf_writer(col_writers[col_idx]);
        auto write_leaf_column = [&leaf_writer](const LevelBuilderResult& result) { leaf_writer.write(result); };

        ASSIGN_OR_RETURN(bool handled,
                         _level_builders[col_idx]->write_by_permutation(raw_cols, permutation, write_leaf_column));
        if (handled) {
            return Status::OK();
        }

        MutableColumnPtr scratch = raw_cols[0]->clone_empty();
        scratch->reserve(slice_cap);
        for (size_t offset = 0; offset < total_rows; offset += kFusedGatherSliceRows) {
            const size_t n = std::min(kFusedGatherSliceRows, total_rows - offset);
            scratch->reset_column();
            materialize_column_by_permutation(scratch.get(), raw_cols, permutation.subspan(offset, n));
            LevelBuilderContext ctx(n);
            RETURN_IF_ERROR(_level_builders[col_idx]->write(ctx, scratch, write_leaf_column));
        }
        return Status::OK();
    });
}

void ChunkWriter::close() {
    _rg_writer->Close();
}

// The current row group written bytes = total_bytes_written + total_compressed_bytes + estimated_bytes.
// total_bytes_written: total bytes written by the page writer
// total_compressed_types: total bytes still compressed but not written
// estimated_bytes: estimated size of all column chunk uncompressed values that are not written to a page yet. it
// mainly includes value buffer size and repetition buffer size and definition buffer value for each column.
int64_t ChunkWriter::estimated_buffered_bytes() const {
    if (_rg_writer == nullptr) {
        return 0;
    }

    auto buffered_bytes =
            std::accumulate(_estimated_buffered_bytes.begin(), _estimated_buffered_bytes.end(), int64_t{0});
    return _rg_writer->total_compressed_bytes_written() + _rg_writer->total_compressed_bytes() + buffered_bytes;
}

int64_t ChunkWriter::retained_scratch_bytes() const {
    int64_t bytes = 0;
    for (const auto& builder : _level_builders) {
        if (builder != nullptr) {
            bytes += static_cast<int64_t>(builder->retained_scratch_bytes());
        }
    }
    return bytes;
}

} // namespace starrocks::parquet
