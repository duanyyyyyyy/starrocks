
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

#include <arrow/api.h>
#include <arrow/buffer.h>
#include <arrow/io/api.h>
#include <arrow/io/file.h>
#include <arrow/io/interfaces.h>
#include <gen_cpp/DataSinks_types.h>
#include <parquet/api/reader.h>
#include <parquet/api/writer.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <parquet/exception.h>
#include <stddef.h>
#include <stdint.h>

#include <functional>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "column/column.h"
#include "column/sorting/sort_permute.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"
#include "fs/fs.h"
#include "types/type_descriptor.h"

namespace parquet {
class RowGroupWriter;

namespace schema {
class GroupNode;
} // namespace schema
} // namespace parquet
namespace starrocks {
class Chunk;
class ThreadPool;
template <typename T>
class StatusOr;
} // namespace starrocks

namespace starrocks::parquet {

class LevelBuilder;

// Cooperative, deadlock-free parallel column encoder helper (exposed for exception-safety testing).
Status run_parallel_columns_with_submitter(const std::vector<TypeDescriptor>& type_descs, int32_t pool_max_threads,
                                           int32_t max_threads,
                                           const std::function<Status(std::function<void()>)>& submit_func,
                                           std::function<Status(size_t)> encode_col);

// Wraps parquet::RowGroupWriter.
// Write chunks into buffer. Flush on closing.
class ChunkWriter {
public:
    ChunkWriter(::parquet::RowGroupWriter* rg_writer, std::vector<TypeDescriptor> type_descs,
                std::shared_ptr<::parquet::schema::GroupNode> schema,
                std::function<StatusOr<ColumnPtr>(Chunk*, size_t)> eval_func, std::string timezone,
                bool use_legacy_decimal_encoding = false, bool use_int96_timestamp_encoding = false);

    ~ChunkWriter();

    void reset(::parquet::RowGroupWriter* rg_writer);

    bool has_active_row_group() const { return _rg_writer != nullptr; }

    Status validate_required_columns(const std::vector<ChunkPtr>& chunks);

    Status validate_required_columns(const std::vector<ChunkPtr>& chunks, std::span<const PermutationItem> permutation);

    Status write(Chunk* chunk);

    Status write_columns(const std::vector<ChunkPtr>& chunks, bool all_single_leaf_columns);

    Status write_columns_parallel(const std::vector<ChunkPtr>& chunks, ThreadPool* pool, int32_t max_threads);

    Status write_columns_by_permutation(const std::vector<ChunkPtr>& chunks,
                                        std::span<const PermutationItem> permutation, bool all_single_leaf_columns);

    Status write_columns_by_permutation_parallel(const std::vector<ChunkPtr>& chunks,
                                                 std::span<const PermutationItem> permutation, ThreadPool* pool,
                                                 int32_t max_threads);

    void close();

    int64_t estimated_buffered_bytes() const;

    int64_t retained_scratch_bytes() const;

private:
    Status _ensure_initialized();

    ::parquet::RowGroupWriter* _rg_writer;
    std::vector<TypeDescriptor> _type_descs;
    std::shared_ptr<::parquet::schema::GroupNode> _schema;
    std::function<StatusOr<ColumnPtr>(Chunk*, size_t)> _eval_func;
    std::vector<int64_t> _estimated_buffered_bytes;
    std::string _timezone;
    bool _use_legacy_decimal_encoding = false;
    bool _use_int96_timestamp_encoding = false;

    bool _initialized = false;
    bool _has_required_fields = false;
    std::vector<std::unique_ptr<LevelBuilder>> _level_builders;
    std::vector<ColumnPtr> _required_columns;
};

} // namespace starrocks::parquet
