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

#include "formats/parquet/level_builder.h"

#include <fmt/core.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <string>
#include <utility>

#ifdef __AVX2__
#include <immintrin.h>
#elif defined(__ARM_NEON) && defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "base/simd/rle_simd.h"
#include "base/time/tz_offset_cache.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/struct_column.h"
#include "column/variant_column.h"
#include "common/compiler_util.h"
#include "gutil/casts.h"
#include "types/date_value.h"
#include "utils.h"

namespace starrocks::parquet {

inline const uint8_t* get_raw_null_column(const ColumnPtr& col) {
    if (!col->has_null()) {
        return nullptr;
    }
    auto null_column = down_cast<const NullableColumn*>(col.get())->null_column();
    auto* raw_column = null_column->immutable_data().data();
    return raw_column;
}

template <LogicalType lt>
inline const RunTimeCppType<lt>* get_raw_data_column(const ColumnPtr& col) {
    auto* data_column = ColumnHelper::get_data_column(col.get());
    auto* raw_column = down_cast<const RunTimeColumnType<lt>*>(data_column)->immutable_data().data();
    return raw_column;
}

namespace {
// Rows of the elements column of an array/map node that have a parquet slot, i.e. the elements of rows that are
// defined, not null and non-empty. Elements under a null or undefined row (or not covered by the offsets) have no
// slot. The selection is only materialized once such elements are met, so the common case allocates nothing.
//
// Invariant of LevelBuilder: the column passed for a context has exactly one row per slot of that context (a level
// with def >= repeated_ancestor_def_level, the "spaced" values of WriteBatchSpaced). Struct children are aligned
// with the struct rows; array/map elements are aligned by gathering them with this selection.
class ElementSelection {
public:
    ElementSelection(const uint32_t* offsets, size_t num_rows, size_t num_elements) : _offsets(offsets) {
        if (offsets[0] != 0 || offsets[num_rows] != num_elements) {
            _start(0);
        }
    }

    // Row `row` is written with its elements.
    void select(size_t row) {
        if (_selected) {
            for (uint32_t i = _offsets[row]; i < _offsets[row + 1]; i++) {
                _rows.push_back(i);
            }
        }
    }

    // Row `row` is written without its elements (null or undefined).
    void skip(size_t row) {
        if (!_selected && _offsets[row + 1] > _offsets[row]) {
            _start(row);
        }
    }

    // Returns `elements` itself if every element has a slot, else the gathered elements with a slot.
    ColumnPtr apply(const ColumnPtr& elements) const {
        if (!_selected) {
            return elements;
        }
        auto selected = elements->clone_empty();
        selected->append_selective(*elements, _rows.data(), 0, static_cast<uint32_t>(_rows.size()));
        return ColumnPtr(std::move(selected));
    }

private:
    // Rows before `row` were all written with their (contiguous) elements.
    void _start(size_t row) {
        _selected = true;
        for (uint32_t i = _offsets[0]; i < _offsets[row]; i++) {
            _rows.push_back(i);
        }
    }

    const uint32_t* _offsets;
    bool _selected = false;
    std::vector<uint32_t> _rows;
};
} // namespace

LevelBuilder::LevelBuilder(TypeDescriptor type_desc, ::parquet::schema::NodePtr root, std::string timezone,
                           bool use_legacy_decimal_encoding, bool use_int96_timestamp_encoding)
        : _type_desc(std::move(type_desc)),
          _root(std::move(root)),
          _timezone(std::move(timezone)),
          _use_legacy_decimal_encoding(use_legacy_decimal_encoding),
          _use_int96_timestamp_encoding(use_int96_timestamp_encoding) {}

LevelBuilder::LevelBuilder(TypeDescriptor type_desc, ::parquet::schema::NodePtr root, cctz::time_zone ctz,
                           bool use_legacy_decimal_encoding, bool use_int96_timestamp_encoding)
        : _type_desc(std::move(type_desc)),
          _root(std::move(root)),
          _ctz(ctz),
          _use_legacy_decimal_encoding(use_legacy_decimal_encoding),
          _use_int96_timestamp_encoding(use_int96_timestamp_encoding) {}

LevelBuilder::~LevelBuilder() = default;

Status LevelBuilder::init() {
    if (!TimezoneUtils::find_cctz_time_zone(_timezone, _ctz)) {
        return Status::InternalError(fmt::format("can not find cctz time zone {}", _timezone));
    }
    return Status::OK();
}

namespace {
template <typename Vec>
inline size_t vector_capacity_bytes(const Vec& v) {
    return v.capacity() * sizeof(typename Vec::value_type);
}

template <typename Vec>
inline void trim_if_oversized(Vec& v, size_t max_bytes) {
    if (UNLIKELY(vector_capacity_bytes(v) > max_bytes)) {
        Vec{}.swap(v);
    }
}
} // namespace

TzOffsetCache& LevelBuilder::_get_tz_offset_cache() {
    if (UNLIKELY(_tz_offset_cache == nullptr)) {
        _tz_offset_cache = std::make_unique<TzOffsetCache>();
    }
    return *_tz_offset_cache;
}

size_t LevelBuilder::retained_scratch_bytes() const {
    return vector_capacity_bytes(_scratch_values) + vector_capacity_bytes(_scratch_flba) +
           vector_capacity_bytes(_scratch_null_bitset) + vector_capacity_bytes(_scratch_null_bytes) +
           vector_capacity_bytes(_leaf_def_levels) + vector_capacity_bytes(_all_ones_def_levels) +
           vector_capacity_bytes(_scratch_day_seconds) + vector_capacity_bytes(_scratch_tz_offsets) +
           (_tz_offset_cache != nullptr ? sizeof(TzOffsetCache) : 0);
}

void LevelBuilder::_trim_oversized_scratch_buffers() {
    trim_if_oversized(_scratch_values, kMaxRetainedScratchBytesPerBuffer);
    trim_if_oversized(_scratch_flba, kMaxRetainedScratchBytesPerBuffer);
    trim_if_oversized(_scratch_null_bitset, kMaxRetainedScratchBytesPerBuffer);
    trim_if_oversized(_scratch_null_bytes, kMaxRetainedScratchBytesPerBuffer);
    trim_if_oversized(_leaf_def_levels, kMaxRetainedScratchBytesPerBuffer);
    trim_if_oversized(_all_ones_def_levels, kMaxRetainedScratchBytesPerBuffer);
    trim_if_oversized(_scratch_day_seconds, kMaxRetainedScratchBytesPerBuffer);
    trim_if_oversized(_scratch_tz_offsets, kMaxRetainedScratchBytesPerBuffer);
}

ColumnPtr LevelBuilder::materialize_if_const(const TypeDescriptor& type_desc, ColumnPtr col) {
    if (UNLIKELY(col->is_constant())) {
        const size_t nrows = col->size();
        if (nrows == 0) {
            return col->only_null() ? ColumnHelper::create_column(type_desc, true)
                                    : down_cast<const ConstColumn*>(col.get())->data_column()->clone_empty();
        }
        return ColumnHelper::materialize_const_column(type_desc, nrows, std::move(col));
    }
    return col;
}

Status LevelBuilder::write(const LevelBuilderContext& ctx, const ColumnPtr& col,
                           const CallbackFunction& write_leaf_callback) {
    DeferOp trim_guard([this] { _trim_oversized_scratch_buffers(); });
    return _write_column_chunk(ctx, _type_desc, _root, col, write_leaf_callback);
}

StatusOr<bool> LevelBuilder::write_by_permutation(std::span<const Column* const> raw_cols,
                                                  std::span<const PermutationItem> permutation,
                                                  const CallbackFunction& write_leaf_callback) {
    if (raw_cols.empty() || permutation.empty()) {
        return true;
    }
    if (!_root->is_primitive()) {
        return false;
    }

    // Only handle flat primitive leaf types directly; complex/JSON/VARIANT fall back cleanly.
    switch (_type_desc.type) {
    case TYPE_BOOLEAN:
    case TYPE_TINYINT:
    case TYPE_SMALLINT:
    case TYPE_INT:
    case TYPE_BIGINT:
    case TYPE_FLOAT:
    case TYPE_DOUBLE:
    case TYPE_DECIMAL32:
    case TYPE_DECIMAL64:
    case TYPE_DECIMAL128:
    case TYPE_DATE:
    case TYPE_TIME:
    case TYPE_DATETIME:
    case TYPE_CHAR:
    case TYPE_VARCHAR:
    case TYPE_BINARY:
    case TYPE_VARBINARY:
        break;
    default:
        return false;
    }

    DeferOp trim_guard([this] { _trim_oversized_scratch_buffers(); });

    const size_t num_chunks = raw_cols.size();
    const bool single_chunk = (num_chunks == 1);
    const size_t total_rows = permutation.size();
    constexpr size_t kSliceRows = 4096;
    constexpr size_t kPrefetchDist = 16;

    bool any_has_null = false;
    std::vector<const uint8_t*> null_ptrs;
    for (const Column* col : raw_cols) {
        DCHECK(col != nullptr && !col->is_constant());
        if (col->has_null()) {
            any_has_null = true;
            break;
        }
    }
    if (any_has_null) {
        null_ptrs.resize(num_chunks, nullptr);
        for (size_t k = 0; k < num_chunks; ++k) {
            if (raw_cols[k]->has_null()) {
                null_ptrs[k] = down_cast<const NullableColumn*>(raw_cols[k])->null_column()->immutable_data().data();
            }
        }
        const size_t cap = std::min(kSliceRows, total_rows);
        if (_scratch_null_bytes.size() < cap) {
            _scratch_null_bytes.resize(cap);
        }
    }

    auto gather_nulls = [&](std::span<const PermutationItem> slice) -> const uint8_t* {
        if (!any_has_null) {
            return nullptr;
        }
        const size_t n = slice.size();
        uint8_t* __restrict dst = _scratch_null_bytes.data();
        if (single_chunk) {
            const uint8_t* __restrict src = null_ptrs[0];
            for (size_t j = 0; j < n; ++j) {
                dst[j] = src[slice[j].index_in_chunk];
            }
        } else {
            const uint8_t* const* __restrict ptrs = null_ptrs.data();
            for (size_t j = 0; j < n; ++j) {
                if (j + kPrefetchDist < n) {
                    const auto pf = slice[j + kPrefetchDist];
                    if (const uint8_t* pnp = ptrs[pf.chunk_index]; pnp != nullptr) {
                        __builtin_prefetch(pnp + pf.index_in_chunk, 0, 0);
                    }
                }
                const auto p = slice[j];
                const uint8_t* np = ptrs[p.chunk_index];
                dst[j] = np != nullptr ? np[p.index_in_chunk] : 0;
            }
        }
        return dst;
    };

    auto emit_primitive = [&](size_t n, const uint8_t* null_col, uint8_t* values) {
        LevelBuilderContext ctx(n);
        int16_t* def_levels = _make_leaf_def_levels(ctx, _root, null_col, n);
        uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, n);
        write_leaf_callback(LevelBuilderResult{
                .num_levels = static_cast<int64_t>(n),
                .def_levels = def_levels,
                .rep_levels = nullptr,
                .values = values,
                .null_bitset = null_bitset,
        });
    };

    auto run_fixed_gather = [&]<LogicalType lt, typename TargetT, typename TransformFn>(TransformFn&& transform) {
        using SourceT = RunTimeCppType<lt>;
        std::vector<const SourceT*> data_ptrs(num_chunks);
        for (size_t k = 0; k < num_chunks; ++k) {
            const Column* data_col = ColumnHelper::get_data_column(raw_cols[k]);
            data_ptrs[k] = down_cast<const RunTimeColumnType<lt>*>(data_col)->immutable_data().data();
        }
        for (size_t offset = 0; offset < total_rows; offset += kSliceRows) {
            const size_t n = std::min(kSliceRows, total_rows - offset);
            const auto slice = permutation.subspan(offset, n);
            const uint8_t* null_col = gather_nulls(slice);
            TargetT* __restrict values = _alloc_scratch_values<TargetT>(n);
            if (single_chunk) {
                const SourceT* __restrict src = data_ptrs[0];
                for (size_t j = 0; j < n; ++j) {
                    values[j] = transform(src[slice[j].index_in_chunk]);
                }
            } else {
                const SourceT* const* __restrict ptrs = data_ptrs.data();
                for (size_t j = 0; j < n; ++j) {
                    if (j + kPrefetchDist < n) {
                        const auto pf = slice[j + kPrefetchDist];
                        __builtin_prefetch(ptrs[pf.chunk_index] + pf.index_in_chunk, 0, 0);
                    }
                    const auto p = slice[j];
                    values[j] = transform(ptrs[p.chunk_index][p.index_in_chunk]);
                }
            }
            emit_primitive(n, null_col, reinterpret_cast<uint8_t*>(values));
        }
    };

    auto run_decimal_flba_gather = [&]<LogicalType lt>() {
        using CppT = RunTimeCppType<lt>;
        std::vector<const CppT*> data_ptrs(num_chunks);
        for (size_t k = 0; k < num_chunks; ++k) {
            const Column* data_col = ColumnHelper::get_data_column(raw_cols[k]);
            data_ptrs[k] = down_cast<const RunTimeColumnType<lt>*>(data_col)->immutable_data().data();
        }
        const size_t padding = sizeof(CppT) - ParquetUtils::decimal_precision_to_byte_count(_type_desc.precision);
        for (size_t offset = 0; offset < total_rows; offset += kSliceRows) {
            const size_t n = std::min(kSliceRows, total_rows - offset);
            const auto slice = permutation.subspan(offset, n);
            const uint8_t* null_col = gather_nulls(slice);
            CppT* __restrict values = _alloc_scratch_values<CppT>(n);
            if (single_chunk) {
                const CppT* __restrict src = data_ptrs[0];
                for (size_t j = 0; j < n; ++j) {
                    values[j] = BitUtil::big_endian<CppT>(src[slice[j].index_in_chunk]);
                }
            } else {
                const CppT* const* __restrict ptrs = data_ptrs.data();
                for (size_t j = 0; j < n; ++j) {
                    if (j + kPrefetchDist < n) {
                        const auto pf = slice[j + kPrefetchDist];
                        __builtin_prefetch(ptrs[pf.chunk_index] + pf.index_in_chunk, 0, 0);
                    }
                    const auto p = slice[j];
                    values[j] = BitUtil::big_endian<CppT>(ptrs[p.chunk_index][p.index_in_chunk]);
                }
            }
            const size_t min_flba_slots = std::max<size_t>(1, n);
            if (UNLIKELY(_scratch_flba.size() < min_flba_slots)) {
                _scratch_flba.resize(min_flba_slots);
            }
            auto* __restrict flba_values = reinterpret_cast<::parquet::FixedLenByteArray*>(_scratch_flba.data());
            for (size_t j = 0; j < n; ++j) {
                flba_values[j].ptr = reinterpret_cast<const uint8_t*>(values + j) + padding;
            }
            emit_primitive(n, null_col, reinterpret_cast<uint8_t*>(flba_values));
        }
    };

    auto run_binary_gather = [&]<LogicalType lt>() {
        bool all_small_offsets = true;
        std::vector<const RunTimeColumnType<lt>*> bin_cols(num_chunks);
        for (size_t k = 0; k < num_chunks; ++k) {
            const Column* data_col = ColumnHelper::get_data_column(raw_cols[k]);
            bin_cols[k] = down_cast<const RunTimeColumnType<lt>*>(data_col);
            if (bin_cols[k]->get_offset().is_large()) {
                all_small_offsets = false;
            }
        }
        if (all_small_offsets) {
            std::vector<const uint32_t*> off_ptrs(num_chunks);
            std::vector<const uint8_t*> byte_ptrs(num_chunks);
            for (size_t k = 0; k < num_chunks; ++k) {
                off_ptrs[k] = bin_cols[k]->get_offset().small_storage().data();
                byte_ptrs[k] = reinterpret_cast<const uint8_t*>(bin_cols[k]->get_immutable_bytes().data());
            }
            for (size_t offset = 0; offset < total_rows; offset += kSliceRows) {
                const size_t n = std::min(kSliceRows, total_rows - offset);
                const auto slice = permutation.subspan(offset, n);
                const uint8_t* null_col = gather_nulls(slice);
                auto* __restrict values = _alloc_scratch_values<::parquet::ByteArray>(n);
                if (single_chunk) {
                    const uint32_t* __restrict offs = off_ptrs[0];
                    const uint8_t* __restrict bytes = byte_ptrs[0];
                    for (size_t j = 0; j < n; ++j) {
                        const uint32_t idx = slice[j].index_in_chunk;
                        const uint32_t start = offs[idx];
                        values[j].len = offs[idx + 1] - start;
                        values[j].ptr = bytes + start;
                    }
                } else {
                    const uint32_t* const* __restrict offs_arr = off_ptrs.data();
                    const uint8_t* const* __restrict bytes_arr = byte_ptrs.data();
                    for (size_t j = 0; j < n; ++j) {
                        if (j + kPrefetchDist < n) {
                            const auto pf = slice[j + kPrefetchDist];
                            __builtin_prefetch(offs_arr[pf.chunk_index] + pf.index_in_chunk, 0, 0);
                        }
                        const auto p = slice[j];
                        const uint32_t* offs = offs_arr[p.chunk_index];
                        const uint32_t start = offs[p.index_in_chunk];
                        const uint32_t len = offs[p.index_in_chunk + 1] - start;
                        const uint8_t* ptr = bytes_arr[p.chunk_index] + start;
                        values[j].len = len;
                        values[j].ptr = ptr;
                        if (len > 0) {
                            __builtin_prefetch(ptr, 0, 1);
                        }
                    }
                }
                emit_primitive(n, null_col, reinterpret_cast<uint8_t*>(values));
            }
        } else {
            for (size_t offset = 0; offset < total_rows; offset += kSliceRows) {
                const size_t n = std::min(kSliceRows, total_rows - offset);
                const auto slice = permutation.subspan(offset, n);
                const uint8_t* null_col = gather_nulls(slice);
                auto* __restrict values = _alloc_scratch_values<::parquet::ByteArray>(n);
                for (size_t j = 0; j < n; ++j) {
                    const auto p = slice[j];
                    const Slice s = bin_cols[p.chunk_index]->get_slice(p.index_in_chunk);
                    values[j].len = static_cast<uint32_t>(s.size);
                    values[j].ptr = reinterpret_cast<const uint8_t*>(s.data);
                }
                emit_primitive(n, null_col, reinterpret_cast<uint8_t*>(values));
            }
        }
    };

    switch (_type_desc.type) {
    case TYPE_BOOLEAN:
        run_fixed_gather.template operator()<TYPE_BOOLEAN, bool>([](uint8_t v) { return v != 0; });
        return true;
    case TYPE_TINYINT:
        run_fixed_gather.template operator()<TYPE_TINYINT, int32_t>([](int8_t v) { return static_cast<int32_t>(v); });
        return true;
    case TYPE_SMALLINT:
        run_fixed_gather.template operator()<TYPE_SMALLINT, int32_t>([](int16_t v) { return static_cast<int32_t>(v); });
        return true;
    case TYPE_INT:
        run_fixed_gather.template operator()<TYPE_INT, int32_t>([](int32_t v) { return v; });
        return true;
    case TYPE_BIGINT:
        run_fixed_gather.template operator()<TYPE_BIGINT, int64_t>([](int64_t v) { return v; });
        return true;
    case TYPE_FLOAT:
        run_fixed_gather.template operator()<TYPE_FLOAT, float>([](float v) { return v; });
        return true;
    case TYPE_DOUBLE:
        run_fixed_gather.template operator()<TYPE_DOUBLE, double>([](double v) { return v; });
        return true;
    case TYPE_DECIMAL32:
        if (!_use_legacy_decimal_encoding) {
            run_fixed_gather.template operator()<TYPE_DECIMAL32, int32_t>([](int32_t v) { return v; });
        } else {
            run_decimal_flba_gather.template operator()<TYPE_DECIMAL32>();
        }
        return true;
    case TYPE_DECIMAL64:
        if (!_use_legacy_decimal_encoding) {
            run_fixed_gather.template operator()<TYPE_DECIMAL64, int64_t>([](int64_t v) { return v; });
        } else {
            run_decimal_flba_gather.template operator()<TYPE_DECIMAL64>();
        }
        return true;
    case TYPE_DECIMAL128:
        run_decimal_flba_gather.template operator()<TYPE_DECIMAL128>();
        return true;
    case TYPE_DATE:
        run_fixed_gather.template operator()<TYPE_DATE, int32_t>(
                [](const DateValue& v) { return v._julian - date::UNIX_EPOCH_JULIAN; });
        return true;
    case TYPE_TIME:
        run_fixed_gather.template operator()<TYPE_TIME, int64_t>(
                [](double v) { return static_cast<int64_t>(v * 1000000); });
        return true;
    case TYPE_DATETIME: {
        const auto& logical_type = _root->logical_type();
        const bool convert_int64_to_utc =
                logical_type != nullptr && logical_type->is_timestamp() &&
                std::static_pointer_cast<const ::parquet::TimestampLogicalType>(logical_type)->is_adjusted_to_utc() &&
                (_ctz != cctz::utc_time_zone());
        if (!_use_int96_timestamp_encoding && !convert_int64_to_utc) {
            run_fixed_gather.template operator()<TYPE_DATETIME, int64_t>([](const TimestampValue& tv) {
                const Timestamp ts = tv._timestamp;
                int64_t value = timestamp::to_julian(ts);
                value *= USECS_PER_DAY;
                value += timestamp::to_time(ts);
                value -= timestamp::UNIX_EPOCH_SECONDS * USECS_PER_SEC;
                return value;
            });
            return true;
        }
        // INT96 or non-UTC TIMESTAMPTZ: fall back to chunk-level datetime conversion.
        return false;
    }
    case TYPE_CHAR:
    case TYPE_VARCHAR:
        run_binary_gather.template operator()<TYPE_VARCHAR>();
        return true;
    case TYPE_BINARY:
    case TYPE_VARBINARY:
        run_binary_gather.template operator()<TYPE_VARBINARY>();
        return true;
    default:
        return false;
    }
}

Status LevelBuilder::_write_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                         const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                         const CallbackFunction& write_leaf_callback) {
    if (UNLIKELY(col->is_constant())) {
        ColumnPtr materialized = materialize_if_const(type_desc, col);
        return _write_column_chunk(ctx, type_desc, node, materialized, write_leaf_callback);
    }
    switch (type_desc.type) {
    case TYPE_BOOLEAN: {
        return _write_boolean_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_TINYINT: {
        return _write_int_column_chunk<TYPE_TINYINT, ::parquet::Type::INT32>(ctx, type_desc, node, col,
                                                                             write_leaf_callback);
    }
    case TYPE_SMALLINT: {
        return _write_int_column_chunk<TYPE_SMALLINT, ::parquet::Type::INT32>(ctx, type_desc, node, col,
                                                                              write_leaf_callback);
    }
    case TYPE_INT: {
        return _write_int_column_chunk<TYPE_INT, ::parquet::Type::INT32>(ctx, type_desc, node, col,
                                                                         write_leaf_callback);
    }
    case TYPE_BIGINT: {
        return _write_int_column_chunk<TYPE_BIGINT, ::parquet::Type::INT64>(ctx, type_desc, node, col,
                                                                            write_leaf_callback);
    }
    case TYPE_FLOAT: {
        return _write_int_column_chunk<TYPE_FLOAT, ::parquet::Type::FLOAT>(ctx, type_desc, node, col,
                                                                           write_leaf_callback);
    }
    case TYPE_DOUBLE: {
        return _write_int_column_chunk<TYPE_DOUBLE, ::parquet::Type::DOUBLE>(ctx, type_desc, node, col,
                                                                             write_leaf_callback);
    }
    case TYPE_DECIMAL32: {
        if (!_use_legacy_decimal_encoding) {
            return _write_int_column_chunk<TYPE_DECIMAL32, ::parquet::Type::INT32>(ctx, type_desc, node, col,
                                                                                   write_leaf_callback);
        } else {
            return _write_decimal_to_flba_column_chunk<TYPE_DECIMAL32>(ctx, type_desc, node, col, write_leaf_callback);
        }
    }
    case TYPE_DECIMAL64: {
        if (!_use_legacy_decimal_encoding) {
            return _write_int_column_chunk<TYPE_DECIMAL64, ::parquet::Type::INT64>(ctx, type_desc, node, col,
                                                                                   write_leaf_callback);
        } else {
            return _write_decimal_to_flba_column_chunk<TYPE_DECIMAL64>(ctx, type_desc, node, col, write_leaf_callback);
        }
    }
    case TYPE_DECIMAL128: {
        return _write_decimal_to_flba_column_chunk<TYPE_DECIMAL128>(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_DATE: {
        return _write_date_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_DATETIME: {
        if (_use_int96_timestamp_encoding) {
            return _write_datetime_column_chunk<true>(ctx, type_desc, node, col, write_leaf_callback);
        } else {
            return _write_datetime_column_chunk<false>(ctx, type_desc, node, col, write_leaf_callback);
        }
    }
    case TYPE_CHAR:
    case TYPE_VARCHAR: {
        return _write_byte_array_column_chunk<TYPE_VARCHAR>(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_BINARY:
    case TYPE_VARBINARY: {
        return _write_byte_array_column_chunk<TYPE_VARBINARY>(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_ARRAY: {
        return _write_array_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_MAP: {
        return _write_map_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_STRUCT: {
        return _write_struct_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_TIME: {
        return _write_time_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_JSON: {
        return _write_json_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    case TYPE_VARIANT: {
        return _write_variant_column_chunk(ctx, type_desc, node, col, write_leaf_callback);
    }
    default: {
        return Status::NotSupported(fmt::format("Doesn't support to write {} type data", type_desc.debug_string()));
    }
    }
}

Status LevelBuilder::_write_boolean_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                                 const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                                 const CallbackFunction& write_leaf_callback) {
    const auto* __restrict data_col = get_raw_data_column<TYPE_BOOLEAN>(col);
    const auto* null_col = get_raw_null_column(col);
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    // sizeof(bool) depends on implementation, thus we cast values to ensure correctness
    bool* __restrict values = _alloc_scratch_values<bool>(col_size);
    for (size_t i = 0; i < col_size; i++) {
        values[i] = (data_col[i] != 0);
    }

    write_leaf_callback(LevelBuilderResult{
            .num_levels = ctx._num_levels,
            .def_levels = def_levels,
            .rep_levels = rep_levels ? rep_levels->data() : nullptr,
            .values = reinterpret_cast<uint8_t*>(values),
            .null_bitset = null_bitset,
    });

    return Status::OK();
}

template <LogicalType lt, ::parquet::Type::type pt>
Status LevelBuilder::_write_int_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                             const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                             const CallbackFunction& write_leaf_callback) {
    const auto* __restrict data_col = get_raw_data_column<lt>(col);
    const auto* null_col = get_raw_null_column(col);
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    using source_type = RunTimeCppType<lt>;
    using target_type = typename ::parquet::type_traits<pt>::value_type;

    if constexpr (std::is_same_v<source_type, target_type>) {
        // Zero-copy for identical source/target types
        // If leaf column has null entries, provide a bitset to denote not-null entries.
        write_leaf_callback(LevelBuilderResult{
                .num_levels = ctx._num_levels,
                .def_levels = def_levels,
                .rep_levels = rep_levels ? rep_levels->data() : nullptr,
                .values = const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(data_col)),
                .null_bitset = null_bitset,
        });
    } else {
        // If two types are different, cast values into reusable scratch storage.
        target_type* __restrict values = _alloc_scratch_values<target_type>(col_size);

        // SIMD widening for the two common parquet-int cases; rle_simd takes int32
        // counts, so fall back to scalar when col_size doesn't fit.
        if constexpr (std::is_same_v<source_type, int8_t> && std::is_same_v<target_type, int32_t>) {
            if (col_size <= static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
                simd_widen_int8_to_int32(values, data_col, static_cast<int32_t>(col_size));
            } else {
                for (size_t i = 0; i < col_size; i++) {
                    values[i] = static_cast<target_type>(data_col[i]);
                }
            }
        } else if constexpr (std::is_same_v<source_type, int16_t> && std::is_same_v<target_type, int32_t>) {
            if (col_size <= static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
                simd_widen_int16_to_int32(values, data_col, static_cast<int32_t>(col_size));
            } else {
                for (size_t i = 0; i < col_size; i++) {
                    values[i] = static_cast<target_type>(data_col[i]);
                }
            }
        } else {
            for (size_t i = 0; i < col_size; i++) {
                values[i] = static_cast<target_type>(data_col[i]);
            }
        }

        write_leaf_callback(LevelBuilderResult{
                .num_levels = ctx._num_levels,
                .def_levels = def_levels,
                .rep_levels = rep_levels ? rep_levels->data() : nullptr,
                .values = reinterpret_cast<uint8_t*>(values),
                .null_bitset = null_bitset,
        });
    }

    return Status::OK();
}

template <LogicalType lt>
Status LevelBuilder::_write_decimal_to_flba_column_chunk(const LevelBuilderContext& ctx,
                                                         const TypeDescriptor& type_desc,
                                                         const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                                         const CallbackFunction& write_leaf_callback) {
    static_assert(lt_is_decimal<lt>);
    const auto* __restrict data_col = get_raw_data_column<lt>(col);
    const auto* null_col = get_raw_null_column(col);
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    using cpp_type = RunTimeCppType<lt>;
    cpp_type* __restrict values = _alloc_scratch_values<cpp_type>(col_size);

    for (size_t i = 0; i < col_size; i++) {
        // unscaled number must be encoded as two's complement using big-endian byte order (the most significant byte
        // is the zeroth element). See https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#decimal
        values[i] = BitUtil::big_endian<cpp_type>(data_col[i]);
    }

    static_assert(sizeof(::parquet::FixedLenByteArray) == sizeof(uint64_t));
    static_assert(alignof(::parquet::FixedLenByteArray) <= alignof(uint64_t));
    const size_t min_flba_slots = std::max<size_t>(1, col_size);
    if (UNLIKELY(_scratch_flba.size() < min_flba_slots)) {
        _scratch_flba.resize(min_flba_slots);
    }
    auto* __restrict flba_values = reinterpret_cast<::parquet::FixedLenByteArray*>(_scratch_flba.data());

    size_t padding = sizeof(cpp_type) - ParquetUtils::decimal_precision_to_byte_count(type_desc.precision);
    for (size_t i = 0; i < col_size; i++) {
        flba_values[i].ptr = reinterpret_cast<const uint8_t*>(values + i) + padding;
    }

    write_leaf_callback(LevelBuilderResult{
            .num_levels = ctx._num_levels,
            .def_levels = def_levels,
            .rep_levels = rep_levels ? rep_levels->data() : nullptr,
            .values = reinterpret_cast<uint8_t*>(flba_values),
            .null_bitset = null_bitset,
    });

    return Status::OK();
}

Status LevelBuilder::_write_date_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                              const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                              const CallbackFunction& write_leaf_callback) {
    const auto* __restrict data_col = get_raw_data_column<TYPE_DATE>(col);
    const auto* null_col = get_raw_null_column(col);
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    int32_t* __restrict values = _alloc_scratch_values<int32_t>(col_size);
    for (size_t i = 0; i < col_size; i++) {
        values[i] = data_col[i]._julian - date::UNIX_EPOCH_JULIAN;
    }

    write_leaf_callback(LevelBuilderResult{
            .num_levels = ctx._num_levels,
            .def_levels = def_levels,
            .rep_levels = rep_levels ? rep_levels->data() : nullptr,
            .values = reinterpret_cast<uint8_t*>(values),
            .null_bitset = null_bitset,
    });

    return Status::OK();
}

Status LevelBuilder::_write_time_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                              const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                              const CallbackFunction& write_leaf_callback) {
    const auto* __restrict data_col = get_raw_data_column<TYPE_TIME>(col);
    const auto* null_col = get_raw_null_column(col);
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    int64_t* __restrict values = _alloc_scratch_values<int64_t>(col_size);
    for (size_t i = 0; i < col_size; i++) {
        values[i] = data_col[i] * 1000000;
    }

    write_leaf_callback(LevelBuilderResult{
            .num_levels = ctx._num_levels,
            .def_levels = def_levels,
            .rep_levels = rep_levels ? rep_levels->data() : nullptr,
            .values = reinterpret_cast<uint8_t*>(values),
            .null_bitset = null_bitset,
    });

    return Status::OK();
}

template <bool use_int96_timestamp_encoding>
Status LevelBuilder::_write_datetime_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                                  const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                                  const CallbackFunction& write_leaf_callback) {
    const auto* __restrict data_col = get_raw_data_column<TYPE_DATETIME>(col);
    const auto* null_col = get_raw_null_column(col);
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    using cpp_type = std::conditional_t<use_int96_timestamp_encoding, ::parquet::Int96, int64_t>;
    cpp_type* __restrict values = _alloc_scratch_values<cpp_type>(col_size);

    // INT96 stores UTC: a value is shifted by the offset in force at 00:00 of its day read as UTC.
    // INT64 with isAdjustedToUTC=true stores UTC epoch microseconds converted from session local time;
    // INT64 with isAdjustedToUTC=false stores the wall clock as-is.
    if constexpr (use_int96_timestamp_encoding) {
        int64_t fixed_offset = 0;
        bool use_per_row_offsets = false;
        if (UNLIKELY(_scratch_day_seconds.size() < col_size)) {
            _scratch_day_seconds.resize(col_size);
        }
        int64_t* __restrict day_seconds = _scratch_day_seconds.data();
        int64_t lo = std::numeric_limits<int64_t>::max();
        int64_t hi = std::numeric_limits<int64_t>::min();
        for (size_t i = 0; i < col_size; i++) {
            if (null_col == nullptr || !null_col[i]) {
                day_seconds[i] =
                        (static_cast<int64_t>(timestamp::to_julian(data_col[i]._timestamp)) - date::UNIX_EPOCH_JULIAN) *
                        SECS_PER_DAY;
                lo = std::min(lo, day_seconds[i]);
                hi = std::max(hi, day_seconds[i]);
            }
        }
        auto& offset_cache = _get_tz_offset_cache();
        if (lo <= hi && !offset_cache.uniform_offset_for_unix(lo, hi, _ctz, &fixed_offset)) {
            use_per_row_offsets = true;
            if (UNLIKELY(_scratch_tz_offsets.size() < col_size)) {
                _scratch_tz_offsets.resize(col_size);
            }
            offset_cache.offsets_for_unix(day_seconds, null_col, col_size, _ctz, _scratch_tz_offsets.data());
        }
        const int64_t* __restrict tz_offsets = _scratch_tz_offsets.data();
        for (size_t i = 0; i < col_size; i++) {
            Timestamp timestamp = data_col[i]._timestamp;
            timestamp = timestamp::sub<TimeUnit::SECOND>(timestamp, use_per_row_offsets ? tz_offsets[i] : fixed_offset);
            auto date = reinterpret_cast<int32_t*>(&values[i].value[2]);
            auto nanosecond = reinterpret_cast<int64_t*>(&values[i].value[0]);
            *date = timestamp::to_julian(timestamp);
            *nanosecond = timestamp::to_time(timestamp) * 1000;
        }
    } else {
        const auto& logical_type = node->logical_type();
        const bool convert_int64_to_utc =
                logical_type != nullptr && logical_type->is_timestamp() &&
                std::static_pointer_cast<const ::parquet::TimestampLogicalType>(logical_type)->is_adjusted_to_utc() &&
                (_ctz != cctz::utc_time_zone());
        if (convert_int64_to_utc) {
            auto& offset_cache = _get_tz_offset_cache();
            for (size_t i = 0; i < col_size; i++) {
                if (null_col != nullptr && null_col[i]) {
                    values[i] = 0;
                    continue;
                }
                int year, month, day, hour, minute, second, usec;
                data_col[i].to_timestamp(&year, &month, &day, &hour, &minute, &second, &usec);
                int64_t unix_second = offset_cache.unix_for_civil(data_col[i].to_unix_second(), year, month, day, hour,
                                                                  minute, second, _ctz);
                values[i] = unix_second * USECS_PER_SEC + usec;
            }
        } else {
            for (size_t i = 0; i < col_size; i++) {
                Timestamp timestamp = data_col[i]._timestamp;
                int64_t value = timestamp::to_julian(timestamp);
                value *= USECS_PER_DAY;
                value += timestamp::to_time(timestamp);
                value -= timestamp::UNIX_EPOCH_SECONDS * USECS_PER_SEC;
                values[i] = value;
            }
        }
    }

    write_leaf_callback(LevelBuilderResult{
            .num_levels = ctx._num_levels,
            .def_levels = def_levels,
            .rep_levels = rep_levels ? rep_levels->data() : nullptr,
            .values = reinterpret_cast<uint8_t*>(values),
            .null_bitset = null_bitset,
    });

    return Status::OK();
}

template <LogicalType lt>
Status LevelBuilder::_write_byte_array_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                                    const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                                    const CallbackFunction& write_leaf_callback) {
    const auto* data_col = down_cast<const RunTimeColumnType<lt>*>(ColumnHelper::get_data_column(col.get()));
    const auto* null_col = get_raw_null_column(col);
    const auto& vo = data_col->get_offset();
    auto vb = data_col->get_immutable_bytes();
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    auto* __restrict values = _alloc_scratch_values<::parquet::ByteArray>(col_size);

    vo.visit_storage([&](const auto& offsets_buf) {
        const auto* __restrict offsets = offsets_buf.data();
        const auto* __restrict base_ptr = reinterpret_cast<const uint8_t*>(vb.data());
        for (size_t i = 0; i < col_size; i++) {
            values[i].len = static_cast<uint32_t>(offsets[i + 1] - offsets[i]);
            values[i].ptr = base_ptr + offsets[i];
        }
    });

    write_leaf_callback(LevelBuilderResult{
            .num_levels = ctx._num_levels,
            .def_levels = def_levels,
            .rep_levels = rep_levels ? rep_levels->data() : nullptr,
            .values = reinterpret_cast<uint8_t*>(values),
            .null_bitset = null_bitset,
    });

    return Status::OK();
}

Status LevelBuilder::_write_array_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                               const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                               const CallbackFunction& write_leaf_callback) {
    // <list-repetition> group <name> (LIST) {
    //     repeated group list {
    //             <element-repetition> <element-type> element;
    //     }
    // }

    DCHECK(type_desc.type == TYPE_ARRAY);
    auto outer_node = std::static_pointer_cast<::parquet::schema::GroupNode>(node);
    auto mid_node = std::static_pointer_cast<::parquet::schema::GroupNode>(outer_node->field(0));
    auto inner_node = mid_node->field(0);

    auto* null_col = get_raw_null_column(col);
    auto* array_col = down_cast<const ArrayColumn*>(ColumnHelper::get_data_column(col.get()));
    const auto& elements = array_col->elements_column();
    const auto offsets = array_col->offsets_column()->immutable_data();
    ElementSelection selection(offsets.data(), col->size(), elements->size());

    size_t num_levels_upper_bound = ctx._num_levels + elements->size();
    auto def_levels = std::make_shared<std::vector<int16_t>>(num_levels_upper_bound,
                                                             ctx._max_def_level + node->is_optional() + 1);
    auto rep_levels = std::make_shared<std::vector<int16_t>>(num_levels_upper_bound, ctx._max_rep_level + 1);

    size_t num_levels = 0; // pointer to def/rep levels
    int offset = 0;        // pointer to current column
    for (auto i = 0; i < ctx._num_levels; i++) {
        auto def_level = ctx._def_levels ? (*ctx._def_levels)[i] : 0;
        auto rep_level = ctx._rep_levels ? (*ctx._rep_levels)[i] : 0;

        // already null in parent column
        if (def_level < ctx._repeated_ancestor_def_level) {
            (*def_levels)[num_levels] = def_level;
            (*rep_levels)[num_levels] = rep_level;

            num_levels++;
            continue;
        }

        auto array_size = offsets[offset + 1] - offsets[offset];
        auto array_is_null = (def_level < ctx._max_def_level || (null_col != nullptr && null_col[offset]));

        // null in current array_column, or undefined because of a null ancestor.
        // Its elements, if any, have no slot in parquet.
        if (array_is_null) {
            selection.skip(offset);
            (*def_levels)[num_levels] = def_level;
            (*rep_levels)[num_levels] = rep_level;

            num_levels++;
            offset++;
            continue;
        }

        // not null but empty array
        if (array_size == 0) {
            (*def_levels)[num_levels] = def_level + node->is_optional();
            (*rep_levels)[num_levels] = rep_level;

            num_levels++;
            offset++;
            continue;
        }

        // not null and non-empty array
        selection.select(offset);
        (*rep_levels)[num_levels] = rep_level;
        num_levels += array_size;
        offset++;
    }

    DCHECK(col->size() == offset);

    def_levels->resize(num_levels);
    rep_levels->resize(num_levels);
    LevelBuilderContext derived_ctx(def_levels->size(), def_levels, rep_levels,
                                    ctx._max_def_level + node->is_optional() + 1, ctx._max_rep_level + 1,
                                    ctx._max_def_level + node->is_optional() + 1);

    return _write_column_chunk(derived_ctx, type_desc.children[0], inner_node, selection.apply(elements),
                               write_leaf_callback);
}

Status LevelBuilder::_write_map_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                             const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                             const CallbackFunction& write_leaf_callback) {
    // <map-repetition> group <name> (MAP) {
    //     repeated group key_value {
    //             required <key-type> key;
    //             <value-repetition> <value-type> value;
    //     }
    // }

    DCHECK(type_desc.type == TYPE_MAP);
    auto outer_node = std::static_pointer_cast<::parquet::schema::GroupNode>(node);
    auto mid_node = std::static_pointer_cast<::parquet::schema::GroupNode>(outer_node->field(0));
    auto key_node = mid_node->field(0);
    auto value_node = mid_node->field(1);

    auto* null_col = get_raw_null_column(col);
    auto* map_col = down_cast<const MapColumn*>(ColumnHelper::get_data_column(col.get()));
    const auto& keys = map_col->keys_column();
    const auto& values = map_col->values_column();
    const auto offsets = map_col->offsets_column()->immutable_data();
    ElementSelection selection(offsets.data(), col->size(), keys->size());

    size_t num_levels_upper_bound = ctx._num_levels + keys->size();
    auto def_levels = std::make_shared<std::vector<int16_t>>(num_levels_upper_bound,
                                                             ctx._max_def_level + node->is_optional() + 1);
    auto rep_levels = std::make_shared<std::vector<int16_t>>(num_levels_upper_bound, ctx._max_rep_level + 1);

    size_t num_levels = 0; // pointer to def/rep levels
    int offset = 0;        // pointer to current column
    for (auto i = 0; i < ctx._num_levels; i++) {
        auto def_level = ctx._def_levels ? (*ctx._def_levels)[i] : 0;
        auto rep_level = ctx._rep_levels ? (*ctx._rep_levels)[i] : 0;

        if (def_level < ctx._repeated_ancestor_def_level) {
            (*def_levels)[num_levels] = def_level;
            (*rep_levels)[num_levels] = rep_level;

            num_levels++;
            continue;
        }

        // null in current map_column, or undefined because of a null ancestor.
        // Its entries, if any, have no slot in parquet.
        if (def_level < ctx._max_def_level || (null_col != nullptr && null_col[offset])) {
            selection.skip(offset);
            (*def_levels)[num_levels] = def_level;
            (*rep_levels)[num_levels] = rep_level;

            num_levels++;
            offset++;
            continue;
        }

        auto map_size = offsets[offset + 1] - offsets[offset];
        if (map_size == 0) {
            (*def_levels)[num_levels] = def_level + node->is_optional();
            (*rep_levels)[num_levels] = rep_level;

            num_levels++;
            offset++;
            continue;
        }

        selection.select(offset);
        (*rep_levels)[num_levels] = rep_level;
        num_levels += map_size;
        offset++;
    }

    DCHECK(col->size() == offset);

    ColumnPtr selected_keys = selection.apply(keys);
    if (UNLIKELY(selected_keys->has_null())) {
        return Status::NotSupported("Does not support to write map value of null key");
    }

    def_levels->resize(num_levels);
    rep_levels->resize(num_levels);
    LevelBuilderContext derived_ctx(def_levels->size(), def_levels, rep_levels,
                                    ctx._max_def_level + node->is_optional() + 1, ctx._max_rep_level + 1,
                                    ctx._max_def_level + node->is_optional() + 1);

    RETURN_IF_ERROR(
            _write_column_chunk(derived_ctx, type_desc.children[0], key_node, selected_keys, write_leaf_callback));
    RETURN_IF_ERROR(_write_column_chunk(derived_ctx, type_desc.children[1], value_node, selection.apply(values),
                                        write_leaf_callback));
    return Status::OK();
}

Status LevelBuilder::_write_struct_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                                const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                                const CallbackFunction& write_leaf_callback) {
    DCHECK(type_desc.type == TYPE_STRUCT);
    auto struct_node = std::static_pointer_cast<::parquet::schema::GroupNode>(node);

    auto* null_col = get_raw_null_column(col);
    auto* data_col = ColumnHelper::get_data_column(col.get());
    auto* struct_col = down_cast<const StructColumn*>(data_col);

    // Use the rep_levels in the context from caller since node is primitive.
    auto rep_levels = ctx._rep_levels;
    auto def_levels = _make_def_levels(ctx, node, null_col, col->size());

    LevelBuilderContext derived_ctx(def_levels->size(), def_levels, rep_levels,
                                    ctx._max_def_level + node->is_optional(), ctx._max_rep_level,
                                    ctx._repeated_ancestor_def_level);

    for (size_t i = 0; i < type_desc.children.size(); i++) {
        ASSIGN_OR_RETURN(auto sub_col, struct_col->field_column(type_desc.field_names[i]));
        RETURN_IF_ERROR(_write_column_chunk(derived_ctx, type_desc.children[i], struct_node->field(i), sub_col,
                                            write_leaf_callback));
    }
    return Status::OK();
}

Status LevelBuilder::_write_json_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                              const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                              const CallbackFunction& write_leaf_callback) {
    const auto* data_col = down_cast<const JsonColumn*>(ColumnHelper::get_data_column(col.get()));
    const auto* null_col = get_raw_null_column(col);
    const size_t col_size = col->size();

    // Use the rep_levels in the context from caller since node is primitive.
    auto& rep_levels = ctx._rep_levels;
    int16_t* def_levels = _make_leaf_def_levels(ctx, node, null_col, col_size);
    uint8_t* null_bitset = _make_leaf_null_bitset(ctx, null_col, col_size);

    auto* __restrict values = _alloc_scratch_values<::parquet::ByteArray>(col_size);

    std::vector<std::string> datas;
    datas.reserve(col_size);
    for (size_t i = 0; i < col_size; i++) {
        auto json_value = data_col->get_object(i);
        datas.emplace_back(json_value->to_string_uncheck());
        const std::string& v = datas.back();
        values[i].len = static_cast<uint32_t>(v.size());
        values[i].ptr = reinterpret_cast<const uint8_t*>(v.c_str());
    }

    write_leaf_callback(LevelBuilderResult{
            .num_levels = ctx._num_levels,
            .def_levels = def_levels,
            .rep_levels = rep_levels ? rep_levels->data() : nullptr,
            .values = reinterpret_cast<uint8_t*>(values),
            .null_bitset = null_bitset,
    });

    return Status::OK();
}

Status LevelBuilder::_write_variant_column_chunk(const LevelBuilderContext& ctx, const TypeDescriptor& type_desc,
                                                 const ::parquet::schema::NodePtr& node, const ColumnPtr& col,
                                                 const CallbackFunction& write_leaf_callback) {
    DCHECK(type_desc.type == TYPE_VARIANT);

    auto variant_node = std::static_pointer_cast<::parquet::schema::GroupNode>(node);
    auto* null_col = get_raw_null_column(col);
    auto* data_col = ColumnHelper::get_data_column(col.get());
    auto* variant_col = down_cast<const VariantColumn*>(data_col);

    auto rep_levels = ctx._rep_levels;
    auto def_levels = _make_def_levels(ctx, node, null_col, col->size());

    LevelBuilderContext derived_ctx(def_levels->size(), def_levels, rep_levels,
                                    ctx._max_def_level + node->is_optional(), ctx._max_rep_level,
                                    ctx._repeated_ancestor_def_level);

    int metadata_index = -1;
    int value_index = -1;
    for (int i = 0; i < variant_node->field_count(); ++i) {
        const auto& child = variant_node->field(i);
        if (child->name() == "metadata") {
            metadata_index = i;
        } else if (child->name() == "value") {
            value_index = i;
        }
    }

    if (metadata_index < 0 || value_index < 0) {
        return Status::NotSupported("Variant parquet schema requires 'metadata' and 'value' fields");
    }

    auto write_binary_leaf = [&](const ::parquet::schema::NodePtr& child_node, bool write_metadata) -> Status {
        const size_t col_size = col->size();
        int16_t* child_def_levels = _make_leaf_def_levels(derived_ctx, child_node, null_col, col_size);
        uint8_t* null_bitset = _make_leaf_null_bitset(derived_ctx, null_col, col_size);

        auto* __restrict values = _alloc_scratch_values<::parquet::ByteArray>(col_size);
        std::vector<std::string> datas;
        datas.reserve(col_size);

        for (size_t i = 0; i < col_size; ++i) {
            VariantRowValue variant_buffer;
            const VariantRowValue* variant = variant_col->get_row_value(i, &variant_buffer);

            if (variant == nullptr) {
                datas.emplace_back();
            } else {
                std::string_view slice = write_metadata ? variant->get_metadata().raw() : variant->get_value().raw();
                datas.emplace_back(slice);
            }
            const std::string& data = datas.back();
            values[i].len = static_cast<uint32_t>(data.size());
            values[i].ptr = reinterpret_cast<const uint8_t*>(data.data());
        }

        write_leaf_callback(LevelBuilderResult{
                .num_levels = derived_ctx._num_levels,
                .def_levels = child_def_levels,
                .rep_levels = derived_ctx._rep_levels ? derived_ctx._rep_levels->data() : nullptr,
                .values = reinterpret_cast<uint8_t*>(values),
                .null_bitset = null_bitset,
        });
        return Status::OK();
    };

    RETURN_IF_ERROR(write_binary_leaf(variant_node->field(metadata_index), true));
    RETURN_IF_ERROR(write_binary_leaf(variant_node->field(value_index), false));
    return Status::OK();
}

// Bit-pack null column into an LSB-first bitmap into reusable scratch storage. Note the 0/1 values are flipped.
uint8_t* LevelBuilder::_make_leaf_null_bitset(const LevelBuilderContext& ctx, const uint8_t* nulls,
                                              const size_t col_size) {
    const size_t num_bytes = (col_size + 7) / 8;
    const size_t alloc_bytes = std::max<size_t>(1, num_bytes);
    if (ctx._repeated_ancestor_def_level == ctx._max_def_level) {
        if (nulls == nullptr) {
            return nullptr;
        }

        if (UNLIKELY(_scratch_null_bitset.size() < alloc_bytes)) {
            _scratch_null_bitset.resize(alloc_bytes);
        }
        uint8_t* __restrict bitset = _scratch_null_bitset.data();
#ifdef __AVX2__
        {
            const __m256i zero_vec = _mm256_setzero_si256();
            size_t i = 0;
            // cmpeq_epi8 yields 0xFF where the input byte is 0 (i.e. NOT null);
            // movemask_epi8 packs those MSB-bits into a 32-bit bitset directly,
            // which matches the (1 - nulls[i]) << (i & 7) pattern below.
            for (; i + 32 <= col_size; i += 32) {
                __m256i nulls_vec = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(nulls + i));
                __m256i not_null = _mm256_cmpeq_epi8(nulls_vec, zero_vec);
                uint32_t mask = _mm256_movemask_epi8(not_null);
                std::memcpy(bitset + (i >> 3), &mask, sizeof(mask));
            }
            if (i < col_size) {
                std::memset(bitset + (i >> 3), 0, num_bytes - (i >> 3));
                for (; i < col_size; i++) {
                    bitset[i >> 3] |= (1 - nulls[i]) << (i & 0b111);
                }
            }
        }
#elif defined(__ARM_NEON) && defined(__aarch64__)
        {
            // NEON lacks movemask, so AND with per-lane bit weights and reduce
            // via three pairwise adds to pack 8 bytes -> 1 bitset byte.
            const uint8x8_t zero_vec = vdup_n_u8(0);
            const uint8x8_t bit_mask = {1, 2, 4, 8, 16, 32, 64, 128};
            size_t i = 0;
            for (; i + 8 <= col_size; i += 8) {
                uint8x8_t nulls_vec = vld1_u8(nulls + i);
                uint8x8_t not_null = vceq_u8(nulls_vec, zero_vec);
                uint8x8_t masked = vand_u8(not_null, bit_mask);
                uint8x8_t sum1 = vpadd_u8(masked, masked);
                uint8x8_t sum2 = vpadd_u8(sum1, sum1);
                uint8x8_t sum3 = vpadd_u8(sum2, sum2);
                bitset[i >> 3] = vget_lane_u8(sum3, 0);
            }
            if (i < col_size) {
                bitset[i >> 3] = 0;
                for (; i < col_size; i++) {
                    bitset[i >> 3] |= (1 - nulls[i]) << (i & 0b111);
                }
            }
        }
#else
        if (num_bytes > 0) {
            std::memset(bitset, 0, num_bytes);
        }
        for (size_t i = 0; i < col_size; i++) {
            bitset[i >> 3] |= (1 - nulls[i]) << (i & 0b111);
        }
#endif
        return bitset;
    }

    // slow path
    if (UNLIKELY(_scratch_null_bitset.size() < alloc_bytes)) {
        _scratch_null_bitset.resize(alloc_bytes);
    }
    uint8_t* __restrict bitset = _scratch_null_bitset.data();
    std::memset(bitset, 0, alloc_bytes);
    size_t col_offset = 0;
    for (size_t i = 0; i < static_cast<size_t>(ctx._num_levels); i++) {
        int16_t level = ctx._def_levels ? (*ctx._def_levels)[i] : 0;
        if (level < ctx._repeated_ancestor_def_level) {
            continue;
        }
        uint8_t is_null = nulls != nullptr ? nulls[col_offset] : 0;
        is_null |= (level < ctx._max_def_level); // undefined but having a slot in leaf column
        bitset[col_offset >> 3] |= (1 - is_null) << (col_offset & 0b111);
        col_offset++;
    }
    DCHECK(col_size == col_offset);
    return bitset;
}

int16_t* LevelBuilder::_make_leaf_def_levels(const LevelBuilderContext& ctx, const ::parquet::schema::NodePtr& node,
                                             const uint8_t* nulls, const size_t col_size) {
    DCHECK(!node->is_repeated());
    if (node->is_required()) {
        return ctx._def_levels ? ctx._def_levels->data() : nullptr;
    }

    const size_t num_levels = static_cast<size_t>(ctx._num_levels);
    const size_t alloc_levels = std::max<size_t>(1, num_levels);
    if (ctx._max_def_level == 0) {
        if (nulls == nullptr) {
            if (UNLIKELY(_all_ones_def_levels.size() < alloc_levels)) {
                _all_ones_def_levels.resize(alloc_levels, 1);
            }
            return _all_ones_def_levels.data();
        }

        DCHECK(ctx._max_rep_level == 0);
        if (UNLIKELY(_leaf_def_levels.size() < alloc_levels)) {
            _leaf_def_levels.resize(alloc_levels);
        }
        int16_t* __restrict dst = _leaf_def_levels.data();
        size_t i = 0;
#ifdef __AVX2__
        const __m256i ones_8 = _mm256_set1_epi8(1);
        for (; i + 32 <= num_levels; i += 32) {
            __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(nulls + i));
            __m256i diff = _mm256_sub_epi8(ones_8, v);
            __m128i lo8 = _mm256_castsi256_si128(diff);
            __m128i hi8 = _mm256_extracti128_si256(diff, 1);
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i), _mm256_cvtepi8_epi16(lo8));
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i + 16), _mm256_cvtepi8_epi16(hi8));
        }
#elif defined(__ARM_NEON) && defined(__aarch64__)
        const int8x16_t ones_8 = vdupq_n_s8(1);
        for (; i + 16 <= num_levels; i += 16) {
            int8x16_t v = vreinterpretq_s8_u8(vld1q_u8(nulls + i));
            int8x16_t diff = vsubq_s8(ones_8, v);
            vst1q_s16(dst + i, vmovl_s8(vget_low_s8(diff)));
            vst1q_s16(dst + i + 8, vmovl_s8(vget_high_s8(diff)));
        }
#endif
        for (; i < num_levels; i++) {
            dst[i] = static_cast<int16_t>(1 - nulls[i]);
        }
        return dst;
    }

    DCHECK(ctx._def_levels != nullptr);
    if (UNLIKELY(_leaf_def_levels.size() < alloc_levels)) {
        _leaf_def_levels.resize(alloc_levels);
    }
    const int16_t* __restrict src = ctx._def_levels->data();
    int16_t* __restrict dst = _leaf_def_levels.data();

    size_t col_offset = 0;
    size_t level_offset = 0;
    if (nulls != nullptr) {
        while (level_offset < num_levels && col_offset < col_size) {
            int16_t level = src[level_offset];
            uint8_t defined = (level == ctx._max_def_level);
            uint8_t not_null = defined & (1 - nulls[col_offset]);
            level += not_null;
            dst[level_offset] = level;
            col_offset += (level >= ctx._repeated_ancestor_def_level);
            level_offset++;
        }
    } else {
        while (level_offset < num_levels && col_offset < col_size) {
            int16_t level = src[level_offset];
            uint8_t defined = (level == ctx._max_def_level);
            level += defined;
            dst[level_offset] = level;
            col_offset += (level >= ctx._repeated_ancestor_def_level);
            level_offset++;
        }
    }
    if (level_offset < num_levels) {
        std::memcpy(dst + level_offset, src + level_offset, (num_levels - level_offset) * sizeof(int16_t));
    }
    DCHECK(col_offset == col_size);
    return dst;
}

// Make definition levels in terms of repetition and nullity.
// node could be primitive, or group node denoting struct.
std::shared_ptr<std::vector<int16_t>> LevelBuilder::_make_def_levels(const LevelBuilderContext& ctx,
                                                                     const ::parquet::schema::NodePtr& node,
                                                                     const uint8_t* nulls,
                                                                     const size_t col_size) const {
    DCHECK(!node->is_repeated());
    if (node->is_required()) {
        // For required node, use the def_levels in the context from caller.
        return ctx._def_levels;
    }

    if (ctx._max_def_level == 0) {
        auto def_levels = std::make_shared<std::vector<int16_t>>(ctx._num_levels, 1); // assume not-null first
        if (nulls == nullptr) {                                                       // column has no null
            return def_levels;
        }

        DCHECK(ctx._max_rep_level == 0);
        for (size_t i = 0; i < ctx._num_levels; i++) { // nulls.size() == ctx._num_levels
            // decrement def_levels for null entries
            (*def_levels)[i] -= nulls[i];
        }

        return def_levels;
    }

    DCHECK(ctx._def_levels != nullptr);
    auto def_levels = std::make_shared<std::vector<int16_t>>(*ctx._def_levels);

    int col_offset = 0;
    int level_offset = 0;
    if (nulls != nullptr) {
        while (level_offset < ctx._num_levels && col_offset < col_size) {
            auto& level = (*def_levels)[level_offset];
            uint8_t defined = (level == ctx._max_def_level);
            uint8_t not_null = defined & (1 - nulls[col_offset]);
            level += not_null;
            col_offset += (level >= ctx._repeated_ancestor_def_level);
            level_offset++;
        }
    } else {
        while (level_offset < ctx._num_levels && col_offset < col_size) {
            auto& level = (*def_levels)[level_offset];
            uint8_t defined = (level == ctx._max_def_level);
            uint8_t not_null = defined;
            level += not_null;
            col_offset += (level >= ctx._repeated_ancestor_def_level);
            level_offset++;
        }
    }
    DCHECK(col_offset == col_size);

    return def_levels;
}

} // namespace starrocks::parquet
