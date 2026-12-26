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

#include "formats/parquet/parquet_file_writer.h"

#include <arrow/io/memory.h>
#include <gtest/gtest.h>
#include <parquet/column_page.h>
#include <parquet/column_reader.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>

#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <memory>
#include <mutex>
#include <new>
#include <random>
#include <thread>

#include "base/testutil/assert.h"
#include "base/time/timezone_utils.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "common/config_exec_fwd.h"
#include "common/thread/threadpool.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/parquet/chunk_writer.h"
#include "formats/parquet/file_reader.h"
#include "formats/parquet/level_builder.h"
#include "formats/parquet/parquet_test_util/util.h"
#include "fs/fs.h"
#include "fs/fs_memory.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "testutil/type_test_helper.h"

namespace starrocks::formats {

class ParquetFileWriterTest : public testing::Test {
public:
    void SetUp() override {
        _runtime_state = _pool.add(new RuntimeState(TQueryGlobals()));
        _writer_options = std::make_shared<ParquetWriterOptions>();
        auto output_file = _fs.new_writable_file(_file_path).value();
        _output_stream = std::make_unique<parquet::ParquetOutputStream>(std::move(output_file));
    }

    void TearDown() override {}

protected:
    HdfsScannerContext _scanner_ctx;
    HdfsScannerContext* _create_scan_context(const std::vector<TypeDescriptor>& type_descs,
                                             const std::vector<std::string>& column_names = {}) {
        auto ctx = _pool.add(new HdfsScannerContext());

        ctx->format_scan_context.lazy_column_coalesce_counter = &_lazy_column_coalesce_counter;

        std::vector<parquet::Utils::SlotDesc> slot_descs;
        for (size_t i = 0; i < type_descs.size(); ++i) {
            auto col_name = i < column_names.size() ? column_names[i] : type_descs[i].debug_string();
            slot_descs.push_back({col_name, type_descs[i]});
        }
        slot_descs.push_back({""});

        TupleDescriptor* tuple_desc =
                parquet::Utils::create_tuple_descriptor(_runtime_state, &_pool, slot_descs.data());
        parquet::Utils::make_column_info_vector(tuple_desc, &ctx->format_scan_context.materialized_columns);
        ctx->slot_descs = tuple_desc->slots();
        ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
        auto* scan_range = _create_scan_range(_file_path, file_size);
        // Inject the per-file DEK on the scan range, as the FE planner would for an encrypted
        // Iceberg file, so the reader can decrypt the footer and pages. Mutate before assigning:
        // HdfsScannerContext::scan_range is a const pointer.
        if (!_read_dek.empty()) {
            TParquetEncryptionInfo enc_info;
            enc_info.__set_file_dek(_read_dek);
            // Required, not optional: the writer applies the AAD prefix and withholds it from the
            // file (disable_aad_prefix_storage), so the reader can only get it from here -- exactly
            // as FE supplies it from the Iceberg key_metadata in production.
            if (!_read_aad_prefix.empty()) {
                enc_info.__set_aad_prefix(_read_aad_prefix);
            }
            scan_range->__set_parquet_encryption_info(enc_info);
        }
        ctx->scan_range = scan_range;
        ctx->format_scan_context.parquet_encryption_info =
                scan_range->__isset.parquet_encryption_info ? &scan_range->parquet_encryption_info : nullptr;
        ctx->format_scan_context.scan_range_offset = ctx->scan_range->offset;
        ctx->format_scan_context.scan_range_length = ctx->scan_range->length;
        ctx->format_scan_context.timezone = "Asia/Shanghai";
        ctx->format_scan_context.stats = &_hdfs_stats;
        ctx->format_scan_context.predicate_tree = &ctx->predicates.predicate_tree;

        return ctx;
    }

    THdfsScanRange* _create_scan_range(const std::string& file_path, size_t file_length) {
        auto* scan_range = _pool.add(new THdfsScanRange());
        scan_range->relative_path = file_path;
        scan_range->file_length = file_length;
        scan_range->offset = 4;
        scan_range->length = file_length;

        return scan_range;
    }

    static std::vector<std::string> _make_type_names(const std::vector<TypeDescriptor>& type_descs) {
        std::vector<std::string> names;
        for (auto& desc : type_descs) {
            names.push_back(desc.debug_string());
        }
        return names;
    }

    ChunkPtr _read_chunk(const std::vector<TypeDescriptor>& type_descs) {
        auto ctx = _create_scan_context(type_descs);
        ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(_file_path));
        ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
        auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);

        auto st = file_reader->init(&ctx->format_scan_context);
        if (!st.ok()) {
            std::cout << st.to_string() << std::endl;
            return nullptr;
        }

        auto read_chunk = std::make_shared<Chunk>();
        for (auto type_desc : type_descs) {
            auto col = ColumnHelper::create_column(type_desc, true);
            read_chunk->append_column(std::move(col), read_chunk->num_columns());
        }

        EXPECT_OK(file_reader->get_next(&read_chunk));
        return read_chunk;
    }

    // Drains the reader instead of taking a single chunk. _read_chunk calls get_next() once, which is
    // enough for the small single-row-group files most tests write, but returns only the first row
    // group when a test deliberately forces several.
    ChunkPtr _read_all_rows(const std::vector<TypeDescriptor>& type_descs,
                            const std::vector<std::string>& column_names = {}) {
        auto ctx = _create_scan_context(type_descs, column_names);
        ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(_file_path));
        ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
        auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);

        auto st = file_reader->init(&ctx->format_scan_context);
        if (!st.ok()) {
            std::cout << st.to_string() << std::endl;
            return nullptr;
        }

        auto make_chunk = [&]() {
            auto chunk = std::make_shared<Chunk>();
            for (const auto& type_desc : type_descs) {
                auto col = ColumnHelper::create_column(type_desc, true);
                chunk->append_column(std::move(col), chunk->num_columns());
            }
            return chunk;
        };

        auto all = make_chunk();
        while (true) {
            auto chunk = make_chunk();
            Status read_st = file_reader->get_next(&chunk);
            if (read_st.is_end_of_file()) {
                break;
            }
            if (!read_st.ok()) {
                std::cout << read_st.to_string() << std::endl;
                return nullptr;
            }
            if (chunk->num_rows() == 0) {
                break;
            }
            all->append(*chunk);
        }
        return all;
    }

    StatusOr<std::unique_ptr<ParquetFileWriter>> _create_writer(const std::vector<TypeDescriptor>& type_descs,
                                                                std::vector<bool> nullable = {},
                                                                std::vector<std::string> column_names = {});

    FormatScannerStats _hdfs_stats;
    MemoryFileSystem _fs;
    std::string _file_path{"/dummy_file.parquet"};
    std::unique_ptr<parquet::ParquetOutputStream> _output_stream;
    RuntimeState* _runtime_state = nullptr;
    ObjectPool _pool;
    std::atomic<int> _lazy_column_coalesce_counter = 0;
    std::shared_ptr<ParquetWriterOptions> _writer_options;
    TCompressionType::type _compression_type = TCompressionType::NO_COMPRESSION;
    std::string _read_dek;        // when set, injected as the scan range's per-file DEK on read
    std::string _read_aad_prefix; // when set, injected as the scan range's AAD prefix on read
};

StatusOr<std::unique_ptr<ParquetFileWriter>> ParquetFileWriterTest::_create_writer(
        const std::vector<TypeDescriptor>& type_descs, std::vector<bool> nullable,
        std::vector<std::string> column_names) {
    if (column_names.size() == 0) {
        column_names = _make_type_names(type_descs);
    }
    auto column_evaluators = ColumnSlotIdEvaluator::from_types(type_descs);
    auto writer = std::make_unique<ParquetFileWriter>(
            _file_path, std::move(_output_stream), std::move(column_names), type_descs, std::move(column_evaluators),
            _compression_type, _writer_options, [] {}, std::move(nullable));
    if (Status st = writer->init(); st.ok()) {
        return writer;
    } else {
        return st;
    }
}

TEST_F(ParquetFileWriterTest, TestWriteIntegralTypes) {
    std::vector type_descs{TYPE_TINYINT_DESC, TYPE_SMALLINT_DESC, TYPE_INT_DESC, TYPE_BIGINT_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col0 = ColumnTestHelper::build_nullable_column<int8_t>({INT8_MIN, INT8_MAX, 0, 1});
        auto col1 = ColumnTestHelper::build_nullable_column<int16_t>({INT16_MIN, INT16_MAX, 0, 1});
        auto col2 = ColumnTestHelper::build_nullable_column<int32_t>({INT32_MIN, INT32_MAX, 0, 1});
        auto col3 = ColumnTestHelper::build_nullable_column<int64_t>({INT64_MIN, INT64_MAX, 0, 1});

        chunk->append_column(std::move(col0), 0);
        chunk->append_column(std::move(col1), 1);
        chunk->append_column(std::move(col2), 2);
        chunk->append_column(std::move(col3), 3);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteDecimal) {
    std::vector type_descs{
            TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 5),
            TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 9),
            TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 10),
    };
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col0 = ColumnHelper::create_column(type_descs[0], true);
        std::vector<int32_t> int32_nums{-999999, 999999, 0, 1};
        ASSERT_EQ(col0->append_numbers(int32_nums.data(), int32_nums.size() * sizeof(int32_t)), 4);
        chunk->append_column(std::move(col0), chunk->num_columns());

        auto col1 = ColumnHelper::create_column(type_descs[1], true);
        std::vector<int64_t> int64_nums{-999999999999, 999999999999, 0, 1};
        ASSERT_EQ(col1->append_numbers(int64_nums.data(), int64_nums.size() * sizeof(int64_t)), 4);
        chunk->append_column(std::move(col1), chunk->num_columns());

        auto col2 = ColumnHelper::create_column(type_descs[2], true);
        std::vector<int128_t> int128_nums{-999999999999, 999999999999, 0, 1};
        ASSERT_EQ(col2->append_numbers(int128_nums.data(), int128_nums.size() * sizeof(int128_t)), 4);
        chunk->append_column(std::move(col2), chunk->num_columns());
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteDecimalCompatibleWithHiveReader) {
    std::vector type_descs{
            TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 5),
            TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 9),
            TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 20, 1),
    };
    _writer_options->use_legacy_decimal_encoding = true;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col0 = ColumnHelper::create_column(type_descs[0], true);
        std::vector<int32_t> int32_nums{-999999, 999999, 0, 1};
        ASSERT_EQ(col0->append_numbers(int32_nums.data(), int32_nums.size() * sizeof(int32_t)), 4);
        chunk->append_column(std::move(col0), chunk->num_columns());

        auto col1 = ColumnHelper::create_column(type_descs[1], true);
        std::vector<int64_t> int64_nums{-999999999999, 999999999999, 0, 1};
        ASSERT_EQ(col1->append_numbers(int64_nums.data(), int64_nums.size() * sizeof(int64_t)), 4);
        chunk->append_column(std::move(col1), chunk->num_columns());

        auto col2 = ColumnHelper::create_column(type_descs[2], true);
        std::vector<int128_t> int128_nums{-999999999999, 999999999999, 0, 1};
        ASSERT_EQ(col2->append_numbers(int128_nums.data(), int128_nums.size() * sizeof(int128_t)), 4);
        chunk->append_column(std::move(col2), chunk->num_columns());
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteBoolean) {
    std::vector type_descs{TYPE_BOOLEAN_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_nullable_column<uint8_t>({0, 1, 1, 0}, {1, 0, 1, 0});
        chunk->append_column(std::move(col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteFloat) {
    std::vector type_descs{TYPE_FLOAT_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_nullable_column<float>({0.1, 1.1, 1.2, -99.9}, {1, 0, 1, 0});
        chunk->append_column(std::move(col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteDouble) {
    std::vector type_descs{TYPE_DOUBLE_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_nullable_column<double>({0.1, 1.1, 1.2, -99.9}, {1, 0, 1, 0});
        chunk->append_column(std::move(col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteDate) {
    std::vector type_descs{TYPE_DATE_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        // not-null column
        auto data_column = DateColumn::create();
        {
            Datum datum;
            datum.set_date(DateValue::create(1999, 9, 9));
            data_column->append_datum(datum);
            datum.set_date(DateValue::create(1999, 9, 10));
            data_column->append_datum(datum);
            datum.set_date(DateValue::create(1999, 9, 11));
            data_column->append_datum(datum);
            data_column->append_default();
        }

        auto null_column = ColumnTestHelper::build_column<uint8_t>({1, 0, 1, 0});
        auto nullable_column = NullableColumn::create(std::move(data_column), std::move(null_column));
        chunk->append_column(std::move(nullable_column), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteDatetime) {
    std::vector type_descs{TYPE_DATETIME_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        // not-null column
        auto data_column = TimestampColumn::create();
        {
            Datum datum;
            datum.set_timestamp(TimestampValue::create(2023, 9, 9, 23, 59, 59));
            data_column->append_datum(datum);
            datum.set_timestamp(TimestampValue::create(1999, 9, 10, 1, 1, 1));
            data_column->append_datum(datum);
            datum.set_timestamp(TimestampValue::create(1970, 1, 1, 0, 0, 0));
            data_column->append_datum(datum);
            datum.set_timestamp(TimestampValue::create(1970, 1, 1, 1, 1, 1));
            data_column->append_datum(datum);
        }

        auto null_column = ColumnTestHelper::build_column<uint8_t>({0, 0, 0, 0});
        auto nullable_column = NullableColumn::create(std::move(data_column), std::move(null_column));
        chunk->append_column(std::move(nullable_column), chunk->num_columns());
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteDatetimeCompatibleWithHiveReader) {
    std::vector type_descs{TYPE_DATETIME_DESC};
    _writer_options->use_int96_timestamp_encoding = true;
    _writer_options->time_zone = "Asia/Shanghai";
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        // not-null column
        auto data_column = TimestampColumn::create();
        {
            Datum datum;
            datum.set_timestamp(TimestampValue::create(1999, 9, 9, 0, 0, 0));
            data_column->append_datum(datum);
            datum.set_timestamp(TimestampValue::create(1999, 9, 10, 1, 1, 1));
            data_column->append_datum(datum);
            datum.set_timestamp(TimestampValue::create(1999, 9, 11, 2, 2, 2));
            data_column->append_datum(datum);
            // Daylight Saving Time value
            datum.set_timestamp(TimestampValue::create(1986, 8, 25, 0, 0, 0));
            data_column->append_datum(datum);
            data_column->append_default();
        }

        auto null_column = ColumnTestHelper::build_column<uint8_t>({1, 0, 1, 0, 0});
        auto nullable_column = NullableColumn::create(std::move(data_column), std::move(null_column));
        chunk->append_column(std::move(nullable_column), chunk->num_columns());
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 5);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 5);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

// DATETIME values written as INT96 are shifted to UTC by the offset in force at 00:00 of their day read as UTC (the
// writer's model, kept as is), and as INT64 they are stored as they are, for random values across DST changes and
// null rows, in DST zones and a fixed one.
TEST(ParquetLevelBuilderTest, DatetimeOffsetsMatchReference) {
    std::mt19937_64 rng(37);
    const size_t n = 3000;
    auto data = TimestampColumn::create();
    auto nulls = NullColumn::create();
    for (size_t i = 0; i < n; i++) {
        TimestampValue tv;
        tv.from_unix_second(static_cast<int64_t>(rng() % 4000000000ULL) - 1000000000LL,
                            static_cast<int64_t>(rng() % 1000000));
        data->append(tv);
        nulls->append(i % 9 == 4);
    }
    ColumnPtr column = NullableColumn::create(std::move(data), std::move(nulls));
    const auto& values =
            down_cast<const TimestampColumn*>(down_cast<const NullableColumn*>(column.get())->data_column().get())
                    ->get_data();

    for (const std::string zone : {"America/Los_Angeles", "Europe/London", "Asia/Shanghai", "-03:00"}) {
        cctz::time_zone ctz;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(zone, ctz));
        for (bool int96 : {true, false}) {
            SCOPED_TRACE(zone + (int96 ? " INT96" : " INT64"));
            auto node =
                    int96 ? ::parquet::schema::PrimitiveNode::Make("c0", ::parquet::Repetition::OPTIONAL,
                                                                   ::parquet::Type::INT96)
                          : ::parquet::schema::PrimitiveNode::Make(
                                    "c0", ::parquet::Repetition::OPTIONAL,
                                    ::parquet::LogicalType::Timestamp(false, ::parquet::LogicalType::TimeUnit::MICROS),
                                    ::parquet::Type::INT64);
            parquet::LevelBuilder builder(TYPE_DATETIME_DESC, node, zone, false, int96);
            ASSERT_OK(builder.init());
            bool called = false;
            ASSERT_OK(builder.write(parquet::LevelBuilderContext(n), column, [&](const parquet::LevelBuilderResult& r) {
                called = true;
                for (size_t i = 0; i < n; i++) {
                    if (i % 9 == 4) {
                        continue;
                    }
                    Timestamp ts = values[i].timestamp();
                    if (int96) {
                        int offset = timestamp::get_timezone_offset_by_timestamp(ts, ctz);
                        Timestamp utc = timestamp::sub<TimeUnit::SECOND>(ts, offset);
                        const auto* v = reinterpret_cast<const ::parquet::Int96*>(r.values) + i;
                        ASSERT_EQ(timestamp::to_julian(utc), *reinterpret_cast<const int32_t*>(&v->value[2])) << i;
                        ASSERT_EQ(timestamp::to_time(utc) * 1000, *reinterpret_cast<const int64_t*>(&v->value[0])) << i;
                    } else {
                        int64_t want = static_cast<int64_t>(timestamp::to_julian(ts)) * USECS_PER_DAY +
                                       timestamp::to_time(ts) - timestamp::UNIX_EPOCH_SECONDS * USECS_PER_SEC;
                        ASSERT_EQ(want, reinterpret_cast<const int64_t*>(r.values)[i]) << i;
                    }
                }
            }));
            ASSERT_TRUE(called);
        }
    }
}

TEST_F(ParquetFileWriterTest, TestWriteVarchar) {
    std::vector type_descs{TYPE_VARCHAR_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_nullable_column<Slice>({"hello", "world", "starrocks", "lakehouse"},
                                                                  {1, 0, 1, 0});
        chunk->append_column(std::move(col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteArray) {
    std::vector<TypeDescriptor> type_descs;
    type_descs.push_back(TYPE_ARRAY_INT_DESC);
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    // [1], NULL, [], [2, NULL, 3]
    auto chunk = std::make_shared<Chunk>();
    {
        auto elements_col = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, -99, 3}, {0, 0, 1, 0});
        auto offsets_col = ColumnTestHelper::build_column<uint32_t>({0, 1, 1, 1, 4});
        auto array_col = ArrayColumn::create(std::move(elements_col), std::move(offsets_col));
        auto null_col = ColumnTestHelper::build_column<uint8_t>({0, 1, 0, 0});
        auto nullable_col = NullableColumn::create(std::move(array_col), std::move(null_col));

        chunk->append_column(std::move(nullable_col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteStruct) {
    std::vector<TypeDescriptor> type_descs;
    auto type_int_struct = TypeDescriptor::from_logical_type(TYPE_STRUCT);
    type_int_struct.children = {TYPE_SMALLINT_DESC, TYPE_INT_DESC, TYPE_BIGINT_DESC};
    type_int_struct.field_names = {"a", "b", "c"};
    type_descs.push_back(type_int_struct);

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto nullable_col_a = ColumnTestHelper::build_nullable_column<int16_t>({1, 2, -99, 3}, {0, 0, 1, 0});
        auto nullable_col_b = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, -99, 3}, {0, 0, 1, 0});
        auto nullable_col_c = ColumnTestHelper::build_nullable_column<int64_t>({1, 2, -99, 3}, {0, 0, 1, 0});
        auto null_column = ColumnTestHelper::build_column<uint8_t>({0, 0, 1, 0});

        Columns fields{std::move(nullable_col_a), std::move(nullable_col_b), std::move(nullable_col_c)};
        auto struct_column = StructColumn::create(std::move(fields), std::move(type_int_struct.field_names));
        auto nullable_col = NullableColumn::create(std::move(struct_column), std::move(null_column));

        chunk->append_column(std::move(nullable_col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteMap) {
    // type_descs
    std::vector<TypeDescriptor> type_descs;
    auto type_int_map = TypeDescriptor::from_logical_type(TYPE_MAP);
    type_int_map.children.push_back(TYPE_INT_DESC);
    type_int_map.children.push_back(TYPE_INT_DESC);
    type_descs.push_back(type_int_map);
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    // [1 -> 1], NULL, [], [2 -> 2, 3 -> NULL, 4 -> 4]
    auto chunk = std::make_shared<Chunk>();
    {
        auto key_col = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 3, 4}, {0, 0, 0, 0});
        auto value_col = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, -99, 4}, {0, 0, 1, 0});
        auto offsets_col = ColumnTestHelper::build_column<uint32_t>({0, 1, 1, 1, 4});
        auto null_col = ColumnTestHelper::build_column<uint8_t>({0, 1, 0, 0});

        auto map_col = MapColumn::create(std::move(key_col), std::move(value_col), std::move(offsets_col));
        auto nullable_col = NullableColumn::create(std::move(map_col), std::move(null_col));

        chunk->append_column(std::move(nullable_col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteMapOfNullKey) {
    // type_descs
    std::vector<TypeDescriptor> type_descs;
    auto type_int_map = TypeDescriptor::from_logical_type(TYPE_MAP);
    type_int_map.children.push_back(TYPE_INT_DESC);
    type_int_map.children.push_back(TYPE_INT_DESC);
    type_descs.push_back(type_int_map);
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    // [NULL -> 1], NULL, [], [2 -> 2, 3 -> NULL, 4 -> 4]
    auto chunk = std::make_shared<Chunk>();
    {
        auto key_col = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 3, 4}, {1, 0, 0, 0});
        auto value_col = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, -99, 4}, {0, 0, 1, 0});
        auto offsets_col = ColumnTestHelper::build_column<uint32_t>({0, 1, 1, 1, 4});
        auto null_col = ColumnTestHelper::build_column<uint8_t>({0, 1, 0, 0});

        auto map_col = MapColumn::create(std::move(key_col), std::move(value_col), std::move(offsets_col));
        auto nullable_col = NullableColumn::create(std::move(map_col), std::move(null_col));

        chunk->append_column(std::move(nullable_col), 0);
    }

    // write chunk
    ASSERT_ERROR(writer->write(chunk.get()));
}

TEST_F(ParquetFileWriterTest, TestWriteNestedArray) {
    // type_descs
    std::vector<TypeDescriptor> type_descs;
    auto type_int_array_array = TypeDescriptor::from_logical_type(TYPE_ARRAY);
    type_int_array_array.children.push_back(TYPE_ARRAY_INT_DESC);
    type_descs.push_back(type_int_array_array);
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    // [[1], NULL, [], [2, NULL, 3]], [[4, 5], [6]], NULL
    auto chunk = std::make_shared<Chunk>();
    {
        auto int_col = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, -99, 3, 4, 5, 6}, {0, 0, 1, 0, 0, 0, 0});
        auto offsets_col = ColumnTestHelper::build_column<uint32_t>({0, 1, 1, 1, 4, 6, 7});
        auto array_data_col = ArrayColumn::create(std::move(int_col), std::move(offsets_col));
        auto array_null_col = ColumnTestHelper::build_column<uint8_t>({0, 1, 0, 0, 0, 0});
        auto array_col = NullableColumn::create(std::move(array_data_col), std::move(array_null_col));

        auto array_array_offsets_col = ColumnTestHelper::build_column<uint32_t>({0, 4, 6, 6});
        auto array_array_data_col = ArrayColumn::create(std::move(array_col), std::move(array_array_offsets_col));

        auto array_array_null_col = ColumnTestHelper::build_column<uint8_t>({0, 0, 1});
        auto array_array_col = NullableColumn::create(std::move(array_array_data_col), std::move(array_array_null_col));

        chunk->append_column(std::move(array_array_col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 3);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteVarbinary) {
    std::vector type_descs{TYPE_VARBINARY_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_nullable_column<Slice>({"hello", "world", "starrocks", "lakehouse"},
                                                                  {1, 0, 1, 0});
        chunk->append_column(std::move(col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestAllocatedBytes) {
    std::vector type_descs{TYPE_VARBINARY_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_nullable_column<Slice>({"hello", "world", "starrocks", "lakehouse"},
                                                                  {1, 0, 1, 0});
        chunk->append_column(std::move(col), 0);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    ASSERT_TRUE(writer->get_allocated_bytes() > 0);
    auto result = writer->close();
    ASSERT_TRUE(writer->get_allocated_bytes() == 0);

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 4);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestFlushRowgroup) {
    std::vector type_descs{TYPE_BOOLEAN_DESC};
    _writer_options->rowgroup_size = 1;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_nullable_column<uint8_t>({0, 1, 1, 0}, {1, 0, 1, 0});
        chunk->append_column(std::move(col), 0);
    }

    // write chunk twice
    ASSERT_OK(writer->write(chunk.get()));
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 8);
}

TEST_F(ParquetFileWriterTest, TestWriteWithFieldID) {
    std::vector type_descs{TYPE_BOOLEAN_DESC};
    _writer_options->column_ids = {FileColumnId{1, {}}};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto nullable_column = ColumnTestHelper::build_nullable_column<uint8_t>({0, 1, 1, 0}, {1, 0, 1, 0});
        chunk->append_column(std::move(nullable_column), 0);
    }

    // write chunk twice
    ASSERT_OK(writer->write(chunk.get()));
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 8);
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByName) {
    std::vector type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC};
    _writer_options->collect_column_statistics_by_name = true;
    // One row group per write, so the statistics are merged across row groups.
    _writer_options->rowgroup_size = 1;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"id", "name"}));

    auto make_chunk = [](const std::vector<int32_t>& ids, const std::vector<Slice>& names,
                         const std::vector<uint8_t>& id_nulls, const std::vector<uint8_t>& name_nulls) {
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>(ids, id_nulls), 0);
        chunk->append_column(ColumnTestHelper::build_nullable_column<Slice>(names, name_nulls), 1);
        return chunk;
    };
    ASSERT_OK(writer->write(make_chunk({5, 0, -3, 7}, {"b", "zz", "", "a"}, {0, 1, 0, 0}, {0, 0, 1, 0}).get()));
    ASSERT_OK(writer->write(make_chunk({10, 20}, {"c", "d"}, {0, 0}, {0, 0}).get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 6);
    // No field ids, so the field-id keyed statistics stay unset.
    ASSERT_FALSE(result.file_statistics.column_statistics_by_id.has_value());
    ASSERT_TRUE(result.file_statistics.column_statistics_by_name.has_value());
    const auto& stats = result.file_statistics.column_statistics_by_name.value();
    ASSERT_EQ(stats.size(), 2);

    auto plain_int32 = [](int32_t v) { return std::string(reinterpret_cast<const char*>(&v), sizeof(v)); };
    const auto& id = stats.at("id");
    EXPECT_EQ(id.value_count, 6);
    EXPECT_EQ(id.null_count, 1);
    EXPECT_EQ(id.min_value, plain_int32(-3));
    EXPECT_EQ(id.max_value, plain_int32(20));

    const auto& name = stats.at("name");
    EXPECT_EQ(name.value_count, 6);
    EXPECT_EQ(name.null_count, 1);
    EXPECT_EQ(name.min_value, std::string("a"));
    EXPECT_EQ(name.max_value, std::string("zz"));
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByNameAllNullRowGroup) {
    std::vector type_descs{TYPE_INT_DESC};
    _writer_options->collect_column_statistics_by_name = true;
    _writer_options->rowgroup_size = 1;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"id"}));

    auto all_null = std::make_shared<Chunk>();
    all_null->append_column(ColumnTestHelper::build_nullable_column<int32_t>({0, 0}, {1, 1}), 0);
    auto some = std::make_shared<Chunk>();
    some->append_column(ColumnTestHelper::build_nullable_column<int32_t>({4, 9}, {0, 0}), 0);
    ASSERT_OK(writer->write(all_null.get()));
    ASSERT_OK(writer->write(some.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    const auto& id = result.file_statistics.column_statistics_by_name.value().at("id");
    EXPECT_EQ(id.value_count, 4);
    EXPECT_EQ(id.null_count, 2);
    // The all-null row group has no bounds, which does not void those of the other one.
    EXPECT_TRUE(id.min_value.has_value());
    EXPECT_TRUE(id.max_value.has_value());
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByNameOversizedValue) {
    std::vector type_descs{TYPE_VARCHAR_DESC};
    _writer_options->collect_column_statistics_by_name = true;
    _writer_options->rowgroup_size = 1;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"name"}));

    // Parquet drops the bounds of a row group whose value exceeds the statistics size limit.
    std::string oversized(100000, 'x');
    auto small = std::make_shared<Chunk>();
    small->append_column(ColumnTestHelper::build_nullable_column<Slice>({"a", "b"}, {0, 0}), 0);
    auto large = std::make_shared<Chunk>();
    large->append_column(ColumnTestHelper::build_nullable_column<Slice>({Slice(oversized)}, {0}), 0);
    ASSERT_OK(writer->write(small.get()));
    ASSERT_OK(writer->write(large.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    const auto& name = result.file_statistics.column_statistics_by_name.value().at("name");
    EXPECT_EQ(name.value_count, 3);
    EXPECT_EQ(name.null_count, 0);
    EXPECT_FALSE(name.min_value.has_value());
    EXPECT_FALSE(name.max_value.has_value());
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByNameInt96) {
    std::vector type_descs{TYPE_DATETIME_DESC};
    _writer_options->collect_column_statistics_by_name = true;
    _writer_options->use_int96_timestamp_encoding = true;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"ts"}));

    auto data_column = TimestampColumn::create();
    Datum datum;
    datum.set_timestamp(TimestampValue::create(1999, 9, 9, 0, 0, 0));
    data_column->append_datum(datum);
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(NullableColumn::create(std::move(data_column), ColumnTestHelper::build_column<uint8_t>({0})),
                         0);
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    // Arrow has no INT96 statistics to merge, so the column has no bounds. It must not fail the close.
    ASSERT_OK(result.io_status);
    const auto& stats = result.file_statistics.column_statistics_by_name.value();
    if (auto it = stats.find("ts"); it != stats.end()) {
        EXPECT_FALSE(it->second.min_value.has_value());
        EXPECT_FALSE(it->second.max_value.has_value());
    }
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByNameAllNull) {
    std::vector type_descs{TYPE_INT_DESC};
    _writer_options->collect_column_statistics_by_name = true;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"id"}));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({0, 0}, {1, 1}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    const auto& id = result.file_statistics.column_statistics_by_name.value().at("id");
    EXPECT_EQ(id.value_count, 2);
    EXPECT_EQ(id.null_count, 2);
    // No value, so no bounds.
    EXPECT_FALSE(id.min_value.has_value());
    EXPECT_FALSE(id.max_value.has_value());
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByNameStructLeaves) {
    auto struct_type = TypeDescriptor::from_logical_type(TYPE_STRUCT);
    struct_type.children = {TYPE_INT_DESC, TYPE_BIGINT_DESC};
    struct_type.field_names = {"a", "b"};
    std::vector<TypeDescriptor> type_descs{struct_type};
    _writer_options->collect_column_statistics_by_name = true;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"s"}));

    auto chunk = std::make_shared<Chunk>();
    {
        auto a = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 3}, {0, 0, 0});
        auto b = ColumnTestHelper::build_nullable_column<int64_t>({10, 20, 30}, {0, 1, 0});
        Columns fields{std::move(a), std::move(b)};
        auto struct_column = StructColumn::create(std::move(fields), std::vector<std::string>{"a", "b"});
        auto null_column = ColumnTestHelper::build_column<uint8_t>({0, 0, 0});
        chunk->append_column(NullableColumn::create(std::move(struct_column), std::move(null_column)), 0);
    }
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    const auto& stats = result.file_statistics.column_statistics_by_name.value();
    ASSERT_EQ(stats.size(), 2);
    EXPECT_EQ(stats.at("s.a").null_count, 0);
    EXPECT_EQ(stats.at("s.b").null_count, 1);
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByNameLeavesOutAmbiguousPaths) {
    // The top-level column "s.a" and the field "a" of the struct "s" have the same dotted path.
    auto struct_type = TypeDescriptor::from_logical_type(TYPE_STRUCT);
    struct_type.children = {TYPE_INT_DESC, TYPE_BIGINT_DESC};
    struct_type.field_names = {"a", "b"};
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, struct_type};
    _writer_options->collect_column_statistics_by_name = true;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"s.a", "s"}));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({100, 200, 300}, {0, 0, 0}), 0);
    {
        auto a = ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 3}, {0, 0, 0});
        auto b = ColumnTestHelper::build_nullable_column<int64_t>({10, 20, 30}, {0, 1, 0});
        Columns fields{std::move(a), std::move(b)};
        auto struct_column = StructColumn::create(std::move(fields), std::vector<std::string>{"a", "b"});
        auto null_column = ColumnTestHelper::build_column<uint8_t>({0, 0, 0});
        chunk->append_column(NullableColumn::create(std::move(struct_column), std::move(null_column)), 1);
    }
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    const auto& stats = result.file_statistics.column_statistics_by_name.value();
    ASSERT_EQ(stats.size(), 1);
    EXPECT_FALSE(stats.contains("s.a"));
    EXPECT_EQ(stats.at("s.b").null_count, 1);
}

TEST_F(ParquetFileWriterTest, TestColumnStatisticsByNameOffByDefault) {
    std::vector type_descs{TYPE_INT_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, {"id"}));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({1, 2}, {0, 0}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_FALSE(result.file_statistics.column_statistics_by_name.has_value());
}

TEST_F(ParquetFileWriterTest, TestWriteWithIcebergRowLineageFieldIDs) {
    std::vector type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC, TYPE_BIGINT_DESC};
    _writer_options->column_ids = {FileColumnId{1, {}}, FileColumnId{2, {}}, FileColumnId{2147483540, {}},
                                   FileColumnId{2147483539, {}}};
    ASSIGN_OR_ASSERT_FAIL(auto writer,
                          _create_writer(type_descs, {}, {"id", "name", "_row_id", "_last_updated_sequence_number"}));

    auto chunk = std::make_shared<Chunk>();
    {
        auto id_col = ColumnTestHelper::build_nullable_column<int32_t>({1, 2}, {0, 0});
        auto name_col = ColumnTestHelper::build_nullable_column<Slice>({"alice", "bob"}, {0, 0});
        auto row_id_col = ColumnTestHelper::build_nullable_column<int64_t>({10, 11}, {0, 0});
        auto seq_col = ColumnTestHelper::build_nullable_column<int64_t>({20, 21}, {0, 0});

        chunk->append_column(std::move(id_col), 0);
        chunk->append_column(std::move(name_col), 1);
        chunk->append_column(std::move(row_id_col), 2);
        chunk->append_column(std::move(seq_col), 3);
    }

    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 2);
}

TEST_F(ParquetFileWriterTest, TestUnknownCompression) {
    std::vector type_descs{TYPE_BOOLEAN_DESC};
    _compression_type = TCompressionType::UNKNOWN_COMPRESSION;
    ASSERT_ERROR(_create_writer(type_descs));
}

TEST_F(ParquetFileWriterTest, TestFactory) {
    std::vector type_descs{TYPE_BOOLEAN_DESC};

    auto column_names = _make_type_names(type_descs);
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    auto fs = std::make_shared<MemoryFileSystem>();
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, {}, column_names, column_evaluators,
                                            std::nullopt, nullptr, nullptr);
    ASSERT_OK(factory.init());
    auto maybe_writer = factory.create(_file_path);
    ASSERT_OK(maybe_writer.status());
}

// By default a file that already has the name is kept and creating the writer fails, as file systems that can tell
// (HDFS, local disks) enforce; with overwrite_existing, which allow_overwrite sets, the file is truncated instead.
TEST_F(ParquetFileWriterTest, TestFactoryOverwriteExisting) {
    std::vector type_descs{TYPE_BOOLEAN_DESC};
    auto column_names = _make_type_names(type_descs);
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    auto fs = std::make_shared<MemoryFileSystem>();
    const std::string earlier_content = "earlier unload";
    {
        ASSIGN_OR_ABORT(auto file, fs->new_writable_file("/orders_0.parquet"));
        ASSERT_OK(file->append(earlier_content));
        ASSERT_OK(file->close());
    }

    auto keeping = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, {}, column_names, column_evaluators,
                                            std::nullopt, nullptr, nullptr);
    ASSERT_OK(keeping.init());
    ASSERT_TRUE(keeping.create("/orders_0.parquet").status().is_already_exist());
    ASSIGN_OR_ABORT(auto kept_size, fs->get_file_size("/orders_0.parquet"));
    ASSERT_EQ(earlier_content.size(), kept_size);

    auto overwriting = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, {}, column_names,
                                                column_evaluators, std::nullopt, nullptr, nullptr);
    overwriting.set_overwrite_existing(true);
    ASSERT_OK(overwriting.init());
    ASSERT_OK(overwriting.create("/orders_0.parquet").status());
    ASSIGN_OR_ABORT(auto truncated_size, fs->get_file_size("/orders_0.parquet"));
    ASSERT_EQ(uint64_t{0}, truncated_size);
}

TEST_F(ParquetFileWriterTest, TestFactoryParquetWriterSizes) {
    std::vector type_descs{TYPE_BOOLEAN_DESC};
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    auto fs = std::shared_ptr<MemoryFileSystem>(&_fs, [](MemoryFileSystem*) {});
    std::map<std::string, std::string> options = {{ParquetWriterOptions::PAGE_SIZE_BYTES, "64"},
                                                  {ParquetWriterOptions::DICT_SIZE_BYTES, "128"},
                                                  {ParquetWriterOptions::ROW_GROUP_SIZE_BYTES, "1"}};
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, options, _make_type_names(type_descs),
                                            column_evaluators, std::nullopt, nullptr, _runtime_state);
    ASSERT_OK(factory.init());
    // SetUp() already created _file_path, and the factory only creates new files.
    ASSERT_OK(_fs.delete_file(_file_path));
    auto maybe_writer = factory.create(_file_path);
    ASSERT_OK(maybe_writer.status());
    auto writer = std::move(maybe_writer.value().writer);
    ASSERT_OK(writer->init());
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_column<uint8_t>({0, 1, 1, 0}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    ASSERT_OK(writer->write(chunk.get()));
    ASSERT_OK(writer->close().io_status);
    ASSIGN_OR_ASSERT_FAIL(auto file, _fs.new_random_access_file(_file_path));
    auto file_size = _fs.get_file_size(_file_path).value();
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);
    auto ctx = _create_scan_context(type_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    ASSERT_EQ(file_reader->get_file_metadata()->t_metadata().row_groups.size(), 2);

    options[ParquetWriterOptions::PAGE_SIZE_BYTES] = "0";
    auto invalid_factory =
            ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, options, _make_type_names(type_descs),
                                     column_evaluators, std::nullopt, nullptr, _runtime_state);
    ASSERT_FALSE(invalid_factory.init().ok());
}

TEST_F(ParquetFileWriterTest, TestFactoryColumnStatisticsByName) {
    std::vector type_descs{TYPE_INT_DESC};
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    auto fs = std::shared_ptr<MemoryFileSystem>(&_fs, [](MemoryFileSystem*) {});
    std::map<std::string, std::string> options = {{ParquetWriterOptions::COLLECT_COLUMN_STATISTICS_BY_NAME, "true"}};
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, options, {"id"}, column_evaluators,
                                            std::nullopt, nullptr, _runtime_state);
    ASSERT_OK(factory.init());
    // SetUp() already created _file_path, and the factory only creates new files.
    ASSERT_OK(_fs.delete_file(_file_path));
    ASSIGN_OR_ASSERT_FAIL(auto writer_and_stream, factory.create(_file_path));
    auto writer = std::move(writer_and_stream.writer);
    ASSERT_OK(writer->init());
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({4, 2}, {0, 0}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    ASSERT_TRUE(result.file_statistics.column_statistics_by_name.has_value());
    EXPECT_EQ(result.file_statistics.column_statistics_by_name->at("id").value_count, 2);
}

TEST_F(ParquetFileWriterTest, TestFactoryCompressionLevel) {
    std::vector type_descs{TYPE_VARCHAR_DESC};
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    auto fs = std::shared_ptr<MemoryFileSystem>(&_fs, [](MemoryFileSystem*) {});
    std::map<std::string, std::string> options = {{ParquetWriterOptions::COMPRESSION_LEVEL, "9"}};
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::ZSTD, options, _make_type_names(type_descs),
                                            column_evaluators, std::nullopt, nullptr, _runtime_state);
    ASSERT_OK(factory.init());
    // SetUp() already created _file_path, and the factory only creates new files.
    ASSERT_OK(_fs.delete_file(_file_path));
    auto maybe_writer = factory.create(_file_path);
    ASSERT_OK(maybe_writer.status());
    auto writer = std::move(maybe_writer.value().writer);
    ASSERT_OK(writer->init());

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<Slice>({"hello", "hello", "world"}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    ASSERT_OK(writer->close().io_status);
    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());

    options[ParquetWriterOptions::COMPRESSION_LEVEL] = "invalid";
    auto invalid_factory = ParquetFileWriterFactory(fs, TCompressionType::ZSTD, options, _make_type_names(type_descs),
                                                    column_evaluators, std::nullopt, nullptr, _runtime_state);
    ASSERT_FALSE(invalid_factory.init().ok());
}

TEST_F(ParquetFileWriterTest, TestDataPageV2) {
    std::vector type_descs{TYPE_INT_DESC};
    _writer_options->data_page_version = ::parquet::ParquetDataPageVersion::V2;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({1, 2, 3}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    ASSERT_OK(writer->close().io_status);

    auto read_chunk = _read_chunk(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());

    ASSIGN_OR_ASSERT_FAIL(auto file, _fs.new_random_access_file(_file_path));
    ASSIGN_OR_ASSERT_FAIL(auto file_size, file->get_size());
    std::string contents(file_size, '\0');
    ASSERT_OK(file->read_at_fully(0, contents.data(), file_size));
    std::shared_ptr<arrow::io::RandomAccessFile> source(arrow::io::BufferReader::FromString(std::move(contents)));
    auto parquet_reader = ::parquet::ParquetFileReader::Open(source);
    auto page_reader = parquet_reader->RowGroup(0)->GetColumnPageReader(0);
    std::shared_ptr<::parquet::Page> page;
    do {
        page = page_reader->NextPage();
        ASSERT_NE(page, nullptr);
    } while (page->type() == ::parquet::PageType::DICTIONARY_PAGE);
    EXPECT_EQ(page->type(), ::parquet::PageType::DATA_PAGE_V2);
}

TEST_F(ParquetFileWriterTest, TestDataPageV2RejectsBoolean) {
    _writer_options->data_page_version = ::parquet::ParquetDataPageVersion::V2;
    auto result = _create_writer({TYPE_BOOLEAN_DESC});
    ASSERT_FALSE(result.ok());
    EXPECT_NE(result.status().to_string().find("BOOLEAN"), std::string::npos);
}

TEST_F(ParquetFileWriterTest, TestDataPageV2RejectsNestedBoolean) {
    _writer_options->data_page_version = ::parquet::ParquetDataPageVersion::V2;
    auto result = _create_writer({TypeDescriptor::create_array_type(TYPE_BOOLEAN_DESC)});
    ASSERT_FALSE(result.ok());
    EXPECT_NE(result.status().to_string().find("BOOLEAN"), std::string::npos);
}

TEST_F(ParquetFileWriterTest, TestDataPageVersionFactoryValidation) {
    std::vector type_descs{TYPE_INT_DESC};
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    auto fs = std::make_shared<MemoryFileSystem>();
    std::map<std::string, std::string> options = {{ParquetWriterOptions::DATA_PAGE_VERSION, "v2"}};
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, options, _make_type_names(type_descs),
                                            column_evaluators, std::nullopt, nullptr, nullptr);
    ASSERT_OK(factory.init());
    options[ParquetWriterOptions::DATA_PAGE_VERSION] = "2.6";
    auto invalid_factory =
            ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, options, _make_type_names(type_descs),
                                     column_evaluators, std::nullopt, nullptr, nullptr);
    EXPECT_NE(invalid_factory.init().to_string().find("page-version"), std::string::npos);

    std::vector boolean_types{TypeDescriptor::create_array_type(TYPE_BOOLEAN_DESC)};
    auto boolean_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(boolean_types));
    options[ParquetWriterOptions::DATA_PAGE_VERSION] = "v2";
    auto boolean_factory =
            ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, options, _make_type_names(boolean_types),
                                     boolean_evaluators, std::nullopt, nullptr, nullptr);
    ASSERT_OK(boolean_factory.init());
    // The schema is rejected when a data file is created, before the file exists, so a failed
    // write leaves nothing behind. init() must still succeed: a delete-only MERGE initializes the
    // data sink without ever writing a data file.
    const std::string boolean_path = "/v2_boolean.parquet";
    auto created = boolean_factory.create(boolean_path);
    ASSERT_FALSE(created.ok());
    EXPECT_NE(created.status().to_string().find("BOOLEAN"), std::string::npos);
    EXPECT_FALSE(fs->path_exists(boolean_path).ok());
}

TEST_F(ParquetFileWriterTest, TestWriteJson) {
    std::vector type_descs{TYPE_JSON_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    // nullable column
    auto data_column = JsonColumn::create();
    auto json1 = JsonValue::parse(R"({"a": 1, "b": 2})");
    data_column->append(&json1.value());
    data_column->append(&json1.value());
    auto json2 = JsonValue::parse(R"({"a": 3})");
    data_column->append(&json2.value());

    auto null_column = ColumnTestHelper::build_column<uint8_t>({1, 0, 1});
    auto nullable_column = NullableColumn::create(data_column, null_column);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(nullable_column, 0);

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 3);

    // _read_chunk does not support read json
}

TEST_F(ParquetFileWriterTest, TestNullableColumnsAllRequired) {
    std::vector type_descs{TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {false, false}));

    auto chunk = std::make_shared<Chunk>();
    {
        // file_path column (VARCHAR) - non-null
        auto col0 = ColumnTestHelper::build_column<Slice>({"file1.parquet", "file2.parquet", "file3.parquet"});
        chunk->append_column(std::move(col0), 0);

        // pos column (BIGINT) - non-null
        auto col1 = ColumnTestHelper::build_column<int64_t>({100, 200, 300});
        chunk->append_column(std::move(col1), 1);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 3);

    // Verify Parquet schema has REQUIRED columns
    ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(_file_path));
    ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);
    auto ctx = _create_scan_context(type_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    auto file_metadata = file_reader->get_file_metadata();

    // Check that both columns are REQUIRED
    for (int i = 0; i < file_metadata->schema().get_fields_size(); i++) {
        auto field = file_metadata->schema().get_stored_column_by_field_idx(i);
        auto repetition = field->schema_element.repetition_type;
        EXPECT_EQ(repetition, tparquet::FieldRepetitionType::REQUIRED)
                << "Column " << i << " should be REQUIRED but is " << repetition;
    }
}

TEST_F(ParquetFileWriterTest, TestNullableColumnsMixed) {
    std::vector type_descs{TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {true, false}));

    auto chunk = std::make_shared<Chunk>();
    {
        // file_path column (VARCHAR) - nullable
        auto nullable_col0 =
                ColumnTestHelper::build_nullable_column<Slice>({"file1.parquet", "file2.parquet", ""}, {0, 0, 1});
        chunk->append_column(std::move(nullable_col0), chunk->num_columns());

        // pos column (BIGINT) - non-null
        auto col1 = ColumnTestHelper::build_column<int64_t>({100, 200, 300});
        chunk->append_column(std::move(col1), chunk->num_columns());
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 3);

    // Verify Parquet schema has correct Repetition types
    ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(_file_path));
    ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);
    auto ctx = _create_scan_context(type_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    auto file_metadata = file_reader->get_file_metadata();

    // Check first column is OPTIONAL
    auto col0_field = file_metadata->schema().get_stored_column_by_field_idx(0);
    auto repetition0 = col0_field->schema_element.repetition_type;
    EXPECT_EQ(repetition0, tparquet::FieldRepetitionType::OPTIONAL)
            << "Column 0 should be OPTIONAL but is " << repetition0;

    // Check second column is REQUIRED
    auto col1_field = file_metadata->schema().get_stored_column_by_field_idx(1);
    auto repetition1 = col1_field->schema_element.repetition_type;
    EXPECT_EQ(repetition1, tparquet::FieldRepetitionType::REQUIRED)
            << "Column 1 should be REQUIRED but is " << repetition1;
}

TEST_F(ParquetFileWriterTest, TestNullableColumnsDefaultEmpty) {
    std::vector type_descs{TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        // file_path column (VARCHAR)
        auto col0 = ColumnTestHelper::build_column<Slice>({"file1.parquet", "file2.parquet", "file3.parquet"});
        chunk->append_column(std::move(col0), 0);

        // pos column (BIGINT)
        auto col1 = ColumnTestHelper::build_column<int64_t>({100, 200, 300});
        chunk->append_column(std::move(col1), 1);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 3);

    // Verify Parquet schema has OPTIONAL columns (backward compatibility)
    ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(_file_path));
    ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);
    auto ctx = _create_scan_context(type_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    auto file_metadata = file_reader->get_file_metadata();

    // Check that both columns are OPTIONAL (default behavior)
    for (int i = 0; i < file_metadata->schema().get_fields_size(); i++) {
        auto field = file_metadata->schema().get_stored_column_by_field_idx(i);
        auto repetition = field->schema_element.repetition_type;
        EXPECT_EQ(repetition, tparquet::FieldRepetitionType::OPTIONAL)
                << "Column " << i << " should be OPTIONAL (default) but is " << repetition;
    }
}

TEST_F(ParquetFileWriterTest, TestIcebergDeleteFileColumnsRequired) {
    // Test specific use case: Iceberg position delete file with file_path and pos columns as REQUIRED
    std::vector type_descs{TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC};
    std::vector nullable = {false, false};
    std::vector<std::string> column_names = {"file_path", "pos"};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, nullable, column_names));

    auto chunk = std::make_shared<Chunk>();
    {
        // file_path column (VARCHAR) - REQUIRED for Iceberg delete files
        auto col0 = ColumnTestHelper::build_column<Slice>({"s3://bucket/table/data/file1.parquet",
                                                           "s3://bucket/table/data/file1.parquet",
                                                           "s3://bucket/table/data/file2.parquet"});
        chunk->append_column(std::move(col0), 0);

        // pos column (BIGINT) - REQUIRED for Iceberg delete files
        auto col1 = ColumnTestHelper::build_column<int64_t>({100, 200, 50});
        chunk->append_column(std::move(col1), 1);
    }

    // write chunk
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();

    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 3);

    // Verify Parquet schema has REQUIRED columns for Iceberg delete file
    ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(_file_path));
    ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);
    auto ctx = _create_scan_context(type_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    auto file_metadata = file_reader->get_file_metadata();

    // Verify column names
    EXPECT_EQ(file_metadata->schema().get_stored_column_by_field_idx(0)->name, "file_path");
    EXPECT_EQ(file_metadata->schema().get_stored_column_by_field_idx(1)->name, "pos");

    // Verify both columns are REQUIRED (Iceberg spec requirement)
    for (int i = 0; i < file_metadata->schema().get_fields_size(); i++) {
        auto field = file_metadata->schema().get_stored_column_by_field_idx(i);
        auto repetition = field->schema_element.repetition_type;
        EXPECT_EQ(repetition, tparquet::FieldRepetitionType::REQUIRED)
                << "Column " << field->name << " should be REQUIRED for Iceberg delete files but is " << repetition;
    }
}

TEST_F(ParquetFileWriterTest, TestRequiredColumnRejectsNull) {
    std::vector type_descs{TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC};
    std::vector<std::string> column_names = {"a", "b"};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {true, false}, column_names));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col0 = ColumnTestHelper::build_nullable_column<Slice>({"x", "y", "z"}, {0, 0, 0});
        chunk->append_column(std::move(col0), chunk->num_columns());

        // "b" is declared REQUIRED but carries a null in row 1
        auto col1 = ColumnTestHelper::build_nullable_column<int64_t>({100, 0, 300}, {0, 1, 0});
        chunk->append_column(std::move(col1), chunk->num_columns());
    }

    auto st = writer->write(chunk.get());
    ASSERT_FALSE(st.ok()) << "writing NULL into a REQUIRED column must fail";
    EXPECT_TRUE(st.message().find("b") != std::string::npos)
            << "error should name the offending column, got: " << st.message();
}

TEST_F(ParquetFileWriterTest, TestRequiredColumnRejectsNullBeforeWritingAnyColumn) {
    // "a" OPTIONAL, "b" REQUIRED: only "b" is evaluated up front, so this pins that a violation
    // on "b" still stops "a" from reaching the row group, which would otherwise leave the
    // writer holding a row group with mismatched column chunk lengths.
    std::vector type_descs{TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC};
    std::vector<std::string> column_names = {"a", "b"};
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {true, false}, column_names));

    auto good_chunk = std::make_shared<Chunk>();
    {
        auto col0 = ColumnTestHelper::build_column<Slice>({"x", "y", "z"});
        good_chunk->append_column(std::move(col0), 0);
        auto col1 = ColumnTestHelper::build_column<int64_t>({1, 2, 3});
        good_chunk->append_column(std::move(col1), 1);
    }
    ASSERT_OK(writer->write(good_chunk.get()));
    ASSERT_NE(writer->_rowgroup_writer, nullptr);
    const int64_t buffered_before = writer->_rowgroup_writer->estimated_buffered_bytes();
    ASSERT_GT(buffered_before, 0);

    auto bad_chunk = std::make_shared<Chunk>();
    {
        // column "a" is perfectly valid ...
        auto col0 = ColumnTestHelper::build_nullable_column<Slice>({"p", "q", "r"}, {0, 0, 0});
        bad_chunk->append_column(std::move(col0), bad_chunk->num_columns());
        // ... but column "b" is not, so nothing from this chunk may reach the row group
        auto col1 = ColumnTestHelper::build_nullable_column<int64_t>({4, 0, 6}, {0, 1, 0});
        bad_chunk->append_column(std::move(col1), bad_chunk->num_columns());
    }
    ASSERT_FALSE(writer->write(bad_chunk.get()).ok());

    EXPECT_EQ(writer->_rowgroup_writer->estimated_buffered_bytes(), buffered_before)
            << "column \"a\" of the rejected chunk leaked into the row group";
}

TEST_F(ParquetFileWriterTest, TestColumnDictionaryEncodingDisabled) {
    // Test that disabling dictionary encoding for specific column works correctly
    // This test verifies the fix for Iceberg position delete file compression issue
    std::vector type_descs{TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC};
    std::vector<std::string> column_names = {"file_path", "pos"};

    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    // Use a unique file path for this test to avoid conflicts with _file_path
    std::string file_path = "/test_dict_disabled.parquet";
    auto fs = std::shared_ptr<MemoryFileSystem>(&_fs, [](MemoryFileSystem*) {});
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, {}, column_names, column_evaluators,
                                            std::nullopt, nullptr, _runtime_state);

    // Disable dictionary encoding for "pos" column (simulating Iceberg delete file optimization)
    std::unordered_map<std::string, bool> column_dict_config;
    column_dict_config["pos"] = false;
    factory.set_column_dictionary_enabled(std::move(column_dict_config));

    ASSERT_OK(factory.init());

    auto maybe_writer = factory.create(file_path);
    ASSERT_OK(maybe_writer.status());

    auto writer = std::move(maybe_writer.value().writer);
    ASSERT_OK(writer->init());

    // Write monotonically increasing pos values (typical for position delete files)
    auto chunk = std::make_shared<Chunk>();
    {
        // file_path column - repeated values (good for dictionary encoding)
        auto col0 = ColumnTestHelper::build_column<Slice>({"s3://bucket/table/data/file1.parquet",
                                                           "s3://bucket/table/data/file1.parquet",
                                                           "s3://bucket/table/data/file1.parquet"});
        chunk->append_column(std::move(col0), 0);

        // pos column - monotonically increasing (poor for dictionary encoding, should use PLAIN)
        auto col1 = ColumnTestHelper::build_column<int64_t>({100, 200, 300});
        chunk->append_column(std::move(col1), 1);
    }

    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    ASSERT_EQ(result.file_statistics.record_count, 3);

    // Verify encoding using StarRocks parquet FileReader
    ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(file_path));
    ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(file_path));
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);

    auto ctx = _create_scan_context(type_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    auto file_metadata = file_reader->get_file_metadata();

    ASSERT_EQ(file_metadata->t_metadata().row_groups.size(), 1);

    // Check row group 0
    const auto& row_group = file_metadata->t_metadata().row_groups[0];

    // file_path column (index 0) - should use dictionary encoding
    const auto& file_path_col = row_group.columns[0];
    const auto& file_path_encodings = file_path_col.meta_data.encodings;
    bool has_dict_encoding_file_path = false;
    for (const auto& enc : file_path_encodings) {
        if (enc == tparquet::Encoding::RLE_DICTIONARY || enc == tparquet::Encoding::PLAIN_DICTIONARY) {
            has_dict_encoding_file_path = true;
            break;
        }
    }
    EXPECT_TRUE(has_dict_encoding_file_path) << "file_path column should use dictionary encoding (repeated values)";

    // pos column (index 1) - should NOT use dictionary encoding (disabled)
    const auto& pos_col = row_group.columns[1];
    const auto& pos_encodings = pos_col.meta_data.encodings;
    bool has_dict_encoding_pos = false;
    for (const auto& enc : pos_encodings) {
        if (enc == tparquet::Encoding::RLE_DICTIONARY || enc == tparquet::Encoding::PLAIN_DICTIONARY) {
            has_dict_encoding_pos = true;
            break;
        }
    }
    EXPECT_FALSE(has_dict_encoding_pos) << "pos column should NOT use dictionary encoding (configured to disable)";

    // Verify pos column uses PLAIN encoding
    bool has_plain_encoding = false;
    for (const auto& enc : pos_encodings) {
        if (enc == tparquet::Encoding::PLAIN) {
            has_plain_encoding = true;
            break;
        }
    }
    EXPECT_TRUE(has_plain_encoding) << "pos column should use PLAIN encoding";
}

TEST_F(ParquetFileWriterTest, TestColumnDictionaryEncodingEnabledByDefault) {
    // Test that dictionary encoding is enabled by default when not explicitly disabled
    std::vector type_descs{TYPE_BIGINT_DESC};
    std::vector<std::string> column_names = {"col1"};

    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    // Use a unique file path for this test to avoid conflicts with _file_path
    std::string file_path = "/test_dict_default.parquet";
    auto fs = std::shared_ptr<MemoryFileSystem>(&_fs, [](MemoryFileSystem*) {});
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, {}, column_names, column_evaluators,
                                            std::nullopt, nullptr, _runtime_state);

    // Do NOT call set_column_dictionary_enabled - should use default (enabled)
    ASSERT_OK(factory.init());

    auto maybe_writer = factory.create(file_path);
    ASSERT_OK(maybe_writer.status());

    auto writer = std::move(maybe_writer.value().writer);
    ASSERT_OK(writer->init());

    // Write repeated values (good for dictionary encoding)
    auto chunk = std::make_shared<Chunk>();
    {
        auto col = ColumnTestHelper::build_column<int64_t>({100, 100, 100, 100, 100});
        chunk->append_column(std::move(col), 0);
    }

    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();
    ASSERT_OK(result.io_status);

    // Verify encoding using StarRocks parquet FileReader
    ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(file_path));
    ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(file_path));
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);

    auto ctx = _create_scan_context(type_descs);
    ASSERT_OK(file_reader->init(&ctx->format_scan_context));
    auto file_metadata = file_reader->get_file_metadata();

    const auto& row_group = file_metadata->t_metadata().row_groups[0];
    const auto& col_chunk = row_group.columns[0];
    const auto& encodings = col_chunk.meta_data.encodings;

    // Should have dictionary encoding (default behavior)
    bool has_dict_encoding = false;
    for (const auto& enc : encodings) {
        if (enc == tparquet::Encoding::RLE_DICTIONARY || enc == tparquet::Encoding::PLAIN_DICTIONARY) {
            has_dict_encoding = true;
            break;
        }
    }
    EXPECT_TRUE(has_dict_encoding) << "Column should use dictionary encoding by default";
}

// Round-trip Parquet Modular Encryption: write an encrypted file with a BE-generated
// per-file DEK, then read it back through StarRocks' own reader (footer + page
// decryption) by supplying that DEK on the scan range, and verify the data matches.
TEST_F(ParquetFileWriterTest, TestWriteReadEncrypted) {
    std::vector<TypeDescriptor> type_descs{
            TypeDescriptor::from_logical_type(TYPE_INT),
            TypeDescriptor::from_logical_type(TYPE_BIGINT),
            TypeDescriptor::from_logical_type(TYPE_VARCHAR),
    };

    // Turn on Parquet Modular Encryption; BE generates the per-file DEK itself. Configure the
    // fixture's own options/stream and go through _create_writer, rather than opening
    // _file_path a second time: SetUp() already created it and MemoryFileSystem defaults to
    // MUST_CREATE, so a second new_writable_file() on the same path returns AlreadyExist.
    _writer_options->encryption_enabled = true;
    _writer_options->encryption_algorithm = "AES_GCM_V1";
    _writer_options->encryption_dek_length = 16;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    {
        auto col0 = ColumnHelper::create_column(TypeDescriptor::from_logical_type(TYPE_INT), true);
        std::vector<int32_t> int32_nums{INT32_MIN, INT32_MAX, 0, 12345};
        ASSERT_EQ(4, col0->append_numbers(int32_nums.data(), size(int32_nums) * sizeof(int32_t)));
        chunk->append_column(std::move(col0), chunk->num_columns());

        auto col1 = ColumnHelper::create_column(TypeDescriptor::from_logical_type(TYPE_BIGINT), true);
        std::vector<int64_t> int64_nums{INT64_MIN, INT64_MAX, 0, 67890};
        ASSERT_EQ(4, col1->append_numbers(int64_nums.data(), size(int64_nums) * sizeof(int64_t)));
        chunk->append_column(std::move(col1), chunk->num_columns());

        auto col2_data = BinaryColumn::create();
        col2_data->append("encrypted");
        col2_data->append("parquet");
        col2_data->append("round");
        col2_data->append("trip");
        auto col2_null = UInt8Column::create();
        std::vector<uint8_t> col2_nulls = {0, 0, 0, 0};
        col2_null->append_numbers(col2_nulls.data(), col2_nulls.size());
        auto col2 = NullableColumn::create(std::move(col2_data), std::move(col2_null));
        chunk->append_column(std::move(col2), chunk->num_columns());
    }

    ASSERT_TRUE(writer->write(chunk.get()).ok());
    auto result = writer->close();
    ASSERT_TRUE(result.io_status.ok());
    ASSERT_EQ(result.file_statistics.record_count, 4);
    // BE must have generated and returned a per-file DEK for the encrypted file.
    ASSERT_FALSE(result.encryption_dek.empty());
    // The prefix must be generated AND applied. It is withheld from the file, so a reader that does
    // not supply it cannot decrypt -- asserted below.
    ASSERT_EQ(16, result.encryption_aad_prefix.size());
    ASSERT_EQ(16, result.encryption_dek.size());

    // Read it back, supplying the DEK on the scan range (as the FE planner would).
    _read_dek = result.encryption_dek;
    _read_aad_prefix = result.encryption_aad_prefix;
    auto read_chunk = _read_chunk(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(read_chunk->num_rows(), 4);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());

    // Sanity: without the DEK the encrypted footer must not be readable as plaintext.
    _read_dek.clear();
    _read_aad_prefix.clear();
    auto plain_ctx = _create_scan_context(type_descs);
    ASSIGN_OR_ABORT(auto file, _fs.new_random_access_file(_file_path));
    ASSIGN_OR_ABORT(auto file_size, _fs.get_file_size(_file_path));
    auto file_reader = std::make_shared<parquet::FileReader>(config::vector_chunk_size, file.get(), file_size);
    ASSERT_FALSE(file_reader->init(&plain_ctx->format_scan_context).ok());
}

// Encryption on with no DEK length supplied must fail the write, not fall back to a length of BE's
// choosing. FE is the only side that can see encryption.data-key-length, so if it sent nothing, BE
// picking a length would encrypt below the table's declared policy and commit it with no error.
TEST_F(ParquetFileWriterTest, TestEncryptedWriteRejectsUnsetDekLength) {
    std::vector<TypeDescriptor> type_descs{TypeDescriptor::from_logical_type(TYPE_INT)};

    _writer_options->encryption_enabled = true;
    _writer_options->encryption_algorithm = "AES_GCM_V1";
    // Left at the default, which means "not supplied".
    ASSERT_EQ(0, _writer_options->encryption_dek_length);

    auto res = _create_writer(type_descs);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_invalid_argument()) << res.status();
}

// A length outside {16, 24, 32} is rejected too -- guards the branch that would otherwise hand
// RAND_bytes an unusable size.
TEST_F(ParquetFileWriterTest, TestEncryptedWriteRejectsBadDekLength) {
    std::vector<TypeDescriptor> type_descs{TypeDescriptor::from_logical_type(TYPE_INT)};

    _writer_options->encryption_enabled = true;
    _writer_options->encryption_algorithm = "AES_GCM_V1";
    _writer_options->encryption_dek_length = 20;

    auto res = _create_writer(type_descs);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_invalid_argument()) << res.status();
}

// AES_GCM_CTR_V1 is the other PME cipher Iceberg can declare; it must map to its own parquet-cpp cipher
// rather than fall through to the GCM default.
TEST_F(ParquetFileWriterTest, TestEncryptedWriteWithGcmCtr) {
    std::vector<TypeDescriptor> type_descs{TypeDescriptor::from_logical_type(TYPE_INT)};

    _writer_options->encryption_enabled = true;
    _writer_options->encryption_algorithm = "AES_GCM_CTR_V1";
    _writer_options->encryption_dek_length = 24;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_column<int32_t>({1, 2, 3}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    ASSERT_EQ(24, result.encryption_dek.size());
    ASSERT_EQ(16, result.encryption_aad_prefix.size());
}

// An algorithm name BE does not recognise fails the write: defaulting it would write a file whose cipher
// differs from the one the table declared, which nothing on disk would reveal.
TEST_F(ParquetFileWriterTest, TestEncryptedWriteRejectsUnknownAlgorithm) {
    std::vector<TypeDescriptor> type_descs{TypeDescriptor::from_logical_type(TYPE_INT)};

    _writer_options->encryption_enabled = true;
    _writer_options->encryption_algorithm = "AES_CTR";
    _writer_options->encryption_dek_length = 16;

    auto res = _create_writer(type_descs);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_not_supported()) << res.status();
}

// The Iceberg sink reaches the writer through the factory's string options, not ParquetWriterOptions, so
// the encryption keys must be parsed there or the file is written in plaintext.
TEST_F(ParquetFileWriterTest, TestFactoryParsesEncryptionOptions) {
    std::vector type_descs{TYPE_INT_DESC};
    auto column_names = _make_type_names(type_descs);
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));
    auto fs = std::shared_ptr<MemoryFileSystem>(&_fs, [](MemoryFileSystem*) {});
    std::map<std::string, std::string> options{
            {"encryption_enabled", "true"}, {"encryption_algorithm", "AES_GCM_V1"}, {"encryption_dek_length", "32"}};
    auto factory = ParquetFileWriterFactory(fs, TCompressionType::NO_COMPRESSION, options, column_names,
                                            column_evaluators, std::nullopt, nullptr, _runtime_state);
    ASSERT_OK(factory.init());

    ASSIGN_OR_ASSERT_FAIL(auto writer_and_stream, factory.create("/test_factory_encrypted.parquet"));
    auto writer = std::move(writer_and_stream.writer);
    ASSERT_OK(writer->init());
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_column<int32_t>({7, 8}), 0);
    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    ASSERT_EQ(32, result.encryption_dek.size());
}

// PME derives a distinct AAD per module from (row group ordinal, column ordinal, page ordinal), so a
// wrong or hardcoded ordinal makes GCM authentication fail -- or, worse, makes two modules share an
// AAD. A 4-row single-page file pins the row-group and page ordinals at 0, so it cannot see either
// mistake: every real file has many row groups and many pages per chunk. This forces both above zero.
TEST_F(ParquetFileWriterTest, TestWriteReadEncryptedAcrossRowGroupsAndPages) {
    std::vector<TypeDescriptor> type_descs{
            TypeDescriptor::from_logical_type(TYPE_INT),
            TypeDescriptor::from_logical_type(TYPE_BIGINT),
    };

    _writer_options->encryption_enabled = true;
    _writer_options->encryption_algorithm = "AES_GCM_V1";
    _writer_options->encryption_dek_length = 16;
    // rowgroup_size=1 flushes a row group per write, so three writes give row_group_ordinal 0,1,2.
    // A tiny page_size splits each column chunk into several data pages, driving page_ordinal past 0.
    _writer_options->rowgroup_size = 1;
    _writer_options->page_size = 64;
    _writer_options->dictionary_pagesize = 64;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    // Enough rows per chunk that 64-byte pages cannot hold a chunk in one page.
    constexpr int kRows = 500;
    auto make_chunk = [&](int base) {
        auto chunk = std::make_shared<Chunk>();
        std::vector<int32_t> i32(kRows);
        std::vector<int64_t> i64(kRows);
        for (int i = 0; i < kRows; ++i) {
            i32[i] = base + i;
            i64[i] = static_cast<int64_t>(base + i) * 1000003LL;
        }
        auto col0 = ColumnHelper::create_column(TypeDescriptor::from_logical_type(TYPE_INT), true);
        col0->append_numbers(i32.data(), i32.size() * sizeof(int32_t));
        chunk->append_column(std::move(col0), chunk->num_columns());
        auto col1 = ColumnHelper::create_column(TypeDescriptor::from_logical_type(TYPE_BIGINT), true);
        col1->append_numbers(i64.data(), i64.size() * sizeof(int64_t));
        chunk->append_column(std::move(col1), chunk->num_columns());
        return chunk;
    };

    auto c0 = make_chunk(0);
    auto c1 = make_chunk(kRows);
    auto c2 = make_chunk(2 * kRows);
    ASSERT_OK(writer->write(c0.get()));
    ASSERT_OK(writer->write(c1.get()));
    ASSERT_OK(writer->write(c2.get()));
    auto result = writer->close();
    ASSERT_TRUE(result.io_status.ok()) << result.io_status;
    ASSERT_EQ(result.file_statistics.record_count, 3 * kRows);
    ASSERT_EQ(16, result.encryption_dek.size());
    ASSERT_EQ(16, result.encryption_aad_prefix.size());

    // Every row group and every page must decrypt. A hardcoded row_group_ordinal or a page_ordinal
    // that stops advancing fails here even though the 4-row round trip still passes.
    _read_dek = result.encryption_dek;
    _read_aad_prefix = result.encryption_aad_prefix;
    // Drained, not a single chunk: with three row groups a single get_next() returns only the first,
    // which would leave row_group_ordinal 1 and 2 -- the whole point of this test -- unread.
    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_TRUE(read_chunk != nullptr);
    ASSERT_EQ(3 * kRows, read_chunk->num_rows());

    auto expected = make_chunk(0);
    expected->append(*c1);
    expected->append(*c2);
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteTimestamptzAdjustedToUtc) {
    // Same table mixes a timestamptz column (is_adjusted_to_utc=true) and a timestamp NTZ column
    // (is_adjusted_to_utc=false) written under Asia/Shanghai (UTC+8).
    std::vector<TypeDescriptor> type_descs{TypeDescriptor::from_logical_type(TYPE_DATETIME),
                                           TypeDescriptor::from_logical_type(TYPE_DATETIME)};
    std::vector<std::string> column_names{"ts_tz", "ts_ntz"};
    _writer_options->time_zone = "Asia/Shanghai";
    std::vector<FileColumnId> column_ids(2);
    column_ids[0].field_id = 1;
    column_ids[0].is_adjusted_to_utc = true;
    column_ids[1].field_id = 2;
    column_ids[1].is_adjusted_to_utc = false;
    _writer_options->column_ids = column_ids;

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, column_names));

    auto chunk = std::make_shared<Chunk>();
    auto make_ts_col = []() {
        auto data = TimestampColumn::create();
        data->append(TimestampValue::create(2026, 3, 1, 2, 0, 0, 123456));
        data->append(TimestampValue::create(2026, 3, 1, 2, 0, 0, 123456));
        auto nulls = NullColumn::create();
        nulls->append(0);
        nulls->append(1);
        return NullableColumn::create(std::move(data), std::move(nulls));
    };
    chunk->append_column(make_ts_col(), 0);
    chunk->append_column(make_ts_col(), 1);

    ASSERT_OK(writer->write(chunk.get()));
    auto result = writer->close();
    ASSERT_TRUE(result.io_status.ok()) << result.io_status;

    // 2026-03-01 02:00:00.123456 Asia/Shanghai == 2026-02-28 18:00:00.123456 UTC
    constexpr int64_t kExpectedUtcMicros = 1772301600123456LL;
    constexpr int64_t kExpectedWallMicros = 1772330400123456LL;

    ASSERT_TRUE(result.file_statistics.column_statistics_by_id.has_value());
    const auto& stats_by_id = result.file_statistics.column_statistics_by_id.value();
    int64_t tz_min = 0;
    int64_t ntz_min = 0;
    memcpy(&tz_min, stats_by_id.at(1).min_value->data(), sizeof(int64_t));
    memcpy(&ntz_min, stats_by_id.at(2).min_value->data(), sizeof(int64_t));
    EXPECT_EQ(kExpectedUtcMicros, tz_min);
    EXPECT_EQ(kExpectedWallMicros, ntz_min);

    // Inspect written Parquet logical types directly.
    ASSIGN_OR_ASSERT_FAIL(auto ro_file, _fs.new_random_access_file(_file_path));
    ASSIGN_OR_ASSERT_FAIL(auto file_size, _fs.get_file_size(_file_path));
    std::string bytes(file_size, '\0');
    ASSERT_OK(ro_file->read_at_fully(0, bytes.data(), file_size));
    auto arrow_buf = std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(bytes.data()), file_size);
    auto parquet_reader = ::parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(arrow_buf));
    const auto* schema = parquet_reader->metadata()->schema();
    const auto tz_lt = std::static_pointer_cast<const ::parquet::TimestampLogicalType>(
            schema->Column(0)->schema_node()->logical_type());
    const auto ntz_lt = std::static_pointer_cast<const ::parquet::TimestampLogicalType>(
            schema->Column(1)->schema_node()->logical_type());
    EXPECT_TRUE(tz_lt->is_adjusted_to_utc());
    EXPECT_FALSE(ntz_lt->is_adjusted_to_utc());

    // Round-trip read in Asia/Shanghai restores 2026-03-01 02:00:00.123456 for both columns.
    auto read_chunk = _read_all_rows(type_descs, column_names);
    ASSERT_TRUE(read_chunk != nullptr);
    parquet::Utils::assert_equal_chunk(chunk.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestArrowMemoryPoolZeroSizeAllocation) {
    ArrowMemoryPool pool;
    uint8_t* ptr = nullptr;
    ASSERT_TRUE(pool.Allocate(0, 64, &ptr).ok());
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(0, pool.bytes_allocated());
    EXPECT_EQ(0, pool.num_allocations());

    uint8_t* zero_ptr = ptr;
    ASSERT_TRUE(pool.Reallocate(0, 128, 64, &ptr).ok());
    ASSERT_NE(ptr, nullptr);
    EXPECT_NE(zero_ptr, ptr);
    EXPECT_EQ(128, pool.bytes_allocated());
    EXPECT_EQ(1, pool.num_allocations());

    ASSERT_TRUE(pool.Reallocate(128, 0, 64, &ptr).ok());
    EXPECT_EQ(zero_ptr, ptr);
    EXPECT_EQ(0, pool.bytes_allocated());

    pool.Free(ptr, 0, 64);
    EXPECT_EQ(0, pool.bytes_allocated());
}

TEST_F(ParquetFileWriterTest, TestGetWrittenBytesExceeds2GB) {
    class CountingOutputStream final : public arrow::io::OutputStream {
    public:
        CountingOutputStream() { set_mode(arrow::io::FileMode::WRITE); }
        void advance(int64_t nbytes) { _offset += nbytes; }
        arrow::Status Write(const void* /*data*/, int64_t nbytes) override {
            _offset += nbytes;
            return arrow::Status::OK();
        }
        arrow::Status Close() override {
            _closed = true;
            return arrow::Status::OK();
        }
        arrow::Result<int64_t> Tell() const override { return _offset; }
        bool closed() const override { return _closed; }

    private:
        int64_t _offset = 0;
        bool _closed = false;
    };

    constexpr int64_t kThreeGB = 3LL * 1024 * 1024 * 1024;
    auto stream = std::make_shared<CountingOutputStream>();
    std::vector<TypeDescriptor> type_descs{TYPE_BIGINT_DESC};
    auto column_evaluators = ColumnSlotIdEvaluator::from_types(type_descs);
    auto writer = std::make_unique<ParquetFileWriter>("/large_offset.parquet", stream, _make_type_names(type_descs),
                                                      type_descs, std::move(column_evaluators), _compression_type,
                                                      _writer_options, [] {});
    ASSERT_OK(writer->init());
    stream->advance(kThreeGB);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<int64_t>({1, 2, 3, 4}), 0);
    ASSERT_OK(writer->write(chunk.get()));

    EXPECT_GT(writer->get_written_bytes(), kThreeGB);
    auto commit = writer->close();
    ASSERT_OK(commit.io_status);
    EXPECT_GT(commit.file_statistics.file_size, kThreeGB);
}

TEST_F(ParquetFileWriterTest, TestChunkWriterBufferReuseAcrossMixedChunks) {
    // Exercises persistent LevelBuilder & scratch buffer reuse across multiple chunks in the same row group:
    // 1) all-non-null chunk -> 2) unaligned (77-row) mixed-null chunk (SIMD + scalar tail) ->
    // 3) all-null chunk -> 4) larger (131-row) mixed-null chunk forcing scratch buffer growth.
    TypeDescriptor dec128_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 28, 6);
    TypeDescriptor array_str_desc = TypeDescriptor::create_array_type(TYPE_VARCHAR_DESC);
    std::vector<TypeDescriptor> type_descs{
            TYPE_BOOLEAN_DESC, TYPE_TINYINT_DESC,  TYPE_SMALLINT_DESC, TYPE_INT_DESC,     TYPE_BIGINT_DESC,
            TYPE_DATE_DESC,    TYPE_DATETIME_DESC, dec128_desc,        TYPE_VARCHAR_DESC, array_str_desc,
    };
    _writer_options->time_zone = "+08:00";
    _writer_options->use_legacy_decimal_encoding = true;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    enum class NullMode { kNone, kMixed, kAll };
    auto build_batch = [&](size_t rows, int seed, NullMode mode) {
        auto chunk = std::make_shared<Chunk>();
        auto is_null_at = [&](size_t i, int col_salt) -> bool {
            if (mode == NullMode::kNone) return false;
            if (mode == NullMode::kAll) return true;
            return ((i * 7 + seed + col_salt) % 5) == 0;
        };

        auto c_bool = BooleanColumn::create();
        auto n_bool = NullColumn::create();
        auto c_i8 = Int8Column::create();
        auto n_i8 = NullColumn::create();
        auto c_i16 = Int16Column::create();
        auto n_i16 = NullColumn::create();
        auto c_i32 = Int32Column::create();
        auto n_i32 = NullColumn::create();
        auto c_i64 = Int64Column::create();
        auto n_i64 = NullColumn::create();
        auto c_date = DateColumn::create();
        auto n_date = NullColumn::create();
        auto c_dt = TimestampColumn::create();
        auto n_dt = NullColumn::create();
        auto c_dec = Decimal128Column::create(28, 6);
        auto n_dec = NullColumn::create();
        auto c_str = BinaryColumn::create();
        auto n_str = NullColumn::create();

        auto arr_elems = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto arr_offsets = UInt32Column::create();
        arr_offsets->append(0);
        auto n_arr = NullColumn::create();
        uint32_t cur_off = 0;

        for (size_t i = 0; i < rows; ++i) {
            c_bool->append(static_cast<uint8_t>((i + seed) & 1));
            n_bool->append(is_null_at(i, 0));

            c_i8->append(static_cast<int8_t>((i * 3 + seed) % 120 - 60));
            n_i8->append(is_null_at(i, 1));

            c_i16->append(static_cast<int16_t>((i * 17 + seed) % 30000 - 15000));
            n_i16->append(is_null_at(i, 2));

            c_i32->append(static_cast<int32_t>(i * 101 + seed));
            n_i32->append(is_null_at(i, 3));

            c_i64->append(static_cast<int64_t>(i) * 1000003LL + seed);
            n_i64->append(is_null_at(i, 4));

            c_date->append(DateValue::create(2025, static_cast<int>((i % 12) + 1), static_cast<int>((i % 28) + 1)));
            n_date->append(is_null_at(i, 5));

            c_dt->append(TimestampValue::create(2026, static_cast<int>((i % 12) + 1), static_cast<int>((i % 28) + 1),
                                                static_cast<int>(i % 24), static_cast<int>(i % 60),
                                                static_cast<int>(i % 60), static_cast<int>((i * 13) % 1000000)));
            n_dt->append(is_null_at(i, 6));

            int128_t dec_val = (static_cast<int128_t>(i) - 50) * 123456789LL + seed;
            c_dec->append(dec_val);
            n_dec->append(is_null_at(i, 7));

            std::string s = "str_" + std::to_string(seed) + "_" + std::to_string(i % 23);
            c_str->append(Slice(s));
            n_str->append(is_null_at(i, 8));

            if (is_null_at(i, 9)) {
                n_arr->append(1);
                arr_offsets->append(cur_off);
            } else {
                n_arr->append(0);
                size_t len = i % 3;
                for (size_t k = 0; k < len; ++k) {
                    if (((i + k) % 4) == 0) {
                        arr_elems->append_nulls(1);
                    } else {
                        std::string item = "elem_" + std::to_string(i) + "_" + std::to_string(k);
                        arr_elems->append_datum(Datum(Slice(item)));
                    }
                    ++cur_off;
                }
                arr_offsets->append(cur_off);
            }
        }

        chunk->append_column(NullableColumn::create(std::move(c_bool), std::move(n_bool)), 0);
        chunk->append_column(NullableColumn::create(std::move(c_i8), std::move(n_i8)), 1);
        chunk->append_column(NullableColumn::create(std::move(c_i16), std::move(n_i16)), 2);
        chunk->append_column(NullableColumn::create(std::move(c_i32), std::move(n_i32)), 3);
        chunk->append_column(NullableColumn::create(std::move(c_i64), std::move(n_i64)), 4);
        chunk->append_column(NullableColumn::create(std::move(c_date), std::move(n_date)), 5);
        chunk->append_column(NullableColumn::create(std::move(c_dt), std::move(n_dt)), 6);
        chunk->append_column(NullableColumn::create(std::move(c_dec), std::move(n_dec)), 7);
        chunk->append_column(NullableColumn::create(std::move(c_str), std::move(n_str)), 8);
        auto arr_col = ArrayColumn::create(std::move(arr_elems), std::move(arr_offsets));
        chunk->append_column(NullableColumn::create(std::move(arr_col), std::move(n_arr)), 9);
        return chunk;
    };

    auto b0 = build_batch(100, 1, NullMode::kNone);
    auto b1 = build_batch(77, 2, NullMode::kMixed);
    auto b2 = build_batch(50, 3, NullMode::kAll);
    auto b3 = build_batch(131, 4, NullMode::kMixed);

    ASSERT_OK(writer->write(b0.get()));
    ASSERT_OK(writer->write(b1.get()));
    ASSERT_OK(writer->write(b2.get()));
    ASSERT_OK(writer->write(b3.get()));
    auto commit = writer->close();
    ASSERT_OK(commit.io_status);
    ASSERT_EQ(358, commit.file_statistics.record_count);

    auto expected = build_batch(100, 1, NullMode::kNone);
    expected->append(*b1);
    expected->append(*b2);
    expected->append(*b3);

    auto actual = _read_all_rows(type_descs);
    ASSERT_TRUE(actual != nullptr);
    ASSERT_EQ(358, actual->num_rows());
    parquet::Utils::assert_equal_chunk(expected.get(), actual.get());
}

TEST_F(ParquetFileWriterTest, TestLevelBuilderTrimsOversizedScratchBuffers) {
    TypeDescriptor array_str_desc = TypeDescriptor::create_array_type(TYPE_VARCHAR_DESC);
    auto elem_node = ::parquet::schema::PrimitiveNode::Make(
            "element", ::parquet::Repetition::OPTIONAL, ::parquet::LogicalType::String(), ::parquet::Type::BYTE_ARRAY);
    auto list_node = ::parquet::schema::GroupNode::Make("list", ::parquet::Repetition::REPEATED, {elem_node});
    auto array_node = ::parquet::schema::GroupNode::Make("arr", ::parquet::Repetition::OPTIONAL, {list_node},
                                                         ::parquet::LogicalType::List());

    parquet::LevelBuilder builder(array_str_desc, array_node, "+08:00", false, false);
    ASSERT_OK(builder.init());

    auto build_array_col = [](size_t num_rows, size_t elems_per_row) -> ColumnPtr {
        auto elems = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto offsets = UInt32Column::create();
        offsets->append(0);
        auto nulls = NullColumn::create();
        uint32_t cur = 0;
        for (size_t r = 0; r < num_rows; ++r) {
            nulls->append(0);
            for (size_t e = 0; e < elems_per_row; ++e) {
                elems->append_datum(Datum(Slice("val")));
                ++cur;
            }
            offsets->append(cur);
        }
        return NullableColumn::create(ArrayColumn::create(std::move(elems), std::move(offsets)), std::move(nulls));
    };

    // 1) Normal chunk (100 rows * 2 elems = 200 ByteArrays << 256 KB): scratch buffers are retained for reuse.
    auto normal_col = build_array_col(100, 2);
    size_t observed_levels = 0;
    ASSERT_OK(builder.write(parquet::LevelBuilderContext(100), normal_col,
                            [&](const parquet::LevelBuilderResult& res) { observed_levels = res.num_levels; }));
    EXPECT_EQ(200U, observed_levels);
    const size_t retained_after_normal = builder.retained_scratch_bytes();
    EXPECT_GT(retained_after_normal, 0U);
    EXPECT_LE(retained_after_normal, parquet::LevelBuilder::kMaxRetainedScratchBytesPerBuffer);

    // 2) Oversized nested chunk (100 rows * 1500 elems = 150,000 elems -> ~2.4 MB values & 300 KB def_levels > 256 KB):
    //    succeeds during write(), then releases all oversized scratch buffers back to 0 on return.
    auto huge_col = build_array_col(100, 1500);
    ASSERT_OK(builder.write(parquet::LevelBuilderContext(100), huge_col, [&](const parquet::LevelBuilderResult& res) {
        observed_levels = res.num_levels;
        auto* values = reinterpret_cast<const ::parquet::ByteArray*>(res.values);
        EXPECT_EQ(3U, values[0].len);
        EXPECT_EQ(3U, values[149999].len);
    }));
    EXPECT_EQ(150000U, observed_levels);
    EXPECT_EQ(0U, builder.retained_scratch_bytes());

    // 3) Subsequent normal chunk re-allocates normal capacity cleanly.
    ASSERT_OK(builder.write(parquet::LevelBuilderContext(100), normal_col,
                            [&](const parquet::LevelBuilderResult& res) { observed_levels = res.num_levels; }));
    EXPECT_EQ(200U, observed_levels);
    EXPECT_EQ(retained_after_normal, builder.retained_scratch_bytes());
}

TEST_F(ParquetFileWriterTest, TestAsyncParquetOutputStreamZeroCopyAndPoolLifetime) {
    class BlockingRecordingWritableFile final : public WritableFile {
    public:
        BlockingRecordingWritableFile(std::shared_future<void> gate, std::vector<size_t>* part_sizes,
                                      std::string* output)
                : _gate(std::move(gate)), _part_sizes(part_sizes), _output(output) {}

        Status append(const Slice& data) override {
            if (_first_append) {
                _first_append = false;
                _gate.wait();
            }
            _part_sizes->push_back(data.size);
            _output->append(data.data, data.size);
            return Status::OK();
        }

        Status appendv(const Slice* data, size_t cnt) override {
            for (size_t i = 0; i < cnt; ++i) {
                RETURN_IF_ERROR(append(data[i]));
            }
            return Status::OK();
        }

        Status pre_allocate(uint64_t /*size*/) override { return Status::OK(); }
        Status close() override {
            _closed = true;
            return Status::OK();
        }
        Status flush(FlushMode /*mode*/) override { return Status::OK(); }
        Status sync() override { return Status::OK(); }
        uint64_t size() const override { return _output->size(); }
        const std::string& filename() const override { return _filename; }

    private:
        std::shared_future<void> _gate;
        std::vector<size_t>* _part_sizes;
        std::string* _output;
        std::string _filename = "/blocking_zero_copy.parquet";
        bool _first_append = true;
        bool _closed = false;
    };

    _runtime_state->init_instance_mem_tracker();
    PriorityThreadPool io_pool("parquet_zero_copy_ut", 1, 16);

    std::promise<void> release_io_promise;
    auto release_io_future = release_io_promise.get_future().share();
    std::vector<size_t> part_sizes;
    std::string written_bytes;

    auto file = std::make_unique<BlockingRecordingWritableFile>(release_io_future, &part_sizes, &written_bytes);
    AsyncFlushOutputStream async_stream(std::move(file), &io_pool, _runtime_state);

    auto pool = std::make_shared<ArrowMemoryPool>();
    std::weak_ptr<ArrowMemoryPool> weak_pool = pool;
    auto parquet_out = std::make_shared<parquet::AsyncParquetOutputStream>(&async_stream, pool);

    // 1) Small 4-byte header write creates a 64KB-reserved partial SliceChunk.
    ASSERT_TRUE(parquet_out->Write("PAR1", 4).ok());

    // 2) 36MB Arrow buffer allocated from ArrowMemoryPool + 1024B footer:
    //    - First (16MB - 4B) tops up and flushes the partial SliceChunk (exact 16MB part #0, blocked on gate).
    //    - Next 16MB is enqueued zero-copy via arrow::SliceBuffer + PoolPinningBuffer (exact 16MB part #1).
    //    - Remaining (4MB + 4B) + trailing 1024B footer coalesce in tail SliceChunk and flush on Close() (part #2).
    constexpr int64_t kLargeBufSize = 36LL * 1024 * 1024;
    auto alloc_res = arrow::AllocateBuffer(kLargeBufSize, pool.get());
    ASSERT_TRUE(alloc_res.ok());
    std::shared_ptr<arrow::Buffer> large_buf = std::move(alloc_res.ValueOrDie());
    auto* raw_bytes = large_buf->mutable_data();
    for (int64_t i = 0; i < kLargeBufSize; ++i) {
        raw_bytes[i] = static_cast<uint8_t>((i * 131 + 17) & 0xFF);
    }

    ASSERT_TRUE(parquet_out->Write(large_buf).ok());
    // Drop caller's direct PoolBuffer handle (Write takes const shared_ptr&) so PoolPinningBuffer is sole owner.
    large_buf.reset();
    EXPECT_GE(pool->bytes_allocated(), kLargeBufSize);
    EXPECT_GE(parquet_out->pinned_io_bytes(), kLargeBufSize);

    std::string footer(1024, 'F');
    ASSERT_TRUE(parquet_out->Write(footer.data(), static_cast<int64_t>(footer.size())).ok());

    // 3) Close and destroy both AsyncParquetOutputStream and external pool references BEFORE background IO finishes.
    //    PoolPinningBuffer must keep ArrowMemoryPool alive until the queued zero-copy slice finishes writing.
    ASSERT_TRUE(parquet_out->Close().ok());
    parquet_out.reset();
    pool.reset();
    EXPECT_FALSE(weak_pool.expired());

    // 4) Unblock background IO and verify exact multipart boundaries, byte integrity, and clean pool release.
    release_io_promise.set_value();
    ASSERT_OK(async_stream.io_status().get());
    EXPECT_EQ(async_stream.releasable_memory(), 0);
    EXPECT_TRUE(weak_pool.expired());

    ASSERT_EQ(part_sizes.size(), 3);
    // All non-final parts must have identical BUFFER_MAX_SIZE (16MB) for strict S3 stores (e.g. Cloudflare R2).
    EXPECT_EQ(part_sizes[0], static_cast<size_t>(AsyncFlushOutputStream::BUFFER_MAX_SIZE));
    EXPECT_EQ(part_sizes[1], static_cast<size_t>(AsyncFlushOutputStream::BUFFER_MAX_SIZE));
    EXPECT_EQ(part_sizes[2], static_cast<size_t>(4LL * 1024 * 1024 + 4) + footer.size());

    ASSERT_EQ(written_bytes.size(), static_cast<size_t>(4 + kLargeBufSize) + footer.size());
    EXPECT_EQ(written_bytes.substr(0, 4), "PAR1");
    const auto* payload = reinterpret_cast<const uint8_t*>(written_bytes.data() + 4);
    for (int64_t i = 0; i < kLargeBufSize; i += 4093) {
        ASSERT_EQ(payload[i], static_cast<uint8_t>((i * 131 + 17) & 0xFF)) << "mismatch at offset " << i;
    }
    ASSERT_EQ(payload[kLargeBufSize - 1], static_cast<uint8_t>(((kLargeBufSize - 1) * 131 + 17) & 0xFF));
    EXPECT_EQ(written_bytes.substr(4 + kLargeBufSize), footer);
}

TEST_F(ParquetFileWriterTest, TestStatisticsOmitsIncompleteBoundsAndPreservesAllNullRowGroups) {
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_INT_DESC};
    std::vector<std::string> column_names{"id", "payload", "opt_int"};
    std::vector<FileColumnId> column_ids(3);
    column_ids[0].field_id = 1;
    column_ids[1].field_id = 2;
    column_ids[2].field_id = 3;
    _writer_options->column_ids = column_ids;
    // Flush every write() into its own row group.
    _writer_options->rowgroup_size = 1;

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, {}, column_names));

    // Row group 0: normal values with complete bounds for all 3 columns.
    {
        auto c = std::make_shared<Chunk>();
        c->append_column(ColumnTestHelper::build_nullable_column<int32_t>({10}, {0}), 0);
        c->append_column(ColumnTestHelper::build_nullable_column<Slice>({Slice("alpha")}, {0}), 1);
        c->append_column(ColumnTestHelper::build_nullable_column<int32_t>({100}, {0}), 2);
        ASSERT_OK(writer->write(c.get()));
    }
    // Row group 1: payload > Arrow's 4096-byte max_statistics_size (omits min/max in RG 1),
    // and opt_int is all-NULL (must NOT invalidate file-level bounds for opt_int).
    {
        std::string large_value(5000, 'z');
        auto c = std::make_shared<Chunk>();
        c->append_column(ColumnTestHelper::build_nullable_column<int32_t>({20}, {0}), 0);
        c->append_column(ColumnTestHelper::build_nullable_column<Slice>({Slice(large_value)}, {0}), 1);
        c->append_column(ColumnTestHelper::build_nullable_column<int32_t>({0}, {1}), 2);
        ASSERT_OK(writer->write(c.get()));
    }
    // Row group 2: normal values again.
    {
        auto c = std::make_shared<Chunk>();
        c->append_column(ColumnTestHelper::build_nullable_column<int32_t>({30}, {0}), 0);
        c->append_column(ColumnTestHelper::build_nullable_column<Slice>({Slice("beta")}, {0}), 1);
        c->append_column(ColumnTestHelper::build_nullable_column<int32_t>({200}, {0}), 2);
        ASSERT_OK(writer->write(c.get()));
    }

    auto commit = writer->close();
    ASSERT_OK(commit.io_status);
    EXPECT_EQ(0, writer->get_allocated_bytes());

    const auto& stats = commit.file_statistics;
    EXPECT_EQ(3, stats.record_count);
    ASSERT_TRUE(stats.column_statistics_by_id.has_value());
    const auto& by_id = *stats.column_statistics_by_id;

    ASSERT_TRUE(by_id.at(1).value_count.has_value());
    EXPECT_EQ(3, *by_id.at(1).value_count);
    ASSERT_TRUE(by_id.at(2).value_count.has_value());
    EXPECT_EQ(3, *by_id.at(2).value_count);
    ASSERT_TRUE(by_id.at(3).value_count.has_value());
    EXPECT_EQ(3, *by_id.at(3).value_count);

    ASSERT_TRUE(by_id.at(1).null_count.has_value());
    EXPECT_EQ(0, *by_id.at(1).null_count);
    ASSERT_TRUE(by_id.at(2).null_count.has_value());
    EXPECT_EQ(0, *by_id.at(2).null_count);
    ASSERT_TRUE(by_id.at(3).null_count.has_value());
    EXPECT_EQ(1, *by_id.at(3).null_count);

    // Column 1 (id): complete across all 3 row groups -> [10, 30].
    ASSERT_TRUE(by_id.at(1).min_value.has_value());
    ASSERT_TRUE(by_id.at(1).max_value.has_value());
    int32_t min_id = 0;
    int32_t max_id = 0;
    memcpy(&min_id, by_id.at(1).min_value->data(), sizeof(int32_t));
    memcpy(&max_id, by_id.at(1).max_value->data(), sizeof(int32_t));
    EXPECT_EQ(10, min_id);
    EXPECT_EQ(30, max_id);

    // Column 2 (payload): RG 1 lacked min/max -> file-level bounds MUST be omitted.
    EXPECT_FALSE(by_id.at(2).min_value.has_value());
    EXPECT_FALSE(by_id.at(2).max_value.has_value());

    // Column 3 (opt_int): RG 1 was flat all-NULL -> file-level bounds remain valid [100, 200].
    ASSERT_TRUE(by_id.at(3).min_value.has_value());
    ASSERT_TRUE(by_id.at(3).max_value.has_value());
    int32_t min_opt = 0;
    int32_t max_opt = 0;
    memcpy(&min_opt, by_id.at(3).min_value->data(), sizeof(int32_t));
    memcpy(&max_opt, by_id.at(3).max_value->data(), sizeof(int32_t));
    EXPECT_EQ(100, min_opt);
    EXPECT_EQ(200, max_opt);
}

TEST_F(ParquetFileWriterTest, TestGetAllocatedBytesBoundedAcrossFlushedRowGroups) {
    std::vector<TypeDescriptor> type_descs{TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC};
    _writer_options->dictionary_pagesize = 4 * 1024;
    _writer_options->page_size = 4 * 1024;
    _writer_options->rowgroup_size = 16 * 1024; // small row group to force multiple flushes

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));
    uint64_t seed = 0x9e3779b97f4a7c15ULL;
    auto make_incompressible = [&seed]() {
        std::string payload(256, '\0');
        for (size_t i = 0; i < payload.size(); i += 8) {
            seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
            memcpy(payload.data() + i, &seed, sizeof(seed));
        }
        return payload;
    };
    for (int rg = 0; rg < 16; ++rg) {
        auto c = std::make_shared<Chunk>();
        auto id_col = Int64Column::create();
        auto str_col = BinaryColumn::create();
        for (int i = 0; i < 128; ++i) {
            id_col->append(rg * 128 + i);
            std::string val = make_incompressible();
            str_col->append(Slice(val));
        }
        c->append_column(NullableColumn::create(std::move(id_col), NullColumn::create(128, 0)), 0);
        c->append_column(NullableColumn::create(std::move(str_col), NullColumn::create(128, 0)), 1);
        ASSERT_OK(writer->write(c.get()));
    }
    // After flushing multiple row groups (~512 KB of incompressible payloads), live allocated bytes
    // must remain bounded instead of growing monotonically with cumulative written bytes.
    EXPECT_GT(writer->get_written_bytes(), 256 * 1024);
    EXPECT_LT(writer->get_allocated_bytes(), writer->get_written_bytes() / 4);

    // Writing a small chunk into a fresh row group allocates live buffers, still well below total written bytes.
    {
        auto c = std::make_shared<Chunk>();
        auto id_col = Int64Column::create();
        auto str_col = BinaryColumn::create();
        id_col->append(999999);
        std::string val = make_incompressible();
        str_col->append(Slice(val));
        c->append_column(NullableColumn::create(std::move(id_col), NullColumn::create(1, 0)), 0);
        c->append_column(NullableColumn::create(std::move(str_col), NullColumn::create(1, 0)), 1);
        ASSERT_OK(writer->write(c.get()));
        EXPECT_GT(writer->get_allocated_bytes(), 0);
        EXPECT_LT(writer->get_allocated_bytes(), writer->get_written_bytes() / 2);
    }

    auto commit = writer->close();
    ASSERT_OK(commit.io_status);
    EXPECT_EQ(0, writer->get_allocated_bytes());
}

TEST_F(ParquetFileWriterTest, TestWriteBatchColumnAtATimeMatchesRoundTripAndStats) {
    auto type_int_array = TypeDescriptor::from_logical_type(TYPE_ARRAY);
    type_int_array.children.push_back(TYPE_INT_DESC);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC, type_int_array};

    _compression_type = TCompressionType::SNAPPY;
    _writer_options->column_ids = std::vector<FileColumnId>{
            {.field_id = 1}, {.field_id = 2}, {.field_id = 3}, {.field_id = 4, .children = {{.field_id = 5}}}};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));
    EXPECT_TRUE(writer->supports_batch_write());

    auto make_chunk = [](int32_t base) {
        auto c = std::make_shared<Chunk>();
        auto c0 = ColumnTestHelper::build_nullable_column<int32_t>({base, base + 1, base + 2}, {0, 1, 0});
        auto c1 = ColumnTestHelper::build_nullable_column<int64_t>({base * 10L, base * 10L + 1, base * 10L + 2},
                                                                   {0, 0, 1});
        auto c2_data = BinaryColumn::create();
        c2_data->append("s_" + std::to_string(base));
        c2_data->append("");
        c2_data->append("s_" + std::to_string(base + 2));
        auto c2 = NullableColumn::create(std::move(c2_data), ColumnTestHelper::build_column<uint8_t>({0, 1, 0}));

        auto elem = ColumnTestHelper::build_nullable_column<int32_t>({base, base + 100}, {0, 0});
        auto offsets = ColumnTestHelper::build_column<uint32_t>({0, 1, 1, 2});
        auto arr = ArrayColumn::create(std::move(elem), std::move(offsets));
        auto c3 = NullableColumn::create(std::move(arr), ColumnTestHelper::build_column<uint8_t>({0, 1, 0}));

        c->append_column(std::move(c0), 0);
        c->append_column(std::move(c1), 1);
        c->append_column(std::move(c2), 2);
        c->append_column(std::move(c3), 3);
        return c;
    };

    auto c0 = make_chunk(10);
    auto c1 = make_chunk(20);
    auto c2 = make_chunk(30);
    auto empty_chunk = std::make_shared<Chunk>();

    // Write 2 batches (producing 2 Parquet row groups via AppendRowGroup + NextColumn).
    ASSERT_OK(writer->write_batch({c0, empty_chunk, c1}));
    ASSERT_OK(writer->write_batch({c2}));
    // Empty batch should be a no-op (no empty row group).
    ASSERT_OK(writer->write_batch({empty_chunk}));

    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(0, writer->get_allocated_bytes());
    EXPECT_EQ(9, result.file_statistics.record_count);
    ASSERT_TRUE(result.file_statistics.split_offsets.has_value());
    EXPECT_EQ(2, result.file_statistics.split_offsets->size());
    ASSERT_TRUE(result.file_statistics.column_statistics_by_id.has_value());
    const auto& by_id = *result.file_statistics.column_statistics_by_id;
    ASSERT_TRUE(by_id.at(1).null_count.has_value());
    EXPECT_EQ(3, *by_id.at(1).null_count);
    ASSERT_TRUE(by_id.at(2).null_count.has_value());
    EXPECT_EQ(3, *by_id.at(2).null_count);
    ASSERT_TRUE(by_id.at(1).min_value.has_value());
    ASSERT_TRUE(by_id.at(1).max_value.has_value());
    int32_t min_id = 0;
    int32_t max_id = 0;
    memcpy(&min_id, by_id.at(1).min_value->data(), sizeof(int32_t));
    memcpy(&max_id, by_id.at(1).max_value->data(), sizeof(int32_t));
    EXPECT_EQ(10, min_id);
    EXPECT_EQ(32, max_id);

    auto expected = c0->clone_empty();
    expected->append(*c0);
    expected->append(*c1);
    expected->append(*c2);
    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(9, read_chunk->num_rows());
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteBatchMultiLeafNestedTypes) {
    auto type_int_map = TypeDescriptor::from_logical_type(TYPE_MAP);
    type_int_map.children.push_back(TYPE_INT_DESC);
    type_int_map.children.push_back(TYPE_INT_DESC);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, type_int_map};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto make_chunk = [](int32_t k) {
        auto c = std::make_shared<Chunk>();
        auto id_col = ColumnTestHelper::build_nullable_column<int32_t>({k, k + 1}, {0, 0});
        auto key_col = ColumnTestHelper::build_nullable_column<int32_t>({k, k + 10}, {0, 0});
        auto val_col = ColumnTestHelper::build_nullable_column<int32_t>({k * 2, k * 3}, {0, 1});
        auto offsets = ColumnTestHelper::build_column<uint32_t>({0, 1, 2});
        auto map_col = MapColumn::create(std::move(key_col), std::move(val_col), std::move(offsets));
        c->append_column(std::move(id_col), 0);
        c->append_column(NullableColumn::create(std::move(map_col), ColumnTestHelper::build_column<uint8_t>({0, 0})),
                         1);
        return c;
    };

    auto c0 = make_chunk(1);
    auto c1 = make_chunk(5);
    auto c2 = make_chunk(9);

    // Multi-chunk multi-leaf batch (buffered fallback) + single-chunk multi-leaf batch (sequential path).
    ASSERT_OK(writer->write_batch({c0, c1}));
    ASSERT_OK(writer->write_batch({c2}));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(6, result.file_statistics.record_count);

    auto expected = c0->clone_empty();
    expected->append(*c0);
    expected->append(*c1);
    expected->append(*c2);
    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(6, read_chunk->num_rows());
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteBatchValidatesRequiredColumnsBeforeOpeningRowGroup) {
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC};
    std::vector<bool> nullable{false, true};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, nullable));

    auto good_chunk = std::make_shared<Chunk>();
    good_chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({1, 2}, {0, 0}), 0);
    auto s1 = BinaryColumn::create();
    s1->append("a");
    s1->append("b");
    good_chunk->append_column(NullableColumn::create(std::move(s1), ColumnTestHelper::build_column<uint8_t>({0, 0})),
                              1);

    auto bad_chunk = std::make_shared<Chunk>();
    bad_chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({3, 0}, {0, 1}), 0);
    auto s2 = BinaryColumn::create();
    s2->append("c");
    s2->append("d");
    bad_chunk->append_column(NullableColumn::create(std::move(s2), ColumnTestHelper::build_column<uint8_t>({0, 0})), 1);

    // Chunk 2 violates non-nullable column 0: must fail cleanly before opening the row group.
    Status st = writer->write_batch({good_chunk, bad_chunk});
    EXPECT_TRUE(st.is_data_quality_error()) << st;

    // Writer remains clean and can still write a valid batch and close.
    ASSERT_OK(writer->write_batch({good_chunk}));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(2, result.file_statistics.record_count);
}

TEST_F(ParquetFileWriterTest, TestWriteBatchWithModularEncryption) {
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC};
    _writer_options->encryption_enabled = true;
    _writer_options->encryption_algorithm = "AES_GCM_V1";
    _writer_options->encryption_dek_length = 16;

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto make_chunk = [](int32_t start, const std::string& tag) {
        auto c = std::make_shared<Chunk>();
        c->append_column(ColumnTestHelper::build_nullable_column<int32_t>({start, start + 1}, {0, 0}), 0);
        auto s = BinaryColumn::create();
        s->append(tag + "_0");
        s->append(tag + "_1");
        c->append_column(NullableColumn::create(std::move(s), ColumnTestHelper::build_column<uint8_t>({0, 0})), 1);
        return c;
    };

    auto c0 = make_chunk(100, "pme_a");
    auto c1 = make_chunk(200, "pme_b");
    ASSERT_OK(writer->write_batch({c0, c1}));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(4, result.file_statistics.record_count);
    ASSERT_EQ(16, result.encryption_dek.size());
    ASSERT_EQ(16, result.encryption_aad_prefix.size());

    _read_dek = result.encryption_dek;
    _read_aad_prefix = result.encryption_aad_prefix;
    auto expected = c0->clone_empty();
    expected->append(*c0);
    expected->append(*c1);
    auto read_chunk = _read_chunk(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteBatchByPermutationFusedGatherAcrossSlicesAndTypes) {
    // Tests column-at-a-time fused selective gather across >4096 rows (multiple 4096-row gather slices),
    // 2 row groups, ConstColumn, only_null(), nullable/non-nullable mix, DECIMAL128, VARCHAR, and ARRAY<INT>.
    TypeDescriptor dec128_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 18, 2);
    auto type_int_array = TypeDescriptor::from_logical_type(TYPE_ARRAY);
    type_int_array.children.push_back(TYPE_INT_DESC);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC, dec128_desc, type_int_array};

    _compression_type = TCompressionType::SNAPPY;
    _writer_options->column_ids = std::vector<FileColumnId>{
            {.field_id = 1}, {.field_id = 2}, {.field_id = 3}, {.field_id = 4, .children = {{.field_id = 5}}}};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    // Build 4 chunks totaling 5000 rows (1250 each):
    // chunk 0: regular nullable columns
    // chunk 1: non-nullable int column + ConstColumn varchar + regular decimal/array
    // chunk 2: only_null() varchar + regular others
    // chunk 3: regular nullable columns
    constexpr size_t kRowsPerChunk = 1250;
    constexpr size_t kNumChunks = 4;
    constexpr size_t kTotalRows = kRowsPerChunk * kNumChunks;

    std::vector<ChunkPtr> chunks;
    chunks.reserve(kNumChunks);
    for (size_t c = 0; c < kNumChunks; ++c) {
        auto chunk = std::make_shared<Chunk>();

        auto id_data = Int32Column::create();
        auto id_nulls = NullColumn::create();
        auto dec_data = Decimal128Column::create(18, 2);
        auto dec_nulls = NullColumn::create();
        auto arr_elems = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto arr_offsets = UInt32Column::create();
        arr_offsets->append(0);
        auto arr_nulls = NullColumn::create();
        uint32_t cur_off = 0;

        for (size_t r = 0; r < kRowsPerChunk; ++r) {
            int32_t key = static_cast<int32_t>((kNumChunks - 1 - c) * kRowsPerChunk + (kRowsPerChunk - 1 - r));
            id_data->append(key);
            id_nulls->append(c == 1 ? 0 : ((r % 17 == 0) ? 1 : 0));

            dec_data->append(static_cast<int128_t>(key) * 100 + static_cast<int128_t>(c));
            dec_nulls->append((r % 19 == 0) ? 1 : 0);

            if (r % 11 == 0) {
                arr_nulls->append(1);
                arr_offsets->append(cur_off);
            } else {
                arr_nulls->append(0);
                arr_elems->append_datum(Datum(key));
                arr_elems->append_datum(Datum(key + 1));
                cur_off += 2;
                arr_offsets->append(cur_off);
            }
        }

        if (c == 1) {
            chunk->append_column(std::move(id_data), 0);
        } else {
            chunk->append_column(NullableColumn::create(std::move(id_data), std::move(id_nulls)), 0);
        }

        if (c == 1) {
            auto const_inner = BinaryColumn::create();
            const_inner->append(Slice("const_val"));
            chunk->append_column(ConstColumn::create(std::move(const_inner), kRowsPerChunk), 1);
        } else if (c == 2) {
            chunk->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 1);
        } else {
            auto str_data = BinaryColumn::create();
            auto str_nulls = NullColumn::create();
            for (size_t r = 0; r < kRowsPerChunk; ++r) {
                if (r % 13 == 0) {
                    str_data->append(Slice(""));
                    str_nulls->append(1);
                } else {
                    str_data->append(Slice("v_" + std::to_string(c) + "_" + std::to_string(r)));
                    str_nulls->append(0);
                }
            }
            chunk->append_column(NullableColumn::create(std::move(str_data), std::move(str_nulls)), 1);
        }

        chunk->append_column(NullableColumn::create(std::move(dec_data), std::move(dec_nulls)), 2);
        auto arr = ArrayColumn::create(std::move(arr_elems), std::move(arr_offsets));
        chunk->append_column(NullableColumn::create(std::move(arr), std::move(arr_nulls)), 3);
        chunks.push_back(std::move(chunk));
    }

    // Build an interleaved/reversed permutation covering all 5000 rows.
    Permutation perm;
    perm.reserve(kTotalRows);
    for (size_t r = 0; r < kRowsPerChunk; ++r) {
        for (int c = static_cast<int>(kNumChunks) - 1; c >= 0; --c) {
            perm.emplace_back(static_cast<uint32_t>(c), static_cast<uint32_t>(kRowsPerChunk - 1 - r));
        }
    }

    // Write as 2 row groups: RG0 has 4300 rows (forces 2 gather slices: 4096 + 204), RG1 has 700 rows.
    constexpr size_t kRg0Rows = 4300;
    const std::span<const PermutationItem> rg0_perm(perm.data(), kRg0Rows);
    const std::span<const PermutationItem> rg1_perm(perm.data() + kRg0Rows, kTotalRows - kRg0Rows);
    ASSERT_OK(writer->write_batch(chunks, rg0_perm));
    ASSERT_OK(writer->write_batch(chunks, rg1_perm));

    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(0, writer->get_allocated_bytes());
    EXPECT_EQ(kTotalRows, result.file_statistics.record_count);
    ASSERT_TRUE(result.file_statistics.split_offsets.has_value());
    EXPECT_EQ(2, result.file_statistics.split_offsets->size());

    // Build expected reference chunk by manually appending row-by-row according to perm.
    auto expected = std::make_shared<Chunk>();
    for (size_t i = 0; i < type_descs.size(); ++i) {
        expected->append_column(ColumnHelper::create_column(type_descs[i], true), static_cast<SlotId>(i));
    }
    for (const auto& p : perm) {
        const auto& src = chunks[p.chunk_index];
        for (size_t i = 0; i < type_descs.size(); ++i) {
            expected->get_column_raw_ptr_by_index(i)->append_datum(src->get_column_by_index(i)->get(p.index_in_chunk));
        }
    }

    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(kTotalRows, read_chunk->num_rows());
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteBatchByPermutationMultiLeafNestedTypes) {
    auto type_int_map = TypeDescriptor::from_logical_type(TYPE_MAP);
    type_int_map.children.push_back(TYPE_INT_DESC);
    type_int_map.children.push_back(TYPE_INT_DESC);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, type_int_map};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    auto make_chunk = [](int32_t k) {
        auto c = std::make_shared<Chunk>();
        auto id_col = ColumnTestHelper::build_nullable_column<int32_t>({k, k + 1}, {0, 0});
        auto key_col = ColumnTestHelper::build_nullable_column<int32_t>({k, k + 10}, {0, 0});
        auto val_col = ColumnTestHelper::build_nullable_column<int32_t>({k * 2, k * 3}, {0, 1});
        auto offsets = ColumnTestHelper::build_column<uint32_t>({0, 1, 2});
        auto map_col = MapColumn::create(std::move(key_col), std::move(val_col), std::move(offsets));
        c->append_column(std::move(id_col), 0);
        c->append_column(NullableColumn::create(std::move(map_col), ColumnTestHelper::build_column<uint8_t>({0, 0})),
                         1);
        return c;
    };

    std::vector<ChunkPtr> chunks{make_chunk(10), make_chunk(20), make_chunk(30)};
    Permutation perm{{2, 1}, {0, 0}, {1, 1}, {2, 0}, {0, 1}, {1, 0}};
    ASSERT_OK(writer->write_batch(chunks, perm));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(6, result.file_statistics.record_count);

    auto expected = std::make_shared<Chunk>();
    expected->append_column(ColumnHelper::create_column(TYPE_INT_DESC, true), 0);
    expected->append_column(ColumnHelper::create_column(type_int_map, true), 1);
    for (const auto& p : perm) {
        const auto& src = chunks[p.chunk_index];
        expected->get_column_raw_ptr_by_index(0)->append_datum(src->get_column_by_index(0)->get(p.index_in_chunk));
        expected->get_column_raw_ptr_by_index(1)->append_datum(src->get_column_by_index(1)->get(p.index_in_chunk));
    }
    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(6, read_chunk->num_rows());
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());
}

TEST_F(ParquetFileWriterTest, TestWriteBatchByPermutationValidatesRequiredColumns) {
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC};
    std::vector<bool> nullable{false, true};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs, nullable));

    auto c0 = std::make_shared<Chunk>();
    c0->append_column(ColumnTestHelper::build_nullable_column<int32_t>({1, 2}, {0, 0}), 0);
    auto s0 = BinaryColumn::create();
    s0->append("a");
    s0->append("b");
    c0->append_column(NullableColumn::create(std::move(s0), ColumnTestHelper::build_column<uint8_t>({0, 0})), 1);

    auto c1 = std::make_shared<Chunk>();
    c1->append_column(ColumnTestHelper::build_nullable_column<int32_t>({3, 0}, {0, 1}), 0);
    auto s1 = BinaryColumn::create();
    s1->append("c");
    s1->append("d");
    c1->append_column(NullableColumn::create(std::move(s1), ColumnTestHelper::build_column<uint8_t>({0, 0})), 1);

    std::vector<ChunkPtr> chunks{c0, c1};
    // Permutation referencing the NULL row (1, 1) must fail cleanly before opening the row group.
    Permutation bad_perm{{1, 0}, {1, 1}, {0, 0}};
    Status st = writer->write_batch(chunks, bad_perm);
    EXPECT_TRUE(st.is_data_quality_error()) << st;

    // Permutation excluding the NULL row succeeds cleanly on the same writer.
    Permutation good_perm{{1, 0}, {0, 1}, {0, 0}};
    ASSERT_OK(writer->write_batch(chunks, good_perm));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(3, result.file_statistics.record_count);
}

TEST_F(ParquetFileWriterTest, TestWriteBatchParallelColumnEncodeUnsorted) {
    // >= 65536 rows and >= 4 single-leaf SlotRef columns triggers parallel buffered row-group encoding.
    TypeDescriptor dec128_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 18, 2);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC,
                                           dec128_desc,   TYPE_DOUBLE_DESC, TYPE_DATE_DESC};

    _compression_type = TCompressionType::SNAPPY;
    _writer_options->column_ids = std::vector<FileColumnId>{{.field_id = 1}, {.field_id = 2}, {.field_id = 3},
                                                            {.field_id = 4}, {.field_id = 5}, {.field_id = 6}};

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("parquet_col_encode_ut").set_min_threads(2).set_max_threads(4).build(&pool));
    writer->set_encode_thread_pool(pool.get(), 4);

    constexpr size_t kNumChunks = 18;
    constexpr size_t kRowsPerChunk = 4000;
    constexpr size_t kTotalRows = kNumChunks * kRowsPerChunk;

    std::vector<ChunkPtr> chunks;
    chunks.reserve(kNumChunks);
    auto expected = std::make_shared<Chunk>();
    for (size_t i = 0; i < type_descs.size(); ++i) {
        expected->append_column(ColumnHelper::create_column(type_descs[i], true), static_cast<SlotId>(i));
    }

    for (size_t c = 0; c < kNumChunks; ++c) {
        auto chunk = std::make_shared<Chunk>();
        auto c0_data = Int32Column::create();
        auto c0_null = NullColumn::create();
        auto c1_data = Int64Column::create();
        auto c1_null = NullColumn::create();
        auto c2_data = BinaryColumn::create();
        auto c2_null = NullColumn::create();
        auto c3_data = Decimal128Column::create(18, 2);
        auto c3_null = NullColumn::create();
        auto c4_data = DoubleColumn::create();
        auto c4_null = NullColumn::create();
        auto c5_data = DateColumn::create();
        auto c5_null = NullColumn::create();

        for (size_t r = 0; r < kRowsPerChunk; ++r) {
            const int64_t g = static_cast<int64_t>(c * kRowsPerChunk + r);
            c0_data->append(static_cast<int32_t>(g));
            c0_null->append((g % 31 == 0) ? 1 : 0);

            c1_data->append(g * 1000003LL);
            c1_null->append(0);

            if (g % 29 == 0) {
                c2_data->append(Slice(""));
                c2_null->append(1);
            } else {
                // High-cardinality string triggers dictionary fallback to PLAIN mid-rowgroup.
                std::string s = "row_payload_" + std::to_string(g) + "_suffix_" + std::to_string(g % 997);
                c2_data->append(Slice(s));
                c2_null->append(0);
            }

            c3_data->append(static_cast<int128_t>(g) * 100 + 5);
            c3_null->append((g % 37 == 0) ? 1 : 0);

            c4_data->append(static_cast<double>(g) * 0.25);
            c4_null->append(0);

            c5_data->append(DateValue::create(2024, 1 + static_cast<int>(g % 12), 1 + static_cast<int>(g % 28)));
            c5_null->append((g % 41 == 0) ? 1 : 0);
        }

        chunk->append_column(NullableColumn::create(std::move(c0_data), std::move(c0_null)), 0);
        chunk->append_column(NullableColumn::create(std::move(c1_data), std::move(c1_null)), 1);
        chunk->append_column(NullableColumn::create(std::move(c2_data), std::move(c2_null)), 2);
        chunk->append_column(NullableColumn::create(std::move(c3_data), std::move(c3_null)), 3);
        chunk->append_column(NullableColumn::create(std::move(c4_data), std::move(c4_null)), 4);
        chunk->append_column(NullableColumn::create(std::move(c5_data), std::move(c5_null)), 5);
        expected->append(*chunk);
        chunks.push_back(std::move(chunk));
    }

    ASSERT_OK(writer->write_batch(chunks));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(0, writer->get_allocated_bytes());
    EXPECT_EQ(kTotalRows, result.file_statistics.record_count);
    ASSERT_TRUE(result.file_statistics.column_statistics_by_id.has_value());
    const auto& by_id = *result.file_statistics.column_statistics_by_id;
    ASSERT_TRUE(by_id.at(1).null_count.has_value());
    EXPECT_EQ((kTotalRows + 30) / 31, *by_id.at(1).null_count);
    ASSERT_TRUE(by_id.at(2).null_count.has_value());
    EXPECT_EQ(0, *by_id.at(2).null_count);

    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(kTotalRows, read_chunk->num_rows());
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());
    pool->shutdown();
}

TEST_F(ParquetFileWriterTest, TestWriteBatchParallelColumnEncodeByPermutation) {
    TypeDescriptor dec128_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 18, 2);
    auto type_int_array = TypeDescriptor::from_logical_type(TYPE_ARRAY);
    type_int_array.children.push_back(TYPE_INT_DESC);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC, dec128_desc, TYPE_BIGINT_DESC,
                                           type_int_array};

    _compression_type = TCompressionType::SNAPPY;
    _writer_options->column_ids = std::vector<FileColumnId>{
            {.field_id = 1},
            {.field_id = 2},
            {.field_id = 3},
            {.field_id = 4},
            {.field_id = 5, .children = {{.field_id = 6}}},
    };

    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("parquet_perm_encode_ut").set_min_threads(2).set_max_threads(4).build(&pool));
    writer->set_encode_thread_pool(pool.get(), 4);

    constexpr size_t kNumChunks = 18;
    constexpr size_t kRowsPerChunk = 4000;
    constexpr size_t kTotalRows = kNumChunks * kRowsPerChunk;

    std::vector<ChunkPtr> chunks;
    chunks.reserve(kNumChunks);
    for (size_t c = 0; c < kNumChunks; ++c) {
        auto chunk = std::make_shared<Chunk>();
        auto c0_data = Int32Column::create();
        auto c0_null = NullColumn::create();
        auto c2_data = Decimal128Column::create(18, 2);
        auto c2_null = NullColumn::create();
        auto c3_data = Int64Column::create();
        auto arr_elems = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto arr_offsets = UInt32Column::create();
        arr_offsets->append(0);
        auto arr_nulls = NullColumn::create();
        uint32_t cur_off = 0;

        for (size_t r = 0; r < kRowsPerChunk; ++r) {
            const int32_t key = static_cast<int32_t>(c * kRowsPerChunk + r);
            c0_data->append(key);
            c0_null->append((r % 23 == 0) ? 1 : 0);
            c2_data->append(static_cast<int128_t>(key) * 100);
            c2_null->append((r % 29 == 0) ? 1 : 0);
            c3_data->append(static_cast<int64_t>(key) * 7);
            if (r % 17 == 0) {
                arr_nulls->append(1);
                arr_offsets->append(cur_off);
            } else {
                arr_nulls->append(0);
                arr_elems->append_datum(Datum(key));
                cur_off += 1;
                arr_offsets->append(cur_off);
            }
        }

        chunk->append_column(NullableColumn::create(std::move(c0_data), std::move(c0_null)), 0);
        if (c == 1) {
            auto const_inner = BinaryColumn::create();
            const_inner->append(Slice("const_parallel"));
            chunk->append_column(ConstColumn::create(std::move(const_inner), kRowsPerChunk), 1);
        } else if (c == 2) {
            chunk->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 1);
        } else {
            auto c1_data = BinaryColumn::create();
            auto c1_null = NullColumn::create();
            for (size_t r = 0; r < kRowsPerChunk; ++r) {
                if (r % 19 == 0) {
                    c1_data->append(Slice(""));
                    c1_null->append(1);
                } else {
                    c1_data->append(Slice("p_" + std::to_string(c) + "_" + std::to_string(r)));
                    c1_null->append(0);
                }
            }
            chunk->append_column(NullableColumn::create(std::move(c1_data), std::move(c1_null)), 1);
        }
        chunk->append_column(NullableColumn::create(std::move(c2_data), std::move(c2_null)), 2);
        // Mix non-nullable c3 column directly to exercise nullability normalization on worker threads.
        chunk->append_column(std::move(c3_data), 3);
        auto arr = ArrayColumn::create(std::move(arr_elems), std::move(arr_offsets));
        chunk->append_column(NullableColumn::create(std::move(arr), std::move(arr_nulls)), 4);
        chunks.push_back(std::move(chunk));
    }

    // Interleaved reversed permutation across all 18 chunks.
    Permutation perm;
    perm.reserve(kTotalRows);
    for (size_t r = 0; r < kRowsPerChunk; ++r) {
        for (int c = static_cast<int>(kNumChunks) - 1; c >= 0; --c) {
            perm.emplace_back(static_cast<uint32_t>(c), static_cast<uint32_t>(kRowsPerChunk - 1 - r));
        }
    }

    ASSERT_OK(writer->write_batch(chunks, perm));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(0, writer->get_allocated_bytes());
    EXPECT_EQ(kTotalRows, result.file_statistics.record_count);

    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(kTotalRows, read_chunk->num_rows());

    // Spot-check sampled rows across the entire 72,000-row output + check exact match of first/last 500 rows.
    auto check_row = [&](size_t out_row) {
        const auto p = perm[out_row];
        const auto& src = chunks[p.chunk_index];
        for (size_t col_i = 0; col_i < type_descs.size(); ++col_i) {
            const auto& src_col = src->get_column_by_index(col_i);
            std::string expected_str;
            if (src_col->only_null()) {
                expected_str = "NULL";
            } else if (src_col->is_constant()) {
                expected_str = down_cast<const ConstColumn*>(src_col.get())->data_column()->debug_item(0);
            } else {
                expected_str = src_col->debug_item(p.index_in_chunk);
            }
            EXPECT_EQ(expected_str, read_chunk->get_column_by_index(col_i)->debug_item(out_row))
                    << "mismatch at out_row=" << out_row << ", col=" << col_i;
        }
    };
    for (size_t i = 0; i < 500; ++i) {
        check_row(i);
        check_row(kTotalRows - 1 - i);
    }
    for (size_t i = 0; i < kTotalRows; i += 97) {
        check_row(i);
    }
    pool->shutdown();
}

TEST_F(ParquetFileWriterTest, TestWriteBatchParallelColumnEncodeSaturatedPoolNoDeadlock) {
    // Saturate a 2-thread pool with 4 concurrent flush tasks that each dispatch helper tasks
    // onto the SAME pool. Cooperative cancellation must complete with zero deadlock.
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_BIGINT_DESC, TYPE_VARCHAR_DESC, TYPE_DOUBLE_DESC,
                                           TYPE_INT_DESC};

    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("parquet_saturated_ut").set_min_threads(2).set_max_threads(2).build(&pool));

    constexpr size_t kNumChunks = 17;
    constexpr size_t kRowsPerChunk = 4000;
    constexpr size_t kTotalRows = kNumChunks * kRowsPerChunk;

    std::vector<ChunkPtr> chunks;
    chunks.reserve(kNumChunks);
    for (size_t c = 0; c < kNumChunks; ++c) {
        auto chunk = std::make_shared<Chunk>();
        auto c0 = Int32Column::create();
        auto c1 = Int64Column::create();
        auto c2 = BinaryColumn::create();
        auto c3 = DoubleColumn::create();
        auto c4 = Int32Column::create();
        for (size_t r = 0; r < kRowsPerChunk; ++r) {
            int32_t v = static_cast<int32_t>(c * kRowsPerChunk + r);
            c0->append(v);
            c1->append(static_cast<int64_t>(v) * 3);
            c2->append(Slice("sat_" + std::to_string(v % 512)));
            c3->append(static_cast<double>(v) * 0.5);
            c4->append(-v);
        }
        chunk->append_column(std::move(c0), 0);
        chunk->append_column(std::move(c1), 1);
        chunk->append_column(std::move(c2), 2);
        chunk->append_column(std::move(c3), 3);
        chunk->append_column(std::move(c4), 4);
        chunks.push_back(std::move(chunk));
    }

    constexpr int kNumTasks = 4;
    std::vector<std::promise<Status>> results(kNumTasks);
    std::vector<std::future<Status>> futures;
    futures.reserve(kNumTasks);
    for (int t = 0; t < kNumTasks; ++t) {
        futures.push_back(results[t].get_future());
        ASSERT_OK(pool->submit_func([&, t]() {
            std::string path = "/parallel_sat_" + std::to_string(t) + ".parquet";
            auto out_res = _fs.new_writable_file(path);
            if (!out_res.ok()) {
                results[t].set_value(out_res.status());
                return;
            }
            auto out_stream = std::make_shared<parquet::ParquetOutputStream>(std::move(out_res.value()));
            auto evals = ColumnSlotIdEvaluator::from_types(type_descs);
            auto opts = std::make_shared<ParquetWriterOptions>();
            ParquetFileWriter writer(path, out_stream, _make_type_names(type_descs), type_descs, std::move(evals),
                                     TCompressionType::SNAPPY, opts, []() {});
            Status st = writer.init();
            if (!st.ok()) {
                results[t].set_value(st);
                return;
            }
            writer.set_encode_thread_pool(pool.get(), 4);
            st = writer.write_batch(chunks);
            if (!st.ok()) {
                results[t].set_value(st);
                return;
            }
            auto commit = writer.close();
            if (!commit.io_status.ok()) {
                results[t].set_value(commit.io_status);
                return;
            }
            if (commit.file_statistics.record_count != static_cast<int64_t>(kTotalRows)) {
                results[t].set_value(Status::InternalError("unexpected record count"));
                return;
            }
            results[t].set_value(Status::OK());
        }));
    }

    for (int t = 0; t < kNumTasks; ++t) {
        ASSERT_EQ(std::future_status::ready, futures[t].wait_for(std::chrono::seconds(30)))
                << "task " << t << " timed out (potential thread-pool deadlock)";
        ASSERT_OK(futures[t].get());
    }
    pool->shutdown();
}

TEST_F(ParquetFileWriterTest, TestInitFailureFollowedByCloseAndWriteNoCrash) {
    // Regression test for P1-1 (ParquetFileWriter side):
    // When init() fails (or was never called), _writer is nullptr. Calling close() (e.g. from
    // abort()) or write()/write_batch()/get_written_bytes() must not dereference nullptr or report
    // Status::OK().
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC};
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({1, 2}, {0, 0}), 0);
    chunk->append_column(ColumnTestHelper::build_nullable_column<Slice>({"a", "b"}, {0, 0}), 1);

    // 1) init() fails on unsupported compression -> write/write_batch/close/double-close stay safe.
    {
        bool rolled_back = false;
        ASSIGN_OR_ASSERT_FAIL(auto out_file, _fs.new_writable_file("/p1_1_bad_comp.parquet"));
        auto out_stream = std::make_shared<parquet::ParquetOutputStream>(std::move(out_file));
        ParquetFileWriter writer("/p1_1_bad_comp.parquet", out_stream, {"c0", "c1"}, type_descs,
                                 ColumnSlotIdEvaluator::from_types(type_descs), TCompressionType::UNKNOWN_COMPRESSION,
                                 _writer_options, [&]() { rolled_back = true; });
        Status init_st = writer.init();
        ASSERT_FALSE(init_st.ok());
        EXPECT_TRUE(init_st.is_not_supported()) << init_st;

        EXPECT_FALSE(writer.write(chunk.get()).ok());
        EXPECT_FALSE(writer.write_batch({chunk}).ok());
        Permutation perm{{0, 0}, {0, 1}};
        EXPECT_FALSE(writer.write_batch({chunk}, perm).ok());
        EXPECT_EQ(0, writer.get_written_bytes());

        auto commit = writer.close();
        EXPECT_FALSE(commit.io_status.ok());
        EXPECT_TRUE(commit.io_status.is_not_supported()) << commit.io_status;
        EXPECT_TRUE(out_stream->closed());
        ASSERT_TRUE(static_cast<bool>(commit.rollback_action));
        commit.rollback_action();
        EXPECT_TRUE(rolled_back);

        // Second close() must also be safe and non-OK.
        auto second_commit = writer.close();
        EXPECT_FALSE(second_commit.io_status.ok());
    }

    // 2) Never-initialized writer -> close() must return non-OK without crashing.
    {
        ASSIGN_OR_ASSERT_FAIL(auto out_file, _fs.new_writable_file("/p1_1_uninit.parquet"));
        auto out_stream = std::make_shared<parquet::ParquetOutputStream>(std::move(out_file));
        ParquetFileWriter writer("/p1_1_uninit.parquet", out_stream, {"c0", "c1"}, type_descs,
                                 ColumnSlotIdEvaluator::from_types(type_descs), TCompressionType::NO_COMPRESSION,
                                 _writer_options, []() {});
        auto commit = writer.close();
        EXPECT_FALSE(commit.io_status.ok());
        EXPECT_TRUE(out_stream->closed());
    }

    // 3) ParquetFileWriter::Open() throws when writing the PAR1/PARE header fails.
    //    init() must catch the exception, wipe key material, and return IOError; close() stays safe.
    {
        class FailingHeaderOutputStream final : public arrow::io::OutputStream {
        public:
            using arrow::io::OutputStream::Write;
            arrow::Status Write(const void* /*data*/, int64_t /*nbytes*/) override {
                return arrow::Status::IOError("injected header write failure");
            }
            arrow::Status Close() override {
                _closed = true;
                return arrow::Status::OK();
            }
            arrow::Result<int64_t> Tell() const override { return 0; }
            bool closed() const override { return _closed; }

        private:
            bool _closed = false;
        };

        auto enc_opts = std::make_shared<ParquetWriterOptions>();
        enc_opts->encryption_enabled = true;
        enc_opts->encryption_algorithm = "AES_GCM_V1";
        enc_opts->encryption_dek_length = 16;
        auto failing_stream = std::make_shared<FailingHeaderOutputStream>();
        ParquetFileWriter writer("/p1_1_open_throw.parquet", failing_stream, {"c0", "c1"}, type_descs,
                                 ColumnSlotIdEvaluator::from_types(type_descs), TCompressionType::NO_COMPRESSION,
                                 enc_opts, []() {});
        Status init_st = writer.init();
        ASSERT_FALSE(init_st.ok());
        EXPECT_TRUE(init_st.is_io_error()) << init_st;

        auto commit = writer.close();
        EXPECT_FALSE(commit.io_status.ok());
        EXPECT_TRUE(commit.io_status.is_io_error()) << commit.io_status;
        EXPECT_TRUE(commit.encryption_dek.empty());
        EXPECT_TRUE(commit.encryption_aad_prefix.empty());
        EXPECT_TRUE(failing_stream->closed());
    }
}

TEST_F(ParquetFileWriterTest, TestInitFailureWithAsyncFlushOutputStreamNoUAF) {
    // Regression test for P1-1 async _out_stream UAF:
    // When init() fails before AsyncFlushOutputStream is registered with AsyncFlushStreamPoller,
    // calling ParquetFileWriter::close() and immediately dropping both writer and AsyncFlushOutputStream
    // must NOT schedule an async close task accessing freed AsyncFlushOutputStream memory.
    _runtime_state->init_instance_mem_tracker();
    PriorityThreadPool io_pool("parquet_init_fail_uaf_ut", 2, 32);

    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC};
    auto column_evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types(type_descs));

    // Part A: Factory with real async PriorityThreadPool and failing init() (encryption_dek_length=0).
    // Stream is never enqueued into AsyncFlushStreamPoller; writer + stream are dropped right after close().
    auto fs = std::make_shared<MemoryFileSystem>();
    std::map<std::string, std::string> bad_enc_opts = {
            {"encryption_enabled", "true"},
            {"encryption_algorithm", "AES_GCM_V1"},
            {"encryption_dek_length", "0"},
    };
    ParquetFileWriterFactory bad_factory(fs, TCompressionType::NO_COMPRESSION, bad_enc_opts, {"c0", "c1"},
                                         column_evaluators, std::nullopt, &io_pool, _runtime_state);
    ASSERT_OK(bad_factory.init());

    for (int iter = 0; iter < 10; ++iter) {
        const std::string path = "/p1_1_async_init_fail_" + std::to_string(iter) + ".parquet";
        ASSIGN_OR_ASSERT_FAIL(auto ws, bad_factory.create(path));
        Status init_st = ws.writer->init();
        ASSERT_FALSE(init_st.ok());
        EXPECT_TRUE(init_st.is_invalid_argument()) << init_st;

        auto commit = ws.writer->close();
        EXPECT_FALSE(commit.io_status.ok());
        EXPECT_TRUE(commit.io_status.is_invalid_argument()) << commit.io_status;

        // Drop writer and AsyncFlushOutputStream immediately without poller registration.
        ws.writer.reset();
        ws.stream.reset();

        ASSERT_TRUE(static_cast<bool>(commit.rollback_action));
        commit.rollback_action();
        EXPECT_FALSE(fs->path_exists(path).ok());
    }

    // Part B: Direct AsyncFlushOutputStream with a SlowCloseWritableFile verifying zero async
    // close tasks are scheduled when init() never succeeded.
    class SlowCloseWritableFile final : public WritableFile {
    public:
        explicit SlowCloseWritableFile(std::atomic<int>* close_calls) : _close_calls(close_calls) {}
        Status append(const Slice& /*data*/) override { return Status::OK(); }
        Status appendv(const Slice* /*data*/, size_t /*cnt*/) override { return Status::OK(); }
        Status pre_allocate(uint64_t /*size*/) override { return Status::OK(); }
        Status close() override {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            _close_calls->fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }
        Status flush(FlushMode /*mode*/) override { return Status::OK(); }
        Status sync() override { return Status::OK(); }
        uint64_t size() const override { return 0; }
        const std::string& filename() const override { return _filename; }

    private:
        std::atomic<int>* _close_calls;
        std::string _filename = "/p1_1_slow_close.parquet";
    };

    std::atomic<int> close_calls{0};
    {
        auto async_stream = std::make_unique<AsyncFlushOutputStream>(
                std::make_unique<SlowCloseWritableFile>(&close_calls), &io_pool, _runtime_state);
        auto parquet_stream = std::make_shared<parquet::AsyncParquetOutputStream>(async_stream.get());
        auto writer = std::make_unique<ParquetFileWriter>(
                "/p1_1_slow_close.parquet", parquet_stream, std::vector<std::string>{"c0", "c1"}, type_descs,
                ColumnSlotIdEvaluator::from_types(type_descs), TCompressionType::UNKNOWN_COMPRESSION, _writer_options,
                []() {});
        ASSERT_FALSE(writer->init().ok());
        auto commit = writer->close();
        EXPECT_FALSE(commit.io_status.ok());
        writer.reset();
        parquet_stream.reset();
        async_stream.reset();
    }

    // Part C: Positive control — initialized async writer registered with AsyncFlushStreamPoller
    // still closes its AsyncFlushOutputStream normally so the poller completes cleanly.
    {
        ParquetFileWriterFactory ok_factory(fs, TCompressionType::NO_COMPRESSION, {}, {"c0", "c1"}, column_evaluators,
                                            std::nullopt, &io_pool, _runtime_state);
        ASSERT_OK(ok_factory.init());
        const std::string ok_path = "/p1_1_async_ok.parquet";
        ASSIGN_OR_ASSERT_FAIL(auto ws, ok_factory.create(ok_path));
        ASSERT_OK(ws.writer->init());
        std::shared_ptr<AsyncFlushOutputStream> shared_stream = std::move(ws.stream);
        AsyncFlushStreamPoller poller;
        poller.enqueue(shared_stream);

        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnTestHelper::build_nullable_column<int32_t>({1, 2}, {0, 0}), 0);
        chunk->append_column(ColumnTestHelper::build_nullable_column<Slice>({"x", "y"}, {0, 0}), 1);
        ASSERT_OK(ws.writer->write_batch({chunk}));
        auto commit = ws.writer->close();
        ASSERT_OK(commit.io_status);
        EXPECT_EQ(2, commit.file_statistics.record_count);
        ws.writer.reset();
        shared_stream.reset();

        bool finished = false;
        Status poll_st;
        for (int i = 0; i < 500; ++i) {
            auto [st, done] = poller.poll();
            poll_st.update(st);
            if (done) {
                finished = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        ASSERT_TRUE(finished);
        ASSERT_OK(poll_st);
    }

    io_pool.shutdown();
    io_pool.join();
    EXPECT_EQ(0, close_calls.load());
}

TEST_F(ParquetFileWriterTest, TestParallelColumnEncodeMidSubmissionExceptionSafety) {
    // Regression test for P1-5:
    // If submitting helper #k throws std::bad_alloc after earlier helpers have already been
    // submitted and started executing, run_parallel_columns_with_submitter must cancel remaining
    // helpers and wait for all active helpers to finish BEFORE unwinding to caller stack frames.
    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("parquet_p1_5_ut").set_min_threads(4).set_max_threads(4).build(&pool));

    const std::vector<TypeDescriptor> type_descs(8, TYPE_INT_DESC);
    std::atomic<bool> helper_entered{false};
    std::mutex entered_mu;
    std::condition_variable entered_cv;
    std::atomic<bool> function_exited{false};
    std::atomic<int> active_callbacks{0};
    std::atomic<int> callbacks_after_exit{0};
    std::atomic<int> total_callbacks{0};
    int active_at_exit = -1;
    bool caught_bad_alloc = false;

    {
        // Stack-owned buffer referenced by encode_col; destroyed immediately on scope exit so
        // ASAN will also catch any dangling callback surviving unwind.
        std::vector<int64_t> stack_canary(type_descs.size(), 0);
        int submit_count = 0;

        try {
            (void)parquet::run_parallel_columns_with_submitter(
                    type_descs, 4, 4,
                    [&](std::function<void()> task) -> Status {
                        ++submit_count;
                        if (submit_count == 1) {
                            return pool->submit_func(std::move(task));
                        }
                        if (submit_count == 2) {
                            // Wait until helper #1 is actively executing inside encode_col, then
                            // submit helper #2 so both active and queued helpers are exercised.
                            std::unique_lock<std::mutex> ul(entered_mu);
                            entered_cv.wait_for(ul, std::chrono::seconds(5),
                                                [&]() { return helper_entered.load(std::memory_order_acquire); });
                            return pool->submit_func(std::move(task));
                        }
                        // Mid-submission OOM on helper #3!
                        throw std::bad_alloc();
                    },
                    [&](size_t col_idx) -> Status {
                        active_callbacks.fetch_add(1, std::memory_order_acq_rel);
                        DeferOp dec([&]() { active_callbacks.fetch_sub(1, std::memory_order_acq_rel); });
                        {
                            std::lock_guard<std::mutex> lg(entered_mu);
                            helper_entered.store(true, std::memory_order_release);
                        }
                        entered_cv.notify_all();
                        std::this_thread::sleep_for(std::chrono::milliseconds(20));
                        if (function_exited.load(std::memory_order_acquire)) {
                            callbacks_after_exit.fetch_add(1, std::memory_order_relaxed);
                        } else {
                            stack_canary[col_idx] += 1;
                        }
                        total_callbacks.fetch_add(1, std::memory_order_relaxed);
                        return Status::OK();
                    });
        } catch (const std::bad_alloc&) {
            caught_bad_alloc = true;
            active_at_exit = active_callbacks.load(std::memory_order_acquire);
            function_exited.store(true, std::memory_order_release);
        }
    }

    // Wait for all pool tasks (including any queued helper tasks that were cancelled) to drain.
    pool->wait();
    EXPECT_TRUE(caught_bad_alloc);
    EXPECT_TRUE(helper_entered.load());
    EXPECT_GT(total_callbacks.load(), 0);
    EXPECT_EQ(0, active_at_exit);
    EXPECT_EQ(0, callbacks_after_exit.load());

    // Also verify non-std::exception thrown inside encode_col is caught cleanly without std::terminate.
    Status non_std_st = parquet::run_parallel_columns_with_submitter(
            type_descs, 4, 4, [&](std::function<void()> task) { return pool->submit_func(std::move(task)); },
            [&](size_t col_idx) -> Status {
                if (col_idx == 2) {
                    throw 42;
                }
                return Status::OK();
            });
    EXPECT_FALSE(non_std_st.ok());
    EXPECT_TRUE(non_std_st.is_internal_error()) << non_std_st;

    pool->shutdown();
}

TEST_F(ParquetFileWriterTest, TestWriteBatchUnsortedSerialWithConstAndConstNullColumns) {
    // Regression test for P1-6 (unsorted serial single-leaf path + multi-leaf nested Struct fallback):
    // ConstColumn (e.g. 1,250-row const VARCHAR with only 1 underlying string) and Const(Null)
    // (Nullable(Int8) placeholder) must write cleanly without OOB offset reads, bad down_casts,
    // or in-place mutation of shared input chunks.
    TypeDescriptor dec128_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 18, 2);
    auto type_int_array = TypeDescriptor::from_logical_type(TYPE_ARRAY);
    type_int_array.children.push_back(TYPE_INT_DESC);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC, dec128_desc,
                                           type_int_array};

    _compression_type = TCompressionType::SNAPPY;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    constexpr size_t kRowsPerChunk = 1250;
    constexpr size_t kNumChunks = 4;
    constexpr size_t kTotalRows = kRowsPerChunk * kNumChunks;

    auto expected = std::make_shared<Chunk>();
    for (size_t i = 0; i < type_descs.size(); ++i) {
        expected->append_column(ColumnHelper::create_column(type_descs[i], true), static_cast<SlotId>(i));
    }

    std::vector<ChunkPtr> chunks;
    chunks.reserve(kNumChunks);
    for (size_t c = 0; c < kNumChunks; ++c) {
        auto chunk = std::make_shared<Chunk>();
        if (c == 1) {
            // Chunk 1: ConstColumn across INT, VARCHAR (1250 rows), BIGINT, DECIMAL128, and Const(Null) ARRAY.
            chunk->append_column(ColumnHelper::create_const_column<TYPE_INT>(42, kRowsPerChunk), 0);
            chunk->append_column(
                    ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("const_varchar_1250"), kRowsPerChunk), 1);
            chunk->append_column(ColumnHelper::create_const_column<TYPE_BIGINT>(-9876543210LL, kRowsPerChunk), 2);
            chunk->append_column(ColumnHelper::create_const_decimal_column<TYPE_DECIMAL128>(
                                         static_cast<int128_t>(123456), 18, 2, kRowsPerChunk),
                                 3);
            chunk->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 4);

            for (size_t r = 0; r < kRowsPerChunk; ++r) {
                expected->get_column_raw_ptr_by_index(0)->append_datum(Datum(int32_t{42}));
                expected->get_column_raw_ptr_by_index(1)->append_datum(Datum(Slice("const_varchar_1250")));
                expected->get_column_raw_ptr_by_index(2)->append_datum(Datum(int64_t{-9876543210LL}));
                expected->get_column_raw_ptr_by_index(3)->append_datum(Datum(static_cast<int128_t>(123456)));
                expected->get_column_raw_ptr_by_index(4)->append_nulls(1);
            }
        } else if (c == 2) {
            // Chunk 2: Const(Null) across INT, VARCHAR, BIGINT, DECIMAL128 + normal ARRAY<INT>.
            chunk->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 0);
            chunk->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 1);
            chunk->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 2);
            chunk->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 3);

            auto arr_elems = NullableColumn::create(Int32Column::create(), NullColumn::create());
            auto arr_offsets = UInt32Column::create();
            arr_offsets->append(0);
            auto arr_nulls = NullColumn::create();
            uint32_t off = 0;
            for (size_t r = 0; r < kRowsPerChunk; ++r) {
                arr_nulls->append(0);
                arr_elems->append_datum(Datum(static_cast<int32_t>(r)));
                off += 1;
                arr_offsets->append(off);
            }
            auto arr_col = NullableColumn::create(ArrayColumn::create(std::move(arr_elems), std::move(arr_offsets)),
                                                  std::move(arr_nulls));
            expected->get_column_raw_ptr_by_index(0)->append_nulls(kRowsPerChunk);
            expected->get_column_raw_ptr_by_index(1)->append_nulls(kRowsPerChunk);
            expected->get_column_raw_ptr_by_index(2)->append_nulls(kRowsPerChunk);
            expected->get_column_raw_ptr_by_index(3)->append_nulls(kRowsPerChunk);
            expected->get_column_raw_ptr_by_index(4)->append(*arr_col, 0, kRowsPerChunk);
            chunk->append_column(std::move(arr_col), 4);
        } else {
            // Chunks 0 and 3: normal columns (mixing non-nullable on chunk 3 and Const BIGINT on chunk 3).
            auto c0_data = Int32Column::create();
            auto c0_null = NullColumn::create();
            auto c1_data = BinaryColumn::create();
            auto c1_null = NullColumn::create();
            auto c2_data = Int64Column::create();
            auto c2_null = NullColumn::create();
            auto c3_data = Decimal128Column::create(18, 2);
            auto c3_null = NullColumn::create();
            auto arr_elems = NullableColumn::create(Int32Column::create(), NullColumn::create());
            auto arr_offsets = UInt32Column::create();
            arr_offsets->append(0);
            auto arr_nulls = NullColumn::create();
            uint32_t off = 0;

            for (size_t r = 0; r < kRowsPerChunk; ++r) {
                int32_t val = static_cast<int32_t>(c * kRowsPerChunk + r);
                c0_data->append(val);
                c0_null->append(c == 3 ? 0 : ((r % 11 == 0) ? 1 : 0));

                if (r % 13 == 0) {
                    c1_data->append(Slice(""));
                    c1_null->append(1);
                } else {
                    std::string s = "norm_" + std::to_string(c) + "_" + std::to_string(r);
                    c1_data->append(Slice(s));
                    c1_null->append(0);
                }

                c2_data->append(static_cast<int64_t>(val) * 10);
                c2_null->append((r % 17 == 0) ? 1 : 0);

                c3_data->append(static_cast<int128_t>(val) * 100);
                c3_null->append((r % 19 == 0) ? 1 : 0);

                if (r % 7 == 0) {
                    arr_nulls->append(1);
                    arr_offsets->append(off);
                } else {
                    arr_nulls->append(0);
                    arr_elems->append_datum(Datum(val));
                    arr_elems->append_datum(Datum(val + 1));
                    off += 2;
                    arr_offsets->append(off);
                }
            }

            if (c == 3) {
                for (size_t r = 0; r < kRowsPerChunk; ++r) {
                    expected->get_column_raw_ptr_by_index(0)->append_datum(c0_data->get(r));
                }
                chunk->append_column(std::move(c0_data), 0);
            } else {
                auto col0 = NullableColumn::create(std::move(c0_data), std::move(c0_null));
                expected->get_column_raw_ptr_by_index(0)->append(*col0, 0, kRowsPerChunk);
                chunk->append_column(std::move(col0), 0);
            }

            auto col1 = NullableColumn::create(std::move(c1_data), std::move(c1_null));
            expected->get_column_raw_ptr_by_index(1)->append(*col1, 0, kRowsPerChunk);
            chunk->append_column(std::move(col1), 1);

            if (c == 3) {
                chunk->append_column(ColumnHelper::create_const_column<TYPE_BIGINT>(777, kRowsPerChunk), 2);
                for (size_t r = 0; r < kRowsPerChunk; ++r) {
                    expected->get_column_raw_ptr_by_index(2)->append_datum(Datum(int64_t{777}));
                }
            } else {
                auto col2 = NullableColumn::create(std::move(c2_data), std::move(c2_null));
                expected->get_column_raw_ptr_by_index(2)->append(*col2, 0, kRowsPerChunk);
                chunk->append_column(std::move(col2), 2);
            }

            auto col3 = NullableColumn::create(std::move(c3_data), std::move(c3_null));
            expected->get_column_raw_ptr_by_index(3)->append(*col3, 0, kRowsPerChunk);
            chunk->append_column(std::move(col3), 3);

            auto col4 = NullableColumn::create(ArrayColumn::create(std::move(arr_elems), std::move(arr_offsets)),
                                               std::move(arr_nulls));
            expected->get_column_raw_ptr_by_index(4)->append(*col4, 0, kRowsPerChunk);
            chunk->append_column(std::move(col4), 4);
        }
        chunks.push_back(std::move(chunk));
    }

    ASSERT_OK(writer->write_batch(chunks));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(kTotalRows, result.file_statistics.record_count);

    // CoW check: original ConstColumns in chunks[1] must remain untouched.
    ASSERT_TRUE(chunks[1]->get_column_by_index(1)->is_constant());
    EXPECT_EQ(1U, down_cast<const ConstColumn*>(chunks[1]->get_column_by_index(1).get())->data_column()->size());
    ASSERT_TRUE(chunks[1]->get_column_by_index(4)->only_null());

    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(kTotalRows, read_chunk->num_rows());
    parquet::Utils::assert_equal_chunk(expected.get(), read_chunk.get());

    // Part B: Multi-leaf Struct with nested ConstColumn field + Const(Null) struct across 2 chunks
    // (exercises ChunkWriter::write(Chunk*) buffered fallback path).
    auto struct_type = TypeDescriptor::from_logical_type(TYPE_STRUCT);
    struct_type.children = {TYPE_INT_DESC, TYPE_VARCHAR_DESC};
    struct_type.field_names = {"a", "b"};
    std::vector<TypeDescriptor> struct_descs{TYPE_INT_DESC, struct_type};

    _file_path = "/p1_6_struct_const.parquet";
    ASSIGN_OR_ASSERT_FAIL(auto struct_out_file, _fs.new_writable_file(_file_path));
    _output_stream = std::make_unique<parquet::ParquetOutputStream>(std::move(struct_out_file));
    ASSIGN_OR_ASSERT_FAIL(auto struct_writer, _create_writer(struct_descs, {}, {"id", "s"}));

    auto s_chunk0 = std::make_shared<Chunk>();
    s_chunk0->append_column(ColumnHelper::create_const_column<TYPE_INT>(7, kRowsPerChunk), 0);
    {
        auto field_a = Int32Column::create();
        for (size_t r = 0; r < kRowsPerChunk; ++r) {
            field_a->append(static_cast<int32_t>(r));
        }
        auto field_b = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("nested_const_str"), kRowsPerChunk);
        Columns fields{NullableColumn::create(std::move(field_a), NullColumn::create(kRowsPerChunk, 0)),
                       std::move(field_b)};
        auto st_col = StructColumn::create(fields, std::vector<std::string>{"a", "b"});
        s_chunk0->append_column(NullableColumn::create(std::move(st_col), NullColumn::create(kRowsPerChunk, 0)), 1);
    }

    auto s_chunk1 = std::make_shared<Chunk>();
    s_chunk1->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 0);
    s_chunk1->append_column(ColumnHelper::create_const_null_column(kRowsPerChunk), 1);

    ASSERT_OK(struct_writer->write_batch({s_chunk0, s_chunk1}));
    auto struct_res = struct_writer->close();
    ASSERT_OK(struct_res.io_status);
    EXPECT_EQ(2 * kRowsPerChunk, struct_res.file_statistics.record_count);

    auto read_struct = _read_all_rows(struct_descs, {"id", "s"});
    ASSERT_NE(read_struct, nullptr);
    ASSERT_EQ(2 * kRowsPerChunk, read_struct->num_rows());
    for (size_t r = 0; r < kRowsPerChunk; ++r) {
        EXPECT_EQ("7", read_struct->get_column_by_index(0)->debug_item(r));
        EXPECT_EQ("{a:" + std::to_string(r) + ",b:'nested_const_str'}",
                  read_struct->get_column_by_index(1)->debug_item(r));
    }
    for (size_t r = kRowsPerChunk; r < 2 * kRowsPerChunk; ++r) {
        EXPECT_EQ("NULL", read_struct->get_column_by_index(0)->debug_item(r));
        EXPECT_EQ("NULL", read_struct->get_column_by_index(1)->debug_item(r));
    }
}

TEST_F(ParquetFileWriterTest, TestWriteBatchUnsortedParallelWithConstAndConstNullColumns) {
    // Regression test for P1-6 (unsorted parallel path: >= 65536 rows and >= 4 single-leaf columns):
    // Exercises ConstColumn (VARCHAR, INT, BIGINT, DOUBLE, DECIMAL128), Const(Null), and shared
    // ConstColumn pointers reused across chunks under concurrent column-encoding threads.
    TypeDescriptor dec128_desc = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 18, 2);
    std::vector<TypeDescriptor> type_descs{TYPE_INT_DESC, TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC, TYPE_DOUBLE_DESC,
                                           dec128_desc};

    _compression_type = TCompressionType::SNAPPY;
    ASSIGN_OR_ASSERT_FAIL(auto writer, _create_writer(type_descs));

    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("parquet_p1_6_parallel_ut").set_min_threads(2).set_max_threads(4).build(&pool));
    writer->set_encode_thread_pool(pool.get(), 4);

    constexpr size_t kNumChunks = 18;
    constexpr size_t kRowsPerChunk = 4000;
    constexpr size_t kTotalRows = kNumChunks * kRowsPerChunk;

    // Shared ConstColumns reused across multiple chunks to verify CoW thread-safety.
    ColumnPtr shared_const_str =
            ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice("parallel_const_varchar_4000"), kRowsPerChunk);
    ColumnPtr shared_const_int = ColumnHelper::create_const_column<TYPE_INT>(99999, kRowsPerChunk);
    std::vector<ColumnPtr> shared_const_nulls;
    shared_const_nulls.reserve(type_descs.size());
    for (size_t col_i = 0; col_i < type_descs.size(); ++col_i) {
        shared_const_nulls.push_back(ColumnHelper::create_const_null_column(kRowsPerChunk));
    }

    std::vector<ChunkPtr> chunks;
    chunks.reserve(kNumChunks);
    for (size_t c = 0; c < kNumChunks; ++c) {
        auto chunk = std::make_shared<Chunk>();
        if (c % 6 == 1) {
            // All-const non-null chunk (reusing shared ConstColumns for cols 0 and 1).
            chunk->append_column(shared_const_int, 0);
            chunk->append_column(shared_const_str, 1);
            chunk->append_column(ColumnHelper::create_const_column<TYPE_BIGINT>(1234567890123LL, kRowsPerChunk), 2);
            chunk->append_column(ColumnHelper::create_const_column<TYPE_DOUBLE>(3.5, kRowsPerChunk), 3);
            chunk->append_column(ColumnHelper::create_const_decimal_column<TYPE_DECIMAL128>(
                                         static_cast<int128_t>(55500), 18, 2, kRowsPerChunk),
                                 4);
        } else if (c % 6 == 2) {
            // All Const(Null) chunk (reusing per-column shared Const(Null) across multiple chunks).
            for (size_t col_i = 0; col_i < type_descs.size(); ++col_i) {
                chunk->append_column(shared_const_nulls[col_i], static_cast<SlotId>(col_i));
            }
        } else {
            // Normal chunk mixed with some nulls.
            auto c0_data = Int32Column::create();
            auto c0_null = NullColumn::create();
            auto c1_data = BinaryColumn::create();
            auto c1_null = NullColumn::create();
            auto c2_data = Int64Column::create();
            auto c2_null = NullColumn::create();
            auto c3_data = DoubleColumn::create();
            auto c3_null = NullColumn::create();
            auto c4_data = Decimal128Column::create(18, 2);
            auto c4_null = NullColumn::create();
            for (size_t r = 0; r < kRowsPerChunk; ++r) {
                int64_t g = static_cast<int64_t>(c * kRowsPerChunk + r);
                c0_data->append(static_cast<int32_t>(g));
                c0_null->append((r % 31 == 0) ? 1 : 0);
                if (r % 29 == 0) {
                    c1_data->append(Slice(""));
                    c1_null->append(1);
                } else {
                    c1_data->append(Slice("par_" + std::to_string(c) + "_" + std::to_string(r)));
                    c1_null->append(0);
                }
                c2_data->append(g * 17);
                c2_null->append(0);
                c3_data->append(static_cast<double>(g) * 0.5);
                c3_null->append((r % 37 == 0) ? 1 : 0);
                c4_data->append(static_cast<int128_t>(g) * 100);
                c4_null->append((r % 41 == 0) ? 1 : 0);
            }
            chunk->append_column(NullableColumn::create(std::move(c0_data), std::move(c0_null)), 0);
            chunk->append_column(NullableColumn::create(std::move(c1_data), std::move(c1_null)), 1);
            chunk->append_column(NullableColumn::create(std::move(c2_data), std::move(c2_null)), 2);
            chunk->append_column(NullableColumn::create(std::move(c3_data), std::move(c3_null)), 3);
            chunk->append_column(NullableColumn::create(std::move(c4_data), std::move(c4_null)), 4);
        }
        chunks.push_back(std::move(chunk));
    }

    ASSERT_OK(writer->write_batch(chunks));
    auto result = writer->close();
    ASSERT_OK(result.io_status);
    EXPECT_EQ(0, writer->get_allocated_bytes());
    EXPECT_EQ(kTotalRows, result.file_statistics.record_count);

    // CoW check: shared ConstColumns must remain unmodified after parallel encoding.
    ASSERT_TRUE(shared_const_str->is_constant());
    EXPECT_EQ(1U, down_cast<const ConstColumn*>(shared_const_str.get())->data_column()->size());
    ASSERT_TRUE(shared_const_int->is_constant());
    EXPECT_EQ(1U, down_cast<const ConstColumn*>(shared_const_int.get())->data_column()->size());
    for (const auto& col : shared_const_nulls) {
        ASSERT_TRUE(col->only_null());
    }

    auto read_chunk = _read_all_rows(type_descs);
    ASSERT_NE(read_chunk, nullptr);
    ASSERT_EQ(kTotalRows, read_chunk->num_rows());

    auto check_row = [&](size_t chunk_idx, size_t row_in_chunk) {
        const size_t global_row = chunk_idx * kRowsPerChunk + row_in_chunk;
        const auto& src = chunks[chunk_idx];
        for (size_t col_i = 0; col_i < type_descs.size(); ++col_i) {
            const auto& src_col = src->get_column_by_index(col_i);
            std::string expected_str;
            if (src_col->only_null()) {
                expected_str = "NULL";
            } else if (src_col->is_constant()) {
                expected_str = down_cast<const ConstColumn*>(src_col.get())->data_column()->debug_item(0);
            } else {
                expected_str = src_col->debug_item(row_in_chunk);
            }
            EXPECT_EQ(expected_str, read_chunk->get_column_by_index(col_i)->debug_item(global_row))
                    << "mismatch at chunk=" << chunk_idx << ", row=" << row_in_chunk << ", col=" << col_i;
        }
    };

    for (size_t c = 0; c < kNumChunks; ++c) {
        // Check edges + dense samples of every chunk (const, const-null, and normal).
        check_row(c, 0);
        check_row(c, 1);
        check_row(c, kRowsPerChunk / 2);
        check_row(c, kRowsPerChunk - 1);
        for (size_t r = 0; r < kRowsPerChunk; r += 113) {
            check_row(c, r);
        }
    }
    pool->shutdown();
}

} // namespace starrocks::formats
