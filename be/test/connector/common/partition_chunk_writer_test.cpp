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

#include "connector/common/partition_chunk_writer.h"

#include <gmock/gmock.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <future>
#include <limits>
#include <set>
#include <stdexcept>
#include <thread>

#include "base/concurrency/await.h"
#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk_factory.h"
#include "column/map_column.h"
#include "column/struct_column.h"
#include "common/config_connector_sink_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/system/cpu_info.h"
#include "compute_env/load_spill/load_spill_block_merge_executor.h"
#include "compute_env/spill/dir_manager.h"
#include "connector/common/connector_sink_executor.h"
#include "connector/common/memtable_partition_chunk_writer.h"
#include "connector/common/partition_chunk_writer_memory_manager.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/column_evaluator.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/parquet/parquet_test_util/util.h"
#include "formats/utils.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "runtime/chunk_helper.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "runtime/service_contexts.h"

namespace starrocks::connector {
namespace {

using FileCommitResult = formats::FileCommitResult;
using WriterAndStream = formats::WriterAndStream;
using Stream = formats::AsyncFlushOutputStream;
using ::testing::Return;
using ::testing::ByMove;
using ::testing::_;

class PartitionChunkWriterTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        CpuInfo::init();
        config::vector_chunk_size = 4096;
    }

    void SetUp() override {
        ASSERT_OK(FileSystem::Default()->create_dir_recursive(kLocalSpillDir));
        ASSIGN_OR_ABORT(auto local_fs, FileSystemFactory::CreateSharedFromString(kLocalSpillDir));
        _local_spill_dir_mgr = std::make_unique<spill::DirManager>(std::vector<std::shared_ptr<spill::Dir>>{
                std::make_shared<spill::Dir>(kLocalSpillDir, local_fs, std::numeric_limits<int64_t>::max())});
        _merge_executor = std::make_unique<LoadSpillBlockMergeExecutor>();
        ASSERT_OK(_merge_executor->init());
        _runtime_services.spill_dir_mgr = _local_spill_dir_mgr.get();
        _runtime_services.load_spill_block_merge_executor = _merge_executor.get();
        _query_execution_services.runtime = &_runtime_services;
        _runtime_state = std::make_unique<RuntimeState>();
        _runtime_state->set_query_execution_services(&_query_execution_services);
        _spill_executor = std::make_unique<ConnectorSinkSpillExecutor>();
        ASSERT_OK(_spill_executor->init());
    }

    void TearDown() override {
        _spill_executor.reset();
        _runtime_state.reset();
        _merge_executor.reset();
        _local_spill_dir_mgr.reset();
        (void)FileSystem::Default()->delete_dir_recursive(kLocalSpillDir);
    }

    // Defined below, once the mock writer/helper types it needs are declared
    void test_sorted_spill_with_null(bool is_asc, bool is_null_first, const std::vector<std::string>& expected);

    constexpr static const char* const kLocalSpillDir = "./partition_chunk_writer_local_spill";
    ObjectPool _pool;
    RuntimeServices _runtime_services;
    QueryExecutionServices _query_execution_services;
    std::unique_ptr<spill::DirManager> _local_spill_dir_mgr;
    std::unique_ptr<LoadSpillBlockMergeExecutor> _merge_executor;
    std::unique_ptr<RuntimeState> _runtime_state;
    std::unique_ptr<ConnectorSinkSpillExecutor> _spill_executor;
};

class MockFileWriterFactory : public formats::FileWriterFactory {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(StatusOr<WriterAndStream>, create, (const std::string&), (const override));
};

class WriterHelper {
public:
    static WriterHelper* instance() {
        static WriterHelper helper;
        return &helper;
    }

    Status write(Chunk* chunk) {
        if (!_tmp_chunk) {
            _tmp_chunk = chunk->clone_empty();
        }
        _tmp_chunk->append(*chunk, 0, chunk->num_rows());
        ;
        return Status::OK();
    }

    int64_t commit() {
        if (!_tmp_chunk) {
            return 0;
        }
        ChunkPtr result_chunk = _tmp_chunk->clone_empty(_tmp_chunk->num_rows());
        result_chunk->append(*_tmp_chunk, 0, _tmp_chunk->num_rows());
        _result_chunks.push_back(result_chunk);
        size_t num_rows = result_chunk->num_rows();
        _tmp_chunk.reset();
        return num_rows;
    }

    void reset() {
        if (_tmp_chunk) {
            _tmp_chunk.reset();
        }
        _result_chunks.clear();
    }

    int64_t written_bytes() { return _tmp_chunk ? _tmp_chunk->bytes_usage() : 0; }

    int64_t written_rows() { return _tmp_chunk != nullptr ? _tmp_chunk->num_rows() : 0; }

    int64_t result_rows() {
        int64_t num_rows = 0;
        for (auto& chunk : _result_chunks) {
            num_rows += chunk->num_rows();
        }
        return num_rows;
    }

    std::vector<ChunkPtr>& result_chunks() { return _result_chunks; }

private:
    WriterHelper() {}

    ChunkPtr _tmp_chunk = nullptr;
    std::vector<ChunkPtr> _result_chunks;
};

class MockWriter : public formats::FileWriter {
public:
    MockWriter() {}
    MOCK_METHOD(Status, init, (), (override));

    int64_t get_allocated_bytes() override {
        return _allocated_bytes >= 0 ? _allocated_bytes : WriterHelper::instance()->written_bytes();
    }

    void set_allocated_bytes(int64_t allocated_bytes) { _allocated_bytes = allocated_bytes; }

    int64_t get_written_bytes() override {
        return _written_bytes >= 0 ? _written_bytes : WriterHelper::instance()->written_bytes();
    }

    void set_written_bytes(int64_t written_bytes) { _written_bytes = written_bytes; }

    Status write(Chunk* chunk) override { return WriterHelper::instance()->write(chunk); }

    int64_t get_flush_batch_size() override { return _flush_batch_size; }

    void set_flush_batch_size(int64_t flush_batch_size) { _flush_batch_size = flush_batch_size; }

    FileCommitResult close() override {
        size_t num_rows = WriterHelper::instance()->commit();
        FileCommitResult commit_result = {
                .io_status = Status::OK(),
                .format = formats::PARQUET,
                .file_statistics =
                        {
                                .record_count = static_cast<int64_t>(num_rows),
                        },
                .location = "path/to/directory/data.parquet",
        };
        return commit_result;
    }

private:
    int64_t _flush_batch_size = 128L * 1024 * 1024; // 128MB
    int64_t _allocated_bytes = -1;
    int64_t _written_bytes = -1;
};

class MockFile : public WritableFile {
public:
    MOCK_METHOD(Status, append, (const Slice& data), (override));
    MOCK_METHOD(Status, appendv, (const Slice* data, size_t cnt), (override));
    MOCK_METHOD(Status, pre_allocate, (uint64_t size), (override));
    MOCK_METHOD(Status, close, (), (override));
    MOCK_METHOD(Status, flush, (FlushMode mode), (override));
    MOCK_METHOD(Status, sync, (), (override));
    MOCK_METHOD(uint64_t, size, (), (const, override));
    MOCK_METHOD(const std::string&, filename, (), (const, override));
};

class MockPoller : public formats::AsyncFlushStreamPoller {
public:
    MOCK_METHOD(void, enqueue, (std::shared_ptr<Stream> stream), (override));
};

TEST_F(PartitionChunkWriterTest, buffer_partition_chunk_writer) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    {
        writer_helper->reset();
        // Create partition writer
        auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
        auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
        EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
            WriterAndStream ws;
            ws.writer = std::make_unique<MockWriter>();
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        });

        auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
                BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
        auto partition_chunk_writer_factory =
                std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
        std::vector<int8_t> partition_field_null_list;
        auto partition_writer = partition_chunk_writer_factory->create("c1", partition_field_null_list);
        bool commited = false;
        auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
        auto poller = MockPoller();
        partition_writer->set_io_poller(&poller);
        partition_writer->set_commit_callback(commit_callback);
        EXPECT_OK(partition_writer->init());

        // Create a chunk
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa"));

        // Write chunk
        auto ret = partition_writer->write(chunk);
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 1);
        EXPECT_EQ(writer_helper->result_rows(), 0);

        // Flush chunk
        ret = partition_writer->flush();
        EXPECT_EQ(ret.ok(), true);
        ret = partition_writer->wait_flush();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(partition_writer->is_finished(), true);
        EXPECT_EQ(partition_writer->get_written_bytes(), 0);
        EXPECT_EQ(partition_writer->get_flushable_bytes(), 0);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 1);
    }
    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, spill_partition_chunk_writer) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 100, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             nullptr});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Normal write and flush to file
    {
        writer_helper->reset();
        // Create a chunk
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa"));

        // Write chunk
        auto ret = partition_writer->write(chunk);
        EXPECT_EQ(ret.ok(), true);
        EXPECT_GT(partition_writer->get_written_bytes(), 0);
        EXPECT_EQ(partition_writer->get_flushable_bytes(), chunk->bytes_usage());

        // Flush chunk
        ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 1);
    }

    // Write and spill
    {
        // Reset states
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        // Create a chunk
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa"));

        for (size_t i = 0; i < 3; ++i) {
            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            EXPECT_GT(partition_writer->get_flushable_bytes(), 0);
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        // When is_finished() is true, it guarantees both the merge task is done and commited flag is set
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(partition_writer->is_finished(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 3);
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, spill_writer_for_complex_types) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc c1{"c1", TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY)};
    c1.type.children.push_back(TYPE_INT_DESC);

    parquet::Utils::SlotDesc c2{"c2", TypeDescriptor::from_logical_type(LogicalType::TYPE_MAP)};
    c2.type.children.push_back(TYPE_VARCHAR_DESC);
    c2.type.children.push_back(TYPE_INT_DESC);

    parquet::Utils::SlotDesc c3{"c3", TypeDescriptor::from_logical_type(LogicalType::TYPE_STRUCT)};
    c3.type.children.push_back(TYPE_VARCHAR_DESC);
    c3.type.children.push_back(TYPE_INT_DESC);
    c3.type.field_names.emplace_back("c3_name");
    c3.type.field_names.emplace_back("c3_age");

    // ARRAY<TIME>: TIME has no storage type and is spilled as DOUBLE.
    parquet::Utils::SlotDesc c4{"c4", TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY)};
    c4.type.children.push_back(TypeDescriptor(TYPE_TIME));

    parquet::Utils::SlotDesc slot_descs[] = {c1, c2, c3, c4, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 100, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             nullptr});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Write and spill
    {
        // Reset states
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        for (size_t i = 0; i < 3; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);

            // Fill ARRAY<INT>
            {
                auto* nullable_column = down_cast<NullableColumn*>(chunk->get_column_raw_ptr_by_index(0));
                auto* col = down_cast<ArrayColumn*>(nullable_column->data_column_raw_ptr());
                auto* elements = col->elements_column_raw_ptr();
                auto* offsets = col->offsets_column_raw_ptr();

                // row 0: [1,2]
                elements->append_datum(Datum(int32_t(1)));
                elements->append_datum(Datum(int32_t(2)));

                // row 1: [3]
                offsets->append(2);
                elements->append_datum(Datum(int32_t(3)));

                // row 2: []
                offsets->append(3);

                // row 3: [4,5,6]
                offsets->append(3);
                elements->append_datum(Datum(int32_t(4)));
                elements->append_datum(Datum(int32_t(5)));
                elements->append_datum(Datum(int32_t(6)));
                offsets->append(elements->size());
                nullable_column->resize(4);
            }

            // Fill MAP<VARCHAR, INT>
            {
                auto* nullable_column = down_cast<NullableColumn*>(chunk->get_column_raw_ptr_by_index(1));
                auto* col = down_cast<MapColumn*>(nullable_column->data_column_raw_ptr());
                auto* keys = col->keys_column_raw_ptr();
                auto* values = col->values_column_raw_ptr();
                auto* offsets = col->offsets_column_raw_ptr();

                // row 0: {"k1":1,"k2":2}
                keys->append_datum(Datum(Slice("k1")));
                values->append_datum(Datum(int32_t(1)));
                keys->append_datum(Datum(Slice("k2")));
                values->append_datum(Datum(int32_t(2)));

                // row 1: {"k3":3}
                offsets->append(2);
                keys->append_datum(Datum(Slice("k3")));
                values->append_datum(Datum(int32_t(3)));

                // row 2: {}
                offsets->append(3);

                // row 3: {"k4":4}
                offsets->append(3);
                keys->append_datum(Datum(Slice("k4")));
                values->append_datum(Datum(int32_t(4)));
                offsets->append(keys->size());
                nullable_column->resize(4);
            }

            // Fill STRUCT\<c1:VARCHAR,c2:INT\>
            {
                auto* nullable_column = down_cast<NullableColumn*>(chunk->get_column_raw_ptr_by_index(2));
                auto* col = down_cast<StructColumn*>(nullable_column->data_column_raw_ptr());

                auto* f0 = col->field_column_raw_ptr(0);
                auto* f1 = col->field_column_raw_ptr(1);

                f0->append_datum(Datum(Slice("s1")));
                f1->append_datum(Datum(int32_t(10)));
                f0->append_datum(Datum(Slice("s2")));
                f1->append_datum(Datum(int32_t(20)));
                f0->append_datum(Datum(Slice("s3")));
                f1->append_datum(Datum(int32_t(30)));
                f0->append_datum(Datum(Slice("s4")));
                f1->append_datum(Datum(int32_t(40)));
                nullable_column->resize(4);
            }

            // Fill ARRAY<TIME>: [1.5,2.5], [], [3.5], []
            {
                auto* times_col = chunk->get_column_raw_ptr_by_index(3);
                times_col->append_datum(Datum(DatumArray{Datum(1.5), Datum(2.5)}));
                times_col->append_datum(Datum(DatumArray{}));
                times_col->append_datum(Datum(DatumArray{Datum(3.5)}));
                times_col->append_datum(Datum(DatumArray{}));
            }

            auto st = partition_writer->write(chunk);
            EXPECT_TRUE(st.ok());
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            st = partition_writer->flush();
            EXPECT_TRUE(st.ok());
            st = partition_writer->wait_flush();
            EXPECT_TRUE(st.ok());
            Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([partition_writer]() {
                return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
            });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_TRUE(status.ok());
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(partition_writer->is_finished(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        // Each chunk has 4 rows, 3 chunks in total
        EXPECT_EQ(writer_helper->result_rows(), 12);

        // The TIME values come back unchanged.
        std::multiset<double> times;
        for (const auto& result : writer_helper->result_chunks()) {
            for (size_t i = 0; i < result->num_rows(); ++i) {
                Datum time_array = result->get_column_by_index(3)->get(i); // get_array() refers into this Datum
                for (const Datum& t : time_array.get_array()) {
                    times.insert(t.get_double());
                }
            }
        }
        EXPECT_EQ(std::multiset<double>({1.5, 1.5, 1.5, 2.5, 2.5, 2.5, 3.5, 3.5, 3.5}), times);
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_column_asc) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Normal write and flush to file
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);
        }

        // Flush chunks directly
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_GT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    // Write and spill multiple chunks
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_GT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_column_desc) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(false, false);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Normal write and flush to file
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);
        }

        // Flush chunks directly
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_LT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    // Write and spill multiple chunks
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_LT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_multiple_columns) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {"c2", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0, 1};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    sort_ordering->sort_descs.descs.emplace_back(false, false);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Write and spill multiple chunks
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("222" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("111" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("222" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("111" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("222" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Slice("111" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 18);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto c1 = result_chunk->get_column_by_index(0);
        auto c2 = result_chunk->get_column_by_index(1);
        std::string c1_last_row;
        std::string c2_last_row;
        for (size_t i = 0; i < c1->size(); ++i) {
            std::string c1_cur_row = c1->get(i).get_slice().to_string();
            std::string c2_cur_row = c2->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << c1_cur_row << ", " << c2_cur_row;
            if (!c1_last_row.empty()) {
                EXPECT_GE(c1_cur_row, c1_last_row);
            }
            if (!c2_last_row.empty() && c1_cur_row == c1_last_row) {
                EXPECT_LE(c2_cur_row, c2_last_row);
            }
            c1_last_row = c1_cur_row;
            c2_last_row = c2_cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

TEST_F(PartitionChunkWriterTest, sort_column_with_schema_chunk) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    Fields fields;
    for (auto& slot : tuple_desc->slots()) {
        TypeDescriptor type_desc = slot->type();
        TypeInfoPtr type_info = get_type_info(type_desc.type, type_desc.precision, type_desc.scale);
        auto field = std::make_shared<Field>(slot->id(), slot->col_name(), type_info, slot->is_nullable());
        fields.push_back(field);
    }
    auto schema = std::make_shared<Schema>(std::move(fields), KeysType::DUP_KEYS, std::vector<uint32_t>(), nullptr);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    // Create partition writer
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);
    const size_t max_file_size = 1073741823; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // Write and spill multiple chunks
    {
        writer_helper->reset();

        for (size_t i = 0; i < 3; ++i) {
            // Create a chunk
            ChunkPtr chunk = ChunkFactory::new_chunk(*schema, 3);
            std::string suffix = std::to_string(3 - i);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + suffix));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + suffix));

            // Write chunk
            auto ret = partition_writer->write(chunk);
            EXPECT_EQ(ret.ok(), true);
            EXPECT_GT(partition_writer->get_written_bytes(), 0);

            // Flush chunk
            ret = partition_writer->flush();
            EXPECT_EQ(ret.ok(), true);
            ret = partition_writer->wait_flush();
            EXPECT_EQ(ret.ok(), true);
            Awaitility()
                    .timeout(3 * 1000 * 1000) // 3s
                    .interval(300 * 1000)     // 300ms
                    .until([partition_writer]() {
                        return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
                    });

            EXPECT_EQ(partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed), 0);
            EXPECT_EQ(status.ok(), true);
        }

        // Merge spill blocks
        auto ret = partition_writer->finish();
        EXPECT_EQ(ret.ok(), true);
        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility()
                .timeout(3 * 1000 * 1000) // 3s
                .interval(300 * 1000)     // 300ms
                .until([&]() { return partition_writer->is_finished(); });

        EXPECT_EQ(commited, true);
        EXPECT_EQ(status.ok(), true);
        EXPECT_EQ(writer_helper->written_rows(), 0);
        EXPECT_EQ(writer_helper->result_rows(), 9);
        EXPECT_EQ(writer_helper->result_chunks().size(), 1);

        // Check the result order
        auto result_chunk = writer_helper->result_chunks()[0];
        auto column = result_chunk->get_column_by_index(0);
        std::string last_row;
        for (size_t i = 0; i < column->size(); ++i) {
            std::string cur_row = column->get(i).get_slice().to_string();
            LOG(INFO) << "(" << i << "): " << cur_row;
            if (!last_row.empty()) {
                EXPECT_GT(cur_row, last_row);
            }
            last_row = cur_row;
        }
    }

    std::filesystem::remove_all(fs_base_path);
}

// Test connector sink profile metrics
TEST_F(PartitionChunkWriterTest, test_connector_sink_profile_metrics) {
    auto fs_base_path = "./ut_dir_connector_sink_profile";
    std::filesystem::create_directories(fs_base_path);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    // Create partition writer with profile
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    // Create sink profile
    auto profile = _pool.add(new RuntimeProfile("TestProfile"));
    auto sink_profile = _pool.add(new ConnectorSinkProfile());
    sink_profile->runtime_profile = profile;

    // Initialize profile counters
    sink_profile->partition_writer_counter = ADD_COUNTER(profile, "PartitionWriters", TUnit::UNIT);
    sink_profile->write_file_counter = ADD_COUNTER(profile, "WriteFiles", TUnit::UNIT);
    sink_profile->write_file_record_counter = ADD_COUNTER(profile, "WriteFileRecords", TUnit::UNIT);
    sink_profile->write_file_bytes = ADD_COUNTER(profile, "WriteFileBytes", TUnit::BYTES);
    sink_profile->write_file_timer = ADD_TIMER(profile, "WriteFileTime");
    sink_profile->commit_file_timer = ADD_TIMER(profile, "CommitFileTime");
    sink_profile->sort_timer = ADD_TIMER(profile, "SortTime");
    sink_profile->spill_chunk_timer = ADD_TIMER(profile, "SpillChunkTime");
    sink_profile->merge_blocks_timer = ADD_TIMER(profile, "MergeBlocksTime");
    sink_profile->spilling_bytes_usage_peak = ADD_PEAK_COUNTER(profile, "SpillingBytesUsagePeak", TUnit::BYTES);

    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 100, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             nullptr});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    partition_writer->set_sink_profile(sink_profile);
    EXPECT_OK(partition_writer->init());

    // Write and verify profile metrics
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        // Write some chunks
        for (size_t i = 0; i < 3; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("ccc" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("bbb" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("aaa" + std::to_string(i)));

            auto ret = partition_writer->write(chunk);
            EXPECT_OK(ret);
        }

        // Flush to trigger file operations
        auto ret = partition_writer->flush();
        EXPECT_OK(ret);
        ret = partition_writer->wait_flush();
        EXPECT_OK(ret);

        // Wait for async operations to complete
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([partition_writer]() {
            return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
        });

        ret = partition_writer->finish();
        EXPECT_OK(ret);

        // Wait for is_finished() to ensure all async operations (merge task and callback) are complete
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([&]() {
            return partition_writer->is_finished();
        });

        // Verify profile metrics are recorded
        EXPECT_GE(sink_profile->write_file_timer->value(), 0) << "WriteFileTime should be non-negative";
        EXPECT_GE(sink_profile->commit_file_timer->value(), 0) << "CommitFileTime should be non-negative";

        // Sorting metrics should be zero
        EXPECT_EQ(sink_profile->sort_timer->value(), 0) << "SortTime should be positive when sorting is enabled";

        // Spill operations should have been tracked
        EXPECT_GE(sink_profile->spill_chunk_timer->value(), 0) << "SpillChunkTime should be non-negative";
        EXPECT_GE(sink_profile->merge_blocks_timer->value(), 0) << "MergeBlocksTime should be non-negative";

        // Spilling memory peak should be tracked
        EXPECT_GE(sink_profile->spilling_bytes_usage_peak->value(), 0)
                << "SpillingBytesUsagePeak should be non-negative";
    }

    std::filesystem::remove_all(fs_base_path);
}

// Test buffer partition writer with profile metrics
TEST_F(PartitionChunkWriterTest, test_buffer_partition_writer_profile_metrics) {
    auto fs_base_path = "./ut_dir_buffer_writer_profile";
    std::filesystem::create_directories(fs_base_path);

    auto writer_helper = WriterHelper::instance();
    bool commited = false;
    Status status;

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    // Create sink profile
    auto profile = _pool.add(new RuntimeProfile("TestProfile"));
    auto sink_profile = _pool.add(new ConnectorSinkProfile());
    sink_profile->runtime_profile = profile;
    sink_profile->write_file_timer = ADD_TIMER(profile, "WriteFileTime");
    sink_profile->commit_file_timer = ADD_TIMER(profile, "CommitFileTime");

    auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
            BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
    auto partition_chunk_writer_factory =
            std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<BufferPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    partition_writer->set_sink_profile(sink_profile);
    EXPECT_OK(partition_writer->init());

    // Write chunks and verify metrics
    {
        writer_helper->reset();
        commited = false;
        status = Status::OK();

        // Write some chunks
        for (size_t i = 0; i < 2; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("data" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("data" + std::to_string(i)));
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("data" + std::to_string(i)));

            auto ret = partition_writer->write(chunk);
            EXPECT_OK(ret);
        }

        auto ret = partition_writer->finish();
        EXPECT_OK(ret);

        // Wait for is_finished() to ensure all async operations are complete
        // For BufferPartitionChunkWriter, is_finished() always returns true, but we use it for consistency
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([&]() {
            return partition_writer->is_finished();
        });

        // Verify profile metrics are recorded
        EXPECT_GT(sink_profile->write_file_timer->value(), 0) << "WriteFileTime should be positive";
        EXPECT_GT(sink_profile->commit_file_timer->value(), 0) << "CommitFileTime should be positive";
    }

    std::filesystem::remove_all(fs_base_path);
}

// An Iceberg sort order may sort a column descending (IcebergTable.java fills TSortOrder.is_ascs from the
// table's sort fields), and the sorted write spills one sorted run per block and merges them back with a heap
// merge iterator. The run sort and the merge must agree on which end the NULLs go to, otherwise the merged
// file is not sorted at all.
void PartitionChunkWriterTest::test_sorted_spill_with_null(bool is_asc, bool is_null_first,
                                                           const std::vector<std::string>& expected) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    // c2 is TIME (no storage type, sorted and spilled as DOUBLE), derived from c1 so each row's TIME can be checked.
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {"c2", TypeDescriptor(TYPE_TIME)}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    auto time_of = [](const std::string& c1) { return (c1[0] == 'c' ? 3600 : 0) + (c1.back() - '0') + 0.25; };

    auto writer_helper = WriterHelper::instance();
    writer_helper->reset();
    bool commited = false;
    Status status;

    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    EXPECT_CALL(*mock_writer_factory, create(::testing::_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(is_asc, is_null_first);
    const size_t max_file_size = 1073741824; // 1GB
    auto partition_chunk_writer_ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, max_file_size, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto partition_chunk_writer_factory =
            std::make_unique<SpillPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    ASSERT_OK(partition_chunk_writer_factory->init());
    std::vector<int8_t> partition_field_null_list;
    auto partition_writer = std::dynamic_pointer_cast<SpillPartitionChunkWriter>(
            partition_chunk_writer_factory->create("c1", partition_field_null_list));
    auto commit_callback = [&commited](const CommitResult& r) { commited = true; };
    auto error_handler = [&status](const Status& s) { status = s; };
    auto poller = MockPoller();
    partition_writer->set_io_poller(&poller);
    partition_writer->set_commit_callback(commit_callback);
    partition_writer->set_error_handler(error_handler);
    EXPECT_OK(partition_writer->init());

    // One spilled block per chunk, each holding both NULL and non-NULL rows
    for (size_t i = 0; i < 3; ++i) {
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
        std::string suffix = std::to_string(3 - i);
        auto* column = chunk->get_column_raw_ptr_by_index(0);
        column->append_datum(Slice("ccc" + suffix));
        column->append_nulls(1);
        column->append_datum(Slice("aaa" + suffix));
        auto* time_column = chunk->get_column_raw_ptr_by_index(1);
        time_column->append_datum(Datum(time_of("ccc" + suffix)));
        time_column->append_nulls(1);
        time_column->append_datum(Datum(time_of("aaa" + suffix)));

        EXPECT_OK(partition_writer->write(chunk));
        EXPECT_OK(partition_writer->flush());
        EXPECT_OK(partition_writer->wait_flush());
        Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([partition_writer]() {
            return partition_writer->_spilling_bytes_usage.load(std::memory_order_relaxed) == 0;
        });
        EXPECT_OK(status);
    }

    // Merge the spilled blocks
    EXPECT_OK(partition_writer->finish());
    Awaitility().timeout(3 * 1000 * 1000).interval(300 * 1000).until([&]() { return partition_writer->is_finished(); });
    EXPECT_EQ(commited, true);
    EXPECT_OK(status);
    ASSERT_EQ(writer_helper->result_chunks().size(), 1);

    auto result_chunk = writer_helper->result_chunks()[0];
    auto column = result_chunk->get_column_by_index(0);
    std::vector<std::string> actual;
    for (size_t i = 0; i < column->size(); ++i) {
        auto datum = column->get(i);
        actual.emplace_back(datum.is_null() ? "NULL" : datum.get_slice().to_string());
        auto time = result_chunk->get_column_by_index(1)->get(i);
        ASSERT_EQ(datum.is_null(), time.is_null()) << "row " << i;
        if (!time.is_null()) {
            EXPECT_EQ(time_of(actual.back()), time.get_double()) << "row " << i;
        }
    }
    EXPECT_EQ(expected, actual);
}

TEST_F(PartitionChunkWriterTest, sorted_spill_desc_null_last) {
    test_sorted_spill_with_null(false, false, {"ccc3", "ccc2", "ccc1", "aaa3", "aaa2", "aaa1", "NULL", "NULL", "NULL"});
}

TEST_F(PartitionChunkWriterTest, sorted_spill_desc_null_first) {
    test_sorted_spill_with_null(false, true, {"NULL", "NULL", "NULL", "ccc3", "ccc2", "ccc1", "aaa3", "aaa2", "aaa1"});
}

TEST_F(PartitionChunkWriterTest, sorted_spill_asc_null_first) {
    test_sorted_spill_with_null(true, true, {"NULL", "NULL", "NULL", "aaa1", "aaa2", "aaa3", "ccc1", "ccc2", "ccc3"});
}

// VARIANT has no storage type: a sorted write fails at partition writer init and an unsorted one never spills,
// instead of crashing.
TEST_F(PartitionChunkWriterTest, variant_column_is_not_sorted_or_spilled) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });
    auto writer_helper = WriterHelper::instance();
    auto make_factory = [&](TupleDescriptor* tuple_desc, std::shared_ptr<SortOrdering> sort_ordering) {
        auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
        EXPECT_CALL(*mock_writer_factory, create(_)).WillRepeatedly([](const std::string&) {
            WriterAndStream ws;
            ws.writer = std::make_unique<MockWriter>();
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        });
        auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
        return std::make_shared<SpillPartitionChunkWriterFactory>(std::make_shared<SpillPartitionChunkWriterContext>(
                SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 1073741824, false},
                                                 nullptr,
                                                 _runtime_state.get(),
                                                 _spill_executor.get(),
                                                 tuple_desc,
                                                 nullptr,
                                                 std::move(sort_ordering)}));
    };
    auto sort_by_c1 = std::make_shared<SortOrdering>();
    sort_by_c1->sort_key_idxes = {0};
    sort_by_c1->sort_descs.descs.emplace_back(true, false);

    // c2 is ARRAY<VARIANT>: a nested VARIANT is found too.
    parquet::Utils::SlotDesc c2{"c2", TypeDescriptor::from_logical_type(LogicalType::TYPE_ARRAY)};
    c2.type.children.push_back(TypeDescriptor(TYPE_VARIANT));
    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, c2, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    // Sorted: the sink inits fine, so a statement that writes no rows succeeds; a partition's writer fails at init.
    {
        auto factory = make_factory(tuple_desc, sort_by_c1);
        ASSERT_OK(factory->init());
        Status st = factory->create("c1", std::vector<int8_t>())->init();
        ASSERT_TRUE(st.is_not_supported()) << st;
        EXPECT_NE(std::string::npos, st.message().find("c2"));
    }
    // Unsorted: every flush commits the file instead of switching to spilling.
    {
        writer_helper->reset();
        Status status;
        auto poller = MockPoller();
        auto factory = make_factory(tuple_desc, nullptr);
        ASSERT_OK(factory->init());
        auto writer = factory->create("c1", std::vector<int8_t>());
        writer->set_io_poller(&poller);
        writer->set_commit_callback([](const CommitResult&) {});
        writer->set_error_handler([&status](const Status& s) { status = s; });
        ASSERT_OK(writer->init());
        for (int32_t i = 0; i < 3; ++i) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
            chunk->get_column_raw_ptr_by_index(1)->append_nulls(1);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->flush());
        }
        ASSERT_OK(writer->finish());
        ASSERT_OK(status);
        EXPECT_EQ(3, writer_helper->result_rows());
        EXPECT_EQ(writer_helper->result_chunks().size(), 3);
    }
}

TEST_F(PartitionChunkWriterTest, buffer_writer_flushable_bytes_uses_allocated_not_written) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    MockWriter* raw_writer = nullptr;
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    EXPECT_CALL(*mock_writer_factory, create(_)).WillOnce([&](const std::string&) {
        auto writer = std::make_unique<MockWriter>();
        writer->set_written_bytes(500LL * 1024 * 1024);
        writer->set_allocated_bytes(4096);
        raw_writer = writer.get();
        WriterAndStream ws;
        ws.writer = std::move(writer);
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(
            BufferPartitionChunkWriterContext{{mock_writer_factory, location_provider, 1024LL * 1024 * 1024, false}});
    BufferPartitionChunkWriter writer("c1", {}, ctx);
    MockPoller poller;
    writer.set_io_poller(&poller);
    writer.set_commit_callback([](const CommitResult&) {});
    ASSERT_OK(writer.init());

    EXPECT_EQ(500LL * 1024 * 1024, writer.get_written_bytes());
    EXPECT_EQ(4096, writer.get_flushable_bytes());
    raw_writer->set_allocated_bytes(0);
    EXPECT_EQ(0, writer.get_flushable_bytes());
    ASSERT_OK(writer.finish());
}

TEST_F(PartitionChunkWriterTest, spill_writer_abort_suppresses_commit_and_preserves_sticky_error) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    auto writer_helper = WriterHelper::instance();
    writer_helper->reset();

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    EXPECT_CALL(*mock_writer_factory, create(_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);

    auto ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 1024LL * 1024, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    SpillPartitionChunkWriter writer("c1", {}, ctx);
    MockPoller poller;
    int commit_ok_count = 0;
    int commit_err_count = 0;
    Status reported_status;
    writer.set_io_poller(&poller);
    writer.set_commit_callback([&](const CommitResult& r) {
        if (r.file_result.io_status.ok()) {
            ++commit_ok_count;
        } else {
            ++commit_err_count;
        }
    });
    writer.set_error_handler([&](const Status& st) {
        if (reported_status.ok()) {
            reported_status = st;
        }
    });
    ASSERT_OK(writer.init());

    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 1);
    chunk->get_column_raw_ptr_by_index(0)->append_datum(Slice("row1"));
    ASSERT_OK(writer.write(chunk));

    Status abort_st = writer.abort(Status::IOError("simulated spill failure"));
    EXPECT_TRUE(abort_st.is_io_error());
    EXPECT_TRUE(reported_status.is_io_error());
    EXPECT_EQ(0, commit_ok_count);
    EXPECT_EQ(1, commit_err_count);
    EXPECT_TRUE(writer.write(chunk).is_io_error());
    EXPECT_TRUE(writer.finish().is_io_error());
    EXPECT_EQ(0, commit_ok_count);
}

TEST_F(PartitionChunkWriterTest, spill_writer_preserves_aliased_slots_and_skips_unmapped_columns) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    auto writer_helper = WriterHelper::instance();
    writer_helper->reset();

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {"c2", TYPE_VARCHAR_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    std::vector<SlotId> observed_slot_ids;
    std::vector<int32_t> observed_c1_values;
    class InspectingWriter final : public formats::FileWriter {
    public:
        InspectingWriter(std::vector<SlotId>* slot_ids, std::vector<int32_t>* vals)
                : _slot_ids(slot_ids), _vals(vals) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _rows * 16; }
        int64_t get_allocated_bytes() override { return _rows * 16; }
        int64_t get_flush_batch_size() override { return 128L * 1024 * 1024; }
        Status write(Chunk* chunk) override {
            if (_slot_ids->empty()) {
                for (const auto& [slot_id, _] : chunk->get_slot_id_to_index_map()) {
                    _slot_ids->push_back(slot_id);
                }
                std::sort(_slot_ids->begin(), _slot_ids->end());
            }
            // Verify aliased slot_id 100 maps to c1 (same as slot 0) and routing slot 999 was NOT mapped.
            EXPECT_TRUE(chunk->is_slot_exist(100));
            EXPECT_FALSE(chunk->is_slot_exist(999));
            const auto& col = chunk->get_column_by_slot_id(100);
            for (size_t i = 0; i < col->size(); ++i) {
                _vals->push_back(col->get(i).get_int32());
            }
            _rows += chunk->num_rows();
            return Status::OK();
        }
        FileCommitResult close() override {
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = {.record_count = _rows},
                                    .location = "path/to/data.parquet"};
        }

    private:
        std::vector<SlotId>* _slot_ids;
        std::vector<int32_t>* _vals;
        int64_t _rows = 0;
    };

    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    EXPECT_CALL(*mock_writer_factory, create(_)).WillRepeatedly([&](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<InspectingWriter>(&observed_slot_ids, &observed_c1_values);
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });

    auto evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>();
    evaluators->push_back(std::make_unique<ColumnSlotIdEvaluator>(0, TYPE_INT_DESC));
    evaluators->push_back(std::make_unique<ColumnSlotIdEvaluator>(1, TYPE_VARCHAR_DESC));
    ASSERT_OK(ColumnEvaluator::init(*evaluators));

    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);

    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 1024LL * 1024, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             evaluators,
                                             sort_ordering});
    SpillPartitionChunkWriter writer("c1", {}, ctx);
    MockPoller poller;
    writer.set_io_poller(&poller);
    writer.set_commit_callback([](const CommitResult&) {});
    writer.set_error_handler([](const Status&) {});
    ASSERT_OK(writer.init());

    // Build chunk with c1 (slot 0 + aliased slot 100), c2 (slot 1), and unprojected routing col (slot 999).
    auto chunk = std::make_shared<Chunk>();
    auto c1_col = Int32Column::create();
    c1_col->append(30);
    c1_col->append(10);
    c1_col->append(20);
    auto c2_col = BinaryColumn::create();
    c2_col->append(Slice("c"));
    c2_col->append(Slice("a"));
    c2_col->append(Slice("b"));
    auto route_col = Int32Column::create();
    route_col->append(1);
    route_col->append(1);
    route_col->append(1);
    chunk->append_column(NullableColumn::create(std::move(c1_col), NullColumn::create(3, 0)), 0);
    chunk->append_column(NullableColumn::create(std::move(c2_col), NullColumn::create(3, 0)), 1);
    chunk->append_column(NullableColumn::create(std::move(route_col), NullColumn::create(3, 0)), 999);
    chunk->set_slot_id_to_index(100, 0); // alias slot 100 -> col 0

    ASSERT_OK(writer.write(chunk));
    EXPECT_FALSE(writer.has_spilled_data());
    ASSERT_OK(writer.finish());
    EXPECT_TRUE(writer.is_finished());
    EXPECT_EQ((std::vector<int32_t>{10, 20, 30}), observed_c1_values);
    EXPECT_EQ((std::vector<SlotId>{0, 1, 100}), observed_slot_ids);
}

TEST_F(PartitionChunkWriterTest, sorted_sink_finish_without_prior_spill_flushes_directly_in_memory) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/default");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    auto writer_helper = WriterHelper::instance();
    writer_helper->reset();

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    EXPECT_CALL(*mock_writer_factory, create(_)).WillRepeatedly([](const std::string&) {
        WriterAndStream ws;
        ws.writer = std::make_unique<MockWriter>();
        ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
        return ws;
    });
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto sort_ordering = std::make_shared<SortOrdering>();
    sort_ordering->sort_key_idxes = {0};
    sort_ordering->sort_descs.descs.emplace_back(true, false);

    auto ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{mock_writer_factory, location_provider, 1024LL * 1024, true},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             sort_ordering});
    auto factory = std::make_unique<SpillPartitionChunkWriterFactory>(ctx);

    class TestSortedSink final : public PartitionedConnectorChunkSink {
    public:
        TestSortedSink(std::unique_ptr<PartitionChunkWriterFactory> f, RuntimeState* state)
                : PartitionedConnectorChunkSink({}, {}, std::move(f), state, true) {}
        void callback_on_commit(const CommitResult& result) override {
            if (result.file_result.io_status.ok()) {
                ++committed_files;
            }
        }
        bool any_writer_spilled() const {
            for (const auto& w : _writers) {
                if (w->has_spilled_data()) {
                    return true;
                }
            }
            return false;
        }
        int committed_files = 0;
    };

    TestSortedSink sink(std::move(factory), _runtime_state.get());
    MockPoller poller;
    auto pool_tracker = std::make_unique<MemTracker>(MemTrackerType::QUERY_POOL, -1, "test_pool");
    auto query_tracker = std::make_unique<MemTracker>(MemTrackerType::QUERY, -1, "test_query");
    SinkMemoryManager sink_mem_mgr(pool_tracker.get(), query_tracker.get());
    ASSERT_OK(sink.init(&poller, nullptr, &sink_mem_mgr));

    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 3);
    auto* col = chunk->get_column_raw_ptr_by_index(0);
    col->append_datum(Datum(30));
    col->append_datum(Datum(10));
    col->append_datum(Datum(20));
    ASSERT_OK(sink.add(chunk));

    // finish() must sort and flush directly in memory without spilling to disk.
    ASSERT_OK(sink.finish());
    EXPECT_FALSE(sink.any_writer_spilled());
    EXPECT_TRUE(sink.is_finished());
    EXPECT_OK(sink.status());
    EXPECT_EQ(1, sink.committed_files);
    ASSERT_EQ(1, writer_helper->result_chunks().size());
    auto out_col = writer_helper->result_chunks()[0]->get_column_by_index(0);
    ASSERT_EQ(3, out_col->size());
    EXPECT_EQ(10, out_col->get(0).get_int32());
    EXPECT_EQ(20, out_col->get(1).get_int32());
    EXPECT_EQ(30, out_col->get(2).get_int32());
}

TEST_F(PartitionChunkWriterTest, memtable_writer_lazy_open_and_empty_finish_creates_no_file) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_memtable, true);
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    class MemTableMockFactory final : public formats::FileWriterFactory {
    public:
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 4096; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            ++create_count;
            WriterAndStream ws;
            ws.writer = std::make_unique<MockWriter>();
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }
        mutable std::atomic<int> create_count{0};
    };

    auto factory = std::make_shared<MemTableMockFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {factory, location_provider, 1024LL * 1024, false}, _runtime_state.get(), nullptr});

    BufferPartitionChunkWriterFactory writer_factory(ctx);
    auto writer = writer_factory.create("c1", {});
    ASSERT_NE(std::dynamic_pointer_cast<MemTablePartitionChunkWriter>(writer), nullptr);

    MockPoller poller;
    int commit_count = 0;
    writer->set_io_poller(&poller);
    writer->set_commit_callback([&](const CommitResult&) { ++commit_count; });
    writer->set_error_handler([](const Status&) {});
    ASSERT_OK(writer->init());
    EXPECT_EQ(0, factory->create_count.load());

    auto empty_chunk = std::make_shared<Chunk>();
    ASSERT_OK(writer->write(empty_chunk));
    ASSERT_OK(writer->finish());
    EXPECT_TRUE(writer->is_finished());
    EXPECT_EQ(0, factory->create_count.load());
    EXPECT_EQ(0, commit_count);
}

TEST_F(PartitionChunkWriterTest, memtable_writer_async_flush_ordering_and_file_rollover) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    std::mutex mu;
    std::vector<int32_t> recorded_values;
    std::atomic<int> batch_calls{0};
    std::atomic<int> committed_files{0};

    class RecordingBatchWriter final : public formats::FileWriter {
    public:
        RecordingBatchWriter(std::mutex* mu, std::vector<int32_t>* vals, std::atomic<int>* batch_calls)
                : _mu(mu), _vals(vals), _batch_calls(batch_calls) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 64; }
        Status write(Chunk*) override { return Status::InternalError("unexpected row-by-row write"); }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks) override {
            _batch_calls->fetch_add(1);
            std::lock_guard<std::mutex> l(*_mu);
            for (const auto& c : chunks) {
                const auto& col = c->get_column_by_index(0);
                for (size_t i = 0; i < col->size(); ++i) {
                    _vals->push_back(col->get(i).get_int32());
                }
                _rows += c->num_rows();
                _bytes += static_cast<int64_t>(c->bytes_usage());
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = {.record_count = _rows, .file_size = _bytes},
                                    .location = "path/to/memtable.parquet"};
        }

    private:
        std::mutex* _mu;
        std::vector<int32_t>* _vals;
        std::atomic<int>* _batch_calls;
        int64_t _rows = 0;
        int64_t _bytes = 0;
    };

    class RecordingFactory final : public formats::FileWriterFactory {
    public:
        RecordingFactory(std::mutex* mu, std::vector<int32_t>* vals, std::atomic<int>* batch_calls)
                : _mu(mu), _vals(vals), _batch_calls(batch_calls) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 16; } // flush every chunk
        StatusOr<WriterAndStream> create(const std::string&) const override {
            WriterAndStream ws;
            ws.writer = std::make_unique<RecordingBatchWriter>(_mu, _vals, _batch_calls);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        std::mutex* _mu;
        std::vector<int32_t>* _vals;
        std::atomic<int>* _batch_calls;
    };

    auto factory = std::make_shared<RecordingFactory>(&mu, &recorded_values, &batch_calls);
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    // max_file_size = 32 forces multiple file rollovers across 12 chunks.
    auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {factory, location_provider, 32, false}, _runtime_state.get(), &memtable_executor});

    MemTablePartitionChunkWriter writer("c1", {}, ctx);
    MockPoller poller;
    writer.set_io_poller(&poller);
    writer.set_commit_callback([&](const CommitResult& r) {
        ASSERT_OK(r.file_result.io_status);
        committed_files.fetch_add(1);
    });
    writer.set_error_handler([](const Status& st) { FAIL() << st; });
    ASSERT_OK(writer.init());

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    std::vector<int32_t> expected;
    for (int i = 0; i < 12; ++i) {
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);
        for (int j = 0; j < 4; ++j) {
            int32_t v = i * 4 + j;
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(v));
            expected.push_back(v);
        }
        ASSERT_OK(writer.write(chunk));
    }
    ASSERT_OK(writer.finish());
    ASSERT_TRUE(Awaitility().timeout(5000).until([&]() { return writer.is_finished(); }));
    ASSERT_OK(writer.status());

    EXPECT_GE(batch_calls.load(), 6);
    EXPECT_GE(committed_files.load(), 2);
    EXPECT_EQ(expected, recorded_values);
}

TEST_F(PartitionChunkWriterTest, memtable_writer_backpressure_and_inflight_memory_accounting) {
    SCOPED_UPDATE(int32_t, config::connector_sink_memtable_max_inflight_flushes, 1);

    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    std::promise<void> entered_flush;
    std::promise<void> release_flush;
    auto entered_future = entered_flush.get_future();
    auto release_future = release_flush.get_future().share();

    class BlockingBatchWriter final : public formats::FileWriter {
    public:
        BlockingBatchWriter(std::promise<void>* entered, std::shared_future<void> release)
                : _entered(entered), _release(std::move(release)) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 64; }
        Status write(Chunk*) override { return Status::OK(); }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks) override {
            if (!_signaled.exchange(true)) {
                _entered->set_value();
            }
            _release.wait();
            for (const auto& c : chunks) {
                _bytes += static_cast<int64_t>(c->bytes_usage());
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = {.record_count = 4, .file_size = _bytes},
                                    .location = "path/to/blocking.parquet"};
        }

    private:
        std::promise<void>* _entered;
        std::shared_future<void> _release;
        std::atomic<bool> _signaled{false};
        int64_t _bytes = 0;
    };

    class BlockingFactory final : public formats::FileWriterFactory {
    public:
        BlockingFactory(std::promise<void>* entered, std::shared_future<void> release)
                : _entered(entered), _release(std::move(release)) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 16; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            WriterAndStream ws;
            ws.writer = std::make_unique<BlockingBatchWriter>(_entered, _release);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        std::promise<void>* _entered;
        std::shared_future<void> _release;
    };

    auto factory = std::make_shared<BlockingFactory>(&entered_flush, release_future);
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {factory, location_provider, 1024LL * 1024, false}, _runtime_state.get(), &memtable_executor});

    auto writer = std::make_shared<MemTablePartitionChunkWriter>("c1", std::vector<int8_t>{}, ctx);
    MockPoller poller;
    writer->set_io_poller(&poller);
    writer->set_commit_callback([](const CommitResult&) {});
    writer->set_error_handler([](const Status&) {});
    ASSERT_OK(writer->init());

    std::vector<PartitionChunkWriterPtr> writers{writer};
    auto op_mem_mgr = std::make_unique<PartitionChunkWriterMemoryManager>();
    ASSERT_OK(op_mem_mgr->init(&writers, &poller));
    auto pool_tracker = std::make_unique<MemTracker>(MemTrackerType::QUERY_POOL, -1, "test_pool");
    auto query_tracker = std::make_unique<MemTracker>(MemTrackerType::QUERY, -1, "test_query");
    SinkMemoryManager sink_mem_mgr(pool_tracker.get(), query_tracker.get());
    auto* registered_mgr = sink_mem_mgr.register_child_manager(std::move(op_mem_mgr));

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);
    for (int i = 0; i < 4; ++i) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
    }

    ASSERT_OK(writer->write(chunk));
    ASSERT_EQ(std::future_status::ready, entered_future.wait_for(std::chrono::seconds(5)));

    // While 1 flush is in-flight with max_inflight=1:
    // - inflight bytes are reported as releasable memory
    // - SinkMemoryManager reports non-blocking backpressure (can_accept_more_input == false)
    EXPECT_GT(writer->get_inflight_flush_bytes(), 0);
    EXPECT_TRUE(writer->has_inflight_backpressure());
    EXPECT_GT(registered_mgr->update_releasable_memory(), 0);
    EXPECT_FALSE(sink_mem_mgr.can_accept_more_input(registered_mgr));

    release_flush.set_value();
    ASSERT_OK(writer->finish());
    ASSERT_TRUE(Awaitility().timeout(5000).until([&]() { return writer->is_finished(); }));
    EXPECT_EQ(0, writer->get_inflight_flush_bytes());
    EXPECT_FALSE(writer->has_inflight_backpressure());
    EXPECT_TRUE(sink_mem_mgr.can_accept_more_input(registered_mgr));
}

TEST_F(PartitionChunkWriterTest, memtable_writer_async_error_suppresses_commit_and_closes_stream) {
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    class FailingBatchWriter final : public formats::FileWriter {
    public:
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return 0; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 64; }
        Status write(Chunk*) override { return Status::OK(); }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>&) override {
            return Status::IOError("simulated async parquet encode failure");
        }
        FileCommitResult close() override {
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = {.record_count = 0},
                                    .location = "path/to/failed.parquet"};
        }
    };

    class FailingFactory final : public formats::FileWriterFactory {
    public:
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 16; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            WriterAndStream ws;
            ws.writer = std::make_unique<FailingBatchWriter>();
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }
    };

    auto factory = std::make_shared<FailingFactory>();
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {factory, location_provider, 1024LL * 1024, false}, _runtime_state.get(), &memtable_executor});

    MemTablePartitionChunkWriter writer("c1", {}, ctx);
    MockPoller poller;
    std::atomic<int> ok_commits{0};
    std::atomic<int> err_commits{0};
    std::mutex err_mu;
    Status reported_err;
    writer.set_io_poller(&poller);
    writer.set_commit_callback([&](const CommitResult& r) {
        if (r.file_result.io_status.ok()) {
            ok_commits.fetch_add(1);
        } else {
            err_commits.fetch_add(1);
        }
    });
    writer.set_error_handler([&](const Status& st) {
        std::lock_guard<std::mutex> l(err_mu);
        if (reported_err.ok()) {
            reported_err = st;
        }
    });
    ASSERT_OK(writer.init());

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);
    for (int i = 0; i < 4; ++i) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
    }

    ASSERT_OK(writer.write(chunk));
    ASSERT_TRUE(Awaitility().timeout(5000).until([&]() { return writer.is_finished(); }));
    EXPECT_TRUE(writer.status().is_io_error());
    {
        std::lock_guard<std::mutex> l(err_mu);
        EXPECT_TRUE(reported_err.is_io_error());
    }
    EXPECT_EQ(0, ok_commits.load());
    EXPECT_EQ(1, err_commits.load());
    EXPECT_TRUE(writer.finish().is_io_error());
    EXPECT_EQ(0, ok_commits.load());
}

TEST_F(PartitionChunkWriterTest, spill_writer_unsorted_uses_memtable_and_falls_back_to_spill_on_flush) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_memtable, true);
    std::string fs_base_path = "base_path";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    std::mutex mu;
    std::vector<int32_t> values;
    std::atomic<int> batch_calls{0};
    std::atomic<int> create_calls{0};

    class DualWriter final : public formats::FileWriter {
    public:
        DualWriter(std::mutex* mu, std::vector<int32_t>* vals, std::atomic<int>* batch_calls)
                : _mu(mu), _vals(vals), _batch_calls(batch_calls) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 1024 * 1024; }
        Status write(Chunk* chunk) override {
            std::lock_guard<std::mutex> l(*_mu);
            const auto& col = chunk->get_column_by_index(0);
            for (size_t i = 0; i < col->size(); ++i) {
                _vals->push_back(col->get(i).get_int32());
            }
            _rows += chunk->num_rows();
            _bytes += static_cast<int64_t>(chunk->bytes_usage());
            return Status::OK();
        }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks) override {
            _batch_calls->fetch_add(1);
            for (const auto& c : chunks) {
                RETURN_IF_ERROR(write(c.get()));
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = {.record_count = _rows, .file_size = _bytes},
                                    .location = "path/to/dual.parquet"};
        }

    private:
        std::mutex* _mu;
        std::vector<int32_t>* _vals;
        std::atomic<int>* _batch_calls;
        int64_t _rows = 0;
        int64_t _bytes = 0;
    };

    class DualFactory final : public formats::FileWriterFactory {
    public:
        DualFactory(std::mutex* mu, std::vector<int32_t>* vals, std::atomic<int>* batch_calls,
                    std::atomic<int>* create_calls)
                : _mu(mu), _vals(vals), _batch_calls(batch_calls), _create_calls(create_calls) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 4096; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            _create_calls->fetch_add(1);
            WriterAndStream ws;
            ws.writer = std::make_unique<DualWriter>(_mu, _vals, _batch_calls);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        std::mutex* _mu;
        std::vector<int32_t>* _vals;
        std::atomic<int>* _batch_calls;
        std::atomic<int>* _create_calls;
    };

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto factory = std::make_shared<DualFactory>(&mu, &values, &batch_calls, &create_calls);
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{factory, location_provider, 1024LL * 1024, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             nullptr});
    ctx->memtable_executor = &memtable_executor;

    SpillPartitionChunkWriter writer("c1", {}, ctx);
    MockPoller poller;
    std::atomic<int> committed_files{0};
    writer.set_io_poller(&poller);
    writer.set_commit_callback([&](const CommitResult& r) {
        ASSERT_OK(r.file_result.io_status);
        committed_files.fetch_add(1);
    });
    writer.set_error_handler([](const Status& st) { FAIL() << st; });
    ASSERT_OK(writer.init());
    // Lazy file open: init() must not open a file while MemTable mode is active.
    EXPECT_EQ(0, create_calls.load());

    auto make_chunk = [&](int32_t v0, int32_t v1) {
        ChunkPtr c = RuntimeChunkHelper::new_chunk(*tuple_desc, 2);
        c->get_column_raw_ptr_by_index(0)->append_datum(Datum(v0));
        c->get_column_raw_ptr_by_index(0)->append_datum(Datum(v1));
        return c;
    };

    ASSERT_OK(writer.write(make_chunk(1, 2)));
    EXPECT_GT(writer.get_flushable_bytes(), 0);
    // Victim flush seals active MemTable and switches to spill mode.
    ASSERT_OK(writer.flush());
    EXPECT_EQ(0, writer.get_flushable_bytes());

    // Subsequent chunk goes through spill-mode buffer and flushes cleanly on finish().
    ASSERT_OK(writer.write(make_chunk(3, 4)));
    ASSERT_OK(writer.finish());
    ASSERT_TRUE(Awaitility().timeout(5000).until([&]() { return writer.is_finished(); }));
    ASSERT_OK(writer.status());

    EXPECT_EQ(1, batch_calls.load());
    EXPECT_EQ(2, committed_files.load());
    std::sort(values.begin(), values.end());
    EXPECT_EQ((std::vector<int32_t>{1, 2, 3, 4}), values);
}

TEST_F(PartitionChunkWriterTest, sort_chunks_to_permutation_handles_const_null_and_shared_columns) {
    // Build 3 chunks with 2 columns: (VARCHAR, BIGINT)
    // Chunk 0: ConstColumn("b"), BIGINT {10, 30}
    // Chunk 1: only_null() VARCHAR, BIGINT {5, 15}
    // Chunk 2: Nullable VARCHAR {"a", NULL, "b"}, BIGINT {20, 1, 25}
    auto make_nullable_i64 = [](std::initializer_list<int64_t> vals) {
        auto data = Int64Column::create();
        auto nulls = NullColumn::create();
        for (int64_t v : vals) {
            data->append(v);
            nulls->append(0);
        }
        return NullableColumn::create(std::move(data), std::move(nulls));
    };
    auto make_c0 = [&]() {
        auto c = std::make_shared<Chunk>();
        auto inner = BinaryColumn::create();
        inner->append(Slice("b"));
        c->append_column(ConstColumn::create(std::move(inner), 2), 0);
        c->append_column(make_nullable_i64({10, 30}), 1);
        return c;
    };
    auto make_c1 = [&]() {
        auto c = std::make_shared<Chunk>();
        c->append_column(ColumnHelper::create_const_null_column(2), 0);
        c->append_column(make_nullable_i64({5, 15}), 1);
        return c;
    };
    auto make_c2 = [&]() {
        auto c = std::make_shared<Chunk>();
        auto s = BinaryColumn::create();
        s->append(Slice("a"));
        s->append(Slice("sentinel"));
        s->append(Slice("b"));
        auto nulls = NullColumn::create();
        nulls->append(0);
        nulls->append(1);
        nulls->append(0);
        c->append_column(NullableColumn::create(std::move(s), std::move(nulls)), 0);
        c->append_column(make_nullable_i64({20, 1, 25}), 1);
        return c;
    };

    auto c0 = make_c0();
    auto c1 = make_c1();
    auto c2 = make_c2();
    // Hold an extra reference to c2's nullable column to verify COW prevents in-place mutation.
    ColumnPtr shared_col_ref = c2->get_column_by_index(0);
    ASSERT_GT(shared_col_ref->use_count(), 1);

    SortOrdering ordering;
    ordering.sort_key_idxes = {0, 1};
    // Key 0: VARCHAR ASC NULLS FIRST; Key 1: BIGINT DESC NULLS LAST
    ordering.sort_descs.descs.emplace_back(true, true);
    ordering.sort_descs.descs.emplace_back(false, false);

    std::atomic<bool> cancelled{false};
    Permutation perm;
    std::vector<ChunkPtr> chunks{c0, c1, c2};
    ASSERT_OK(sort_chunks_to_permutation(chunks, ordering, {}, cancelled, &perm));
    ASSERT_EQ(7, perm.size());

    // Expected order:
    // (NULL, 15), (NULL, 5), (NULL, 1), ("a", 20), ("b", 30), ("b", 25), ("b", 10)
    struct Row {
        bool is_null;
        std::string s;
        int64_t v;
    };
    std::vector<Row> got;
    for (const auto& p : perm) {
        const auto& src = chunks[p.chunk_index];
        bool is_null = src->get_column_by_index(0)->is_null(p.index_in_chunk);
        std::string s = is_null ? "" : src->get_column_by_index(0)->get(p.index_in_chunk).get_slice().to_string();
        int64_t v = src->get_column_by_index(1)->get(p.index_in_chunk).get_int64();
        got.push_back({is_null, s, v});
    }
    EXPECT_TRUE(got[0].is_null && got[0].v == 15);
    EXPECT_TRUE(got[1].is_null && got[1].v == 5);
    EXPECT_TRUE(got[2].is_null && got[2].v == 1);
    EXPECT_TRUE(!got[3].is_null && got[3].s == "a" && got[3].v == 20);
    EXPECT_TRUE(!got[4].is_null && got[4].s == "b" && got[4].v == 30);
    EXPECT_TRUE(!got[5].is_null && got[5].s == "b" && got[5].v == 25);
    EXPECT_TRUE(!got[6].is_null && got[6].s == "b" && got[6].v == 10);

    // Original shared nullable column data slot for the NULL row must remain untouched ("sentinel").
    const auto* orig_nullable = down_cast<const NullableColumn*>(shared_col_ref.get());
    const auto* orig_bin = down_cast<const BinaryColumn*>(orig_nullable->data_column().get());
    EXPECT_EQ("sentinel", orig_bin->get_slice(1).to_string());
}

TEST_F(PartitionChunkWriterTest, memtable_writer_sorted_async_fused_gather_and_rollover) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_memtable, true);
    SCOPED_UPDATE(int64_t, config::connector_sink_memtable_max_bytes, 64);
    SCOPED_UPDATE(int32_t, config::connector_sink_memtable_max_inflight_flushes, 2);

    ConnectorSinkMemTableExecutor executor;
    ASSERT_OK(executor.init());

    std::mutex mu;
    std::vector<std::vector<int32_t>> committed_file_rows;
    std::atomic<int> perm_batch_calls{0};

    class SortedRecordingWriter final : public formats::FileWriter {
    public:
        SortedRecordingWriter(std::mutex* mu, std::vector<std::vector<int32_t>>* files, std::atomic<int>* perm_calls)
                : _mu(mu), _files(files), _perm_calls(perm_calls) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 64; }
        Status write(Chunk* chunk) override { return Status::InternalError("unexpected scalar write()"); }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks, std::span<const PermutationItem> permutation) override {
            _perm_calls->fetch_add(1);
            for (const auto& p : permutation) {
                int32_t val = chunks[p.chunk_index]->get_column_by_index(0)->get(p.index_in_chunk).get_int32();
                _rows.push_back(val);
                _bytes += sizeof(int32_t);
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            {
                std::lock_guard<std::mutex> l(*_mu);
                _files->push_back(_rows);
            }
            formats::FileStatistics stats;
            stats.record_count = static_cast<int64_t>(_rows.size());
            stats.file_size = _bytes;
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = std::move(stats),
                                    .location = "path/to/sorted.parquet"};
        }

    private:
        std::mutex* _mu;
        std::vector<std::vector<int32_t>>* _files;
        std::atomic<int>* _perm_calls;
        std::vector<int32_t> _rows;
        int64_t _bytes = 0;
    };

    class SortedRecordingFactory final : public formats::FileWriterFactory {
    public:
        SortedRecordingFactory(std::mutex* mu, std::vector<std::vector<int32_t>>* files, std::atomic<int>* perm_calls)
                : _mu(mu), _files(files), _perm_calls(perm_calls) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 64; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            WriterAndStream ws;
            ws.writer = std::make_unique<SortedRecordingWriter>(_mu, _files, _perm_calls);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        std::mutex* _mu;
        std::vector<std::vector<int32_t>>* _files;
        std::atomic<int>* _perm_calls;
    };

    auto factory = std::make_shared<SortedRecordingFactory>(&mu, &committed_file_rows, &perm_batch_calls);
    auto location_provider = std::make_shared<LocationProvider>("base_path", "ffffff", 0, 0, "parquet");
    auto evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC}));
    auto ordering = std::make_shared<SortOrdering>();
    ordering->sort_key_idxes = {0};
    ordering->sort_descs.descs.emplace_back(true, true);

    auto make_chunk = [](std::initializer_list<int32_t> vals) {
        auto c = std::make_shared<Chunk>();
        auto col = Int32Column::create();
        for (int32_t v : vals) {
            col->append(v);
        }
        c->append_column(std::move(col), 0);
        return c;
    };
    const int64_t two_chunk_bytes = static_cast<int64_t>(make_chunk({1, 2, 3, 4})->bytes_usage()) * 2;

    // max_file_size triggers rollover after 2 chunks (file 1), and finish() commits file 2.
    auto ctx = std::make_shared<BufferPartitionChunkWriterContext>();
    ctx->file_writer_factory = factory;
    ctx->location_provider = location_provider;
    ctx->max_file_size = two_chunk_bytes;
    ctx->is_default_partition = false;
    ctx->state = _runtime_state.get();
    ctx->memtable_executor = &executor;
    ctx->column_evaluators = evaluators;
    ctx->sort_ordering = ordering;
    MemTablePartitionChunkWriter writer("p1", {}, ctx);
    MockPoller poller;
    std::atomic<int> commits{0};
    writer.set_io_poller(&poller);
    writer.set_commit_callback([&](const CommitResult& r) {
        ASSERT_OK(r.file_result.io_status);
        commits.fetch_add(1);
    });
    writer.set_error_handler([](const Status& st) { FAIL() << st; });
    ASSERT_OK(writer.init());

    // File 1 chunks (unsorted across chunks)
    ASSERT_OK(writer.write(make_chunk({40, 10, 30, 20})));
    ASSERT_OK(writer.write(make_chunk({5, 35, 15, 25})));
    // File 2 chunk
    ASSERT_OK(writer.write(make_chunk({9, 2, 7, 1})));
    ASSERT_OK(writer.finish());
    ASSERT_TRUE(Awaitility().timeout(5000).until([&]() { return writer.is_finished(); }));
    ASSERT_OK(writer.status());

    EXPECT_EQ(2, commits.load());
    EXPECT_GE(perm_batch_calls.load(), 2);
    ASSERT_EQ(2, committed_file_rows.size());
    EXPECT_EQ((std::vector<int32_t>{5, 10, 15, 20, 25, 30, 35, 40}), committed_file_rows[0]);
    EXPECT_EQ((std::vector<int32_t>{1, 2, 7, 9}), committed_file_rows[1]);
}

TEST_F(PartitionChunkWriterTest, spill_writer_sorted_uses_memtable_fused_sort_and_falls_back_to_spill) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_memtable, true);
    std::string fs_base_path = "base_path_sorted_spill";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    std::mutex mu;
    std::vector<std::vector<int32_t>> committed_files_rows;
    std::atomic<int> perm_batch_calls{0};
    std::atomic<int> create_calls{0};

    class SortedDualWriter final : public formats::FileWriter {
    public:
        SortedDualWriter(std::mutex* mu, std::vector<std::vector<int32_t>>* files, std::atomic<int>* perm_calls)
                : _mu(mu), _files(files), _perm_calls(perm_calls) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 1024 * 1024; }
        Status write(Chunk* chunk) override {
            const auto& col = chunk->get_column_by_index(0);
            for (size_t i = 0; i < col->size(); ++i) {
                _rows.push_back(col->get(i).get_int32());
            }
            _bytes += static_cast<int64_t>(chunk->bytes_usage());
            return Status::OK();
        }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks, std::span<const PermutationItem> permutation) override {
            _perm_calls->fetch_add(1);
            for (const auto& p : permutation) {
                _rows.push_back(chunks[p.chunk_index]->get_column_by_index(0)->get(p.index_in_chunk).get_int32());
                _bytes += sizeof(int32_t);
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            {
                std::lock_guard<std::mutex> l(*_mu);
                _files->push_back(_rows);
            }
            formats::FileStatistics stats;
            stats.record_count = static_cast<int64_t>(_rows.size());
            stats.file_size = _bytes;
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = std::move(stats),
                                    .location = "path/to/sorted_dual.parquet"};
        }

    private:
        std::mutex* _mu;
        std::vector<std::vector<int32_t>>* _files;
        std::atomic<int>* _perm_calls;
        std::vector<int32_t> _rows;
        int64_t _bytes = 0;
    };

    class SortedDualFactory final : public formats::FileWriterFactory {
    public:
        SortedDualFactory(std::mutex* mu, std::vector<std::vector<int32_t>>* files, std::atomic<int>* perm_calls,
                          std::atomic<int>* create_calls)
                : _mu(mu), _files(files), _perm_calls(perm_calls), _create_calls(create_calls) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 4096; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            _create_calls->fetch_add(1);
            WriterAndStream ws;
            ws.writer = std::make_unique<SortedDualWriter>(_mu, _files, _perm_calls);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        std::mutex* _mu;
        std::vector<std::vector<int32_t>>* _files;
        std::atomic<int>* _perm_calls;
        std::atomic<int>* _create_calls;
    };

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);

    auto ordering = std::make_shared<SortOrdering>();
    ordering->sort_key_idxes = {0};
    ordering->sort_descs.descs.emplace_back(true, true);

    auto factory = std::make_shared<SortedDualFactory>(&mu, &committed_files_rows, &perm_batch_calls, &create_calls);
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<SpillPartitionChunkWriterContext>(
            SpillPartitionChunkWriterContext{{factory, location_provider, 1024LL * 1024, false},
                                             nullptr,
                                             _runtime_state.get(),
                                             _spill_executor.get(),
                                             tuple_desc,
                                             nullptr,
                                             ordering});
    ctx->memtable_executor = &memtable_executor;

    SpillPartitionChunkWriter writer("c1", {}, ctx);
    MockPoller poller;
    std::atomic<int> committed_files{0};
    writer.set_io_poller(&poller);
    writer.set_commit_callback([&](const CommitResult& r) {
        ASSERT_OK(r.file_result.io_status);
        committed_files.fetch_add(1);
    });
    writer.set_error_handler([](const Status& st) { FAIL() << st; });
    ASSERT_OK(writer.init());
    EXPECT_EQ(0, create_calls.load());

    auto make_chunk = [&](int32_t v0, int32_t v1) {
        ChunkPtr c = RuntimeChunkHelper::new_chunk(*tuple_desc, 2);
        c->get_column_raw_ptr_by_index(0)->append_datum(Datum(v0));
        c->get_column_raw_ptr_by_index(0)->append_datum(Datum(v1));
        return c;
    };

    // Batch 1: written in MemTable sorted mode; victim flush commits sorted file 1 and switches to spill mode.
    ASSERT_OK(writer.write(make_chunk(30, 10)));
    ASSERT_OK(writer.write(make_chunk(40, 20)));
    ASSERT_OK(writer.flush());

    // Batch 2: now in spill mode; flush() spills sorted run to disk, finish() merges into sorted file 2.
    ASSERT_OK(writer.write(make_chunk(90, 50)));
    ASSERT_OK(writer.flush());
    ASSERT_OK(writer.wait_flush());
    ASSERT_OK(writer.write(make_chunk(80, 60)));
    ASSERT_OK(writer.flush());
    ASSERT_OK(writer.wait_flush());
    ASSERT_OK(writer.finish());
    ASSERT_TRUE(Awaitility().timeout(5000).until([&]() { return writer.is_finished(); }));
    ASSERT_OK(writer.status());

    EXPECT_GE(perm_batch_calls.load(), 1);
    EXPECT_EQ(2, committed_files.load());
    ASSERT_EQ(2, committed_files_rows.size());
    EXPECT_EQ((std::vector<int32_t>{10, 20, 30, 40}), committed_files_rows[0]);
    EXPECT_EQ((std::vector<int32_t>{50, 60, 80, 90}), committed_files_rows[1]);
}

TEST_F(PartitionChunkWriterTest, memtable_writer_lazy_open_init_failure_skips_close_and_aborts_cleanly) {
    std::string fs_base_path = "base_path_p1_1";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    auto make_chunk = [&]() {
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);
        for (int i = 0; i < 4; ++i) {
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
        }
        return chunk;
    };

    auto run_case = [&](bool throw_in_init) {
        std::atomic<int> init_calls{0};
        std::atomic<int> close_calls{0};
        std::atomic<int> enqueue_calls{0};
        std::atomic<bool> writer_destroyed{false};
        std::atomic<bool> stream_destroyed_after_writer{false};

        class TrackingWritableFile final : public WritableFile {
        public:
            TrackingWritableFile(std::atomic<bool>* writer_destroyed, std::atomic<bool>* stream_after_writer)
                    : _writer_destroyed(writer_destroyed), _stream_after_writer(stream_after_writer) {}
            ~TrackingWritableFile() override {
                _stream_after_writer->store(_writer_destroyed->load(std::memory_order_acquire),
                                            std::memory_order_release);
            }
            Status append(const Slice&) override { return Status::OK(); }
            Status appendv(const Slice*, size_t) override { return Status::OK(); }
            Status pre_allocate(uint64_t) override { return Status::OK(); }
            Status close() override { return Status::OK(); }
            Status flush(FlushMode) override { return Status::OK(); }
            Status sync() override { return Status::OK(); }
            uint64_t size() const override { return 0; }
            const std::string& filename() const override { return _name; }

        private:
            std::atomic<bool>* _writer_destroyed;
            std::atomic<bool>* _stream_after_writer;
            std::string _name = "tracking.parquet";
        };

        class InitFailWriter final : public formats::FileWriter {
        public:
            InitFailWriter(bool throw_err, std::atomic<int>* init_calls, std::atomic<int>* close_calls,
                           std::atomic<bool>* destroyed)
                    : _throw_err(throw_err),
                      _init_calls(init_calls),
                      _close_calls(close_calls),
                      _destroyed(destroyed) {}
            ~InitFailWriter() override { _destroyed->store(true, std::memory_order_release); }
            Status init() override {
                _init_calls->fetch_add(1);
                if (_throw_err) {
                    throw std::runtime_error("simulated init exception");
                }
                return Status::IOError("simulated lazy open init failure");
            }
            int64_t get_written_bytes() override { return 0; }
            int64_t get_allocated_bytes() override { return 0; }
            int64_t get_flush_batch_size() override { return 64; }
            Status write(Chunk*) override { return Status::OK(); }
            bool supports_batch_write() const override { return true; }
            Status write_batch(const std::vector<ChunkPtr>&) override { return Status::OK(); }
            FileCommitResult close() override {
                _close_calls->fetch_add(1);
                return FileCommitResult{
                        .io_status = Status::OK(), .format = formats::PARQUET, .location = "path/to/uninit.parquet"};
            }

        private:
            bool _throw_err;
            std::atomic<int>* _init_calls;
            std::atomic<int>* _close_calls;
            std::atomic<bool>* _destroyed;
        };

        class InitFailFactory final : public formats::FileWriterFactory {
        public:
            InitFailFactory(bool throw_err, std::atomic<int>* init_calls, std::atomic<int>* close_calls,
                            std::atomic<bool>* writer_destroyed, std::atomic<bool>* stream_after_writer)
                    : _throw_err(throw_err),
                      _init_calls(init_calls),
                      _close_calls(close_calls),
                      _writer_destroyed(writer_destroyed),
                      _stream_after_writer(stream_after_writer) {}
            Status init() override { return Status::OK(); }
            int64_t preferred_memtable_bytes() const override { return 16; }
            StatusOr<WriterAndStream> create(const std::string&) const override {
                WriterAndStream ws;
                ws.writer = std::make_unique<InitFailWriter>(_throw_err, _init_calls, _close_calls, _writer_destroyed);
                ws.stream = std::make_unique<Stream>(
                        std::make_unique<TrackingWritableFile>(_writer_destroyed, _stream_after_writer), nullptr,
                        nullptr);
                return ws;
            }

        private:
            bool _throw_err;
            std::atomic<int>* _init_calls;
            std::atomic<int>* _close_calls;
            std::atomic<bool>* _writer_destroyed;
            std::atomic<bool>* _stream_after_writer;
        };

        class CountingPoller final : public formats::AsyncFlushStreamPoller {
        public:
            explicit CountingPoller(std::atomic<int>* count) : _count(count) {}
            void enqueue(std::shared_ptr<Stream> stream) override {
                _count->fetch_add(1);
                formats::AsyncFlushStreamPoller::enqueue(std::move(stream));
            }

        private:
            std::atomic<int>* _count;
        };

        auto factory = std::make_shared<InitFailFactory>(throw_in_init, &init_calls, &close_calls, &writer_destroyed,
                                                         &stream_destroyed_after_writer);
        auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
        auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
                {factory, location_provider, 1024LL * 1024, false}, _runtime_state.get(), &memtable_executor});

        CountingPoller poller(&enqueue_calls);
        std::atomic<int> commit_calls{0};
        std::mutex err_mu;
        Status reported_err;
        MemTablePartitionChunkWriter writer("c1", {}, ctx);
        writer.set_io_poller(&poller);
        writer.set_commit_callback([&](const CommitResult&) { commit_calls.fetch_add(1); });
        writer.set_error_handler([&](const Status& st) {
            std::lock_guard<std::mutex> l(err_mu);
            if (reported_err.ok()) {
                reported_err = st;
            }
        });
        ASSERT_OK(writer.init());
        EXPECT_EQ(0, init_calls.load());

        ASSERT_OK(writer.write(make_chunk()));
        ASSERT_TRUE(Awaitility().timeout(5 * 1000 * 1000).until([&]() { return writer.is_finished(); }));

        EXPECT_EQ(1, init_calls.load());
        EXPECT_EQ(0, close_calls.load());
        EXPECT_EQ(0, enqueue_calls.load());
        EXPECT_EQ(0, commit_calls.load());
        EXPECT_TRUE(writer_destroyed.load(std::memory_order_acquire));
        EXPECT_TRUE(stream_destroyed_after_writer.load(std::memory_order_acquire));
        EXPECT_EQ(0, writer.inflight_flush_count());
        EXPECT_EQ(0, writer.get_inflight_flush_bytes());

        if (throw_in_init) {
            EXPECT_TRUE(writer.status().is_internal_error()) << writer.status();
            EXPECT_NE(std::string::npos, writer.status().message().find("simulated init exception"));
        } else {
            EXPECT_TRUE(writer.status().is_io_error()) << writer.status();
        }
        {
            std::lock_guard<std::mutex> l(err_mu);
            EXPECT_FALSE(reported_err.ok());
        }

        // Subsequent abort() and finish() must be safe, idempotent, and never invoke close()
        // on an uninitialized writer.
        Status abort_st = writer.abort(Status::Cancelled("later cancel"));
        Status finish_st = writer.finish();
        EXPECT_EQ(writer.status().code(), abort_st.code());
        EXPECT_EQ(writer.status().code(), finish_st.code());
        EXPECT_EQ(0, close_calls.load());
        EXPECT_EQ(0, commit_calls.load());
    };

    run_case(/*throw_in_init=*/false);
    run_case(/*throw_in_init=*/true);
}

TEST_F(PartitionChunkWriterTest, memtable_writer_async_flush_exception_records_error_and_releases_inflight) {
    std::string fs_base_path = "base_path_p1_2_exc";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    auto make_chunk = [&]() {
        ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);
        for (int i = 0; i < 4; ++i) {
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
        }
        return chunk;
    };

    auto run_case = [&](bool throw_std_exception) {
        std::atomic<int> close_calls{0};
        std::atomic<int> ok_commits{0};
        std::atomic<int> err_commits{0};

        class ThrowingBatchWriter final : public formats::FileWriter {
        public:
            ThrowingBatchWriter(bool throw_std, std::atomic<int>* close_calls)
                    : _throw_std(throw_std), _close_calls(close_calls) {}
            Status init() override { return Status::OK(); }
            int64_t get_written_bytes() override { return 0; }
            int64_t get_allocated_bytes() override { return 0; }
            int64_t get_flush_batch_size() override { return 64; }
            Status write(Chunk*) override { return Status::OK(); }
            bool supports_batch_write() const override { return true; }
            Status write_batch(const std::vector<ChunkPtr>&) override {
                if (_throw_std) {
                    throw std::runtime_error("simulated async flush runtime error");
                }
                throw 42;
            }
            FileCommitResult close() override {
                _close_calls->fetch_add(1);
                return FileCommitResult{.io_status = Status::OK(),
                                        .format = formats::PARQUET,
                                        .file_statistics = {.record_count = 0},
                                        .location = "path/to/throwing.parquet"};
            }

        private:
            bool _throw_std;
            std::atomic<int>* _close_calls;
        };

        class ThrowingFactory final : public formats::FileWriterFactory {
        public:
            ThrowingFactory(bool throw_std, std::atomic<int>* close_calls)
                    : _throw_std(throw_std), _close_calls(close_calls) {}
            Status init() override { return Status::OK(); }
            int64_t preferred_memtable_bytes() const override { return 16; }
            StatusOr<WriterAndStream> create(const std::string&) const override {
                WriterAndStream ws;
                ws.writer = std::make_unique<ThrowingBatchWriter>(_throw_std, _close_calls);
                ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
                return ws;
            }

        private:
            bool _throw_std;
            std::atomic<int>* _close_calls;
        };

        auto factory = std::make_shared<ThrowingFactory>(throw_std_exception, &close_calls);
        auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
        auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
                {factory, location_provider, 1024LL * 1024, false}, _runtime_state.get(), &memtable_executor});

        MockPoller poller;
        std::mutex err_mu;
        Status reported_err;
        auto writer = std::make_shared<MemTablePartitionChunkWriter>("c1", std::vector<int8_t>{}, ctx);
        writer->set_io_poller(&poller);
        writer->set_commit_callback([&](const CommitResult& r) {
            if (r.file_result.io_status.ok()) {
                ok_commits.fetch_add(1);
            } else {
                err_commits.fetch_add(1);
            }
        });
        writer->set_error_handler([&](const Status& st) {
            std::lock_guard<std::mutex> l(err_mu);
            if (reported_err.ok()) {
                reported_err = st;
            }
        });
        ASSERT_OK(writer->init());

        std::vector<PartitionChunkWriterPtr> writers{writer};
        PartitionChunkWriterMemoryManager op_mem_mgr;
        ASSERT_OK(op_mem_mgr.init(&writers, &poller));

        ASSERT_OK(writer->write(make_chunk()));
        ASSERT_TRUE(Awaitility().timeout(5 * 1000 * 1000).until([&]() { return writer->is_finished(); }));

        EXPECT_TRUE(writer->status().is_internal_error()) << writer->status();
        if (throw_std_exception) {
            EXPECT_NE(std::string::npos, writer->status().message().find("simulated async flush runtime error"));
        }
        {
            std::lock_guard<std::mutex> l(err_mu);
            EXPECT_TRUE(reported_err.is_internal_error()) << reported_err;
        }
        EXPECT_EQ(1, close_calls.load());
        EXPECT_EQ(0, ok_commits.load());
        EXPECT_EQ(1, err_commits.load());
        EXPECT_EQ(0, writer->inflight_flush_count());
        EXPECT_EQ(0, writer->get_inflight_flush_bytes());
        EXPECT_FALSE(writer->has_inflight_backpressure());
        EXPECT_EQ(0, op_mem_mgr.releasable_memory());
    };

    run_case(/*throw_std_exception=*/true);
    run_case(/*throw_std_exception=*/false);
}

TEST_F(PartitionChunkWriterTest, memtable_writer_cancelled_queued_flush_records_error_and_releases_inflight) {
    SCOPED_UPDATE(int32_t, config::connector_sink_memtable_max_inflight_flushes, 2);
    SCOPED_UPDATE(int32_t, config::connector_sink_memtable_flush_threads, 1);

    std::string fs_base_path = "base_path_p1_2_cancel";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    std::promise<void> entered_first_flush;
    std::promise<void> release_first_flush;
    std::atomic<bool> release_signaled{false};
    auto signal_release = [&]() {
        if (!release_signaled.exchange(true)) {
            release_first_flush.set_value();
        }
    };
    DeferOp ensure_unblocked([&]() { signal_release(); });
    auto entered_future = entered_first_flush.get_future();
    auto release_future = release_first_flush.get_future().share();
    std::atomic<int> batch_calls{0};

    class BlockingBatchWriter final : public formats::FileWriter {
    public:
        BlockingBatchWriter(std::promise<void>* entered, std::shared_future<void> release, std::atomic<int>* calls)
                : _entered(entered), _release(std::move(release)), _calls(calls) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 64; }
        Status write(Chunk*) override { return Status::OK(); }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks) override {
            if (_calls->fetch_add(1) == 0) {
                _entered->set_value();
                _release.wait();
            }
            for (const auto& c : chunks) {
                _bytes += static_cast<int64_t>(c->bytes_usage());
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = {.record_count = 4, .file_size = _bytes},
                                    .location = "path/to/cancel.parquet"};
        }

    private:
        std::promise<void>* _entered;
        std::shared_future<void> _release;
        std::atomic<int>* _calls;
        int64_t _bytes = 0;
    };

    class BlockingFactory final : public formats::FileWriterFactory {
    public:
        BlockingFactory(std::promise<void>* entered, std::shared_future<void> release, std::atomic<int>* calls)
                : _entered(entered), _release(std::move(release)), _calls(calls) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 16; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            WriterAndStream ws;
            ws.writer = std::make_unique<BlockingBatchWriter>(_entered, _release, _calls);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        std::promise<void>* _entered;
        std::shared_future<void> _release;
        std::atomic<int>* _calls;
    };

    auto factory = std::make_shared<BlockingFactory>(&entered_first_flush, release_future, &batch_calls);
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {factory, location_provider, 1024LL * 1024, false}, _runtime_state.get(), &memtable_executor});

    // Declare writer inside inner scope so its ThreadPoolToken is destroyed before memtable_executor.
    {
        MockPoller poller;
        std::mutex err_mu;
        Status reported_err;
        auto writer = std::make_shared<MemTablePartitionChunkWriter>("c1", std::vector<int8_t>{}, ctx);
        writer->set_io_poller(&poller);
        writer->set_commit_callback([](const CommitResult&) {});
        writer->set_error_handler([&](const Status& st) {
            std::lock_guard<std::mutex> l(err_mu);
            if (reported_err.ok()) {
                reported_err = st;
            }
        });
        ASSERT_OK(writer->init());

        std::vector<PartitionChunkWriterPtr> writers{writer};
        PartitionChunkWriterMemoryManager op_mem_mgr;
        ASSERT_OK(op_mem_mgr.init(&writers, &poller));

        parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
        TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
        auto make_chunk = [&](int32_t base) {
            ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);
            for (int i = 0; i < 4; ++i) {
                chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(base + i));
            }
            return chunk;
        };

        ChunkPtr chunk1 = make_chunk(0);
        ChunkPtr chunk2 = make_chunk(100);
        const int64_t expected_two_batch_bytes =
                static_cast<int64_t>(chunk1->bytes_usage()) + static_cast<int64_t>(chunk2->bytes_usage());

        // Batch 1 starts running and blocks inside write_batch(); Batch 2 stays queued on the SERIAL token.
        ASSERT_OK(writer->write(chunk1));
        ASSERT_EQ(std::future_status::ready, entered_future.wait_for(std::chrono::seconds(5)));
        ASSERT_OK(writer->write(chunk2));

        EXPECT_EQ(2, writer->inflight_flush_count());
        EXPECT_EQ(expected_two_batch_bytes, writer->get_inflight_flush_bytes());
        EXPECT_EQ(expected_two_batch_bytes, op_mem_mgr.releasable_memory());

        // Shut down the pool while Batch 1 is running so Batch 2 is dropped/cancelled without executing.
        std::thread shutdown_thread([&]() { memtable_executor.get_thread_pool()->shutdown(); });
        DeferOp join_shutdown([&]() {
            signal_release();
            if (shutdown_thread.joinable()) {
                shutdown_thread.join();
            }
        });
        ASSERT_TRUE(Awaitility().timeout(5 * 1000 * 1000).until([&]() {
            return !memtable_executor.get_thread_pool()->is_pool_status_ok();
        }));
        signal_release();
        shutdown_thread.join();

        // Even BEFORE calling wait_flush() or is_finished(), cancellation must have recorded Aborted
        // (no silent OK / data loss) and released all inflight counts & bytes (no leak/hang).
        EXPECT_EQ(1, batch_calls.load());
        EXPECT_TRUE(writer->status().is_aborted()) << writer->status();
        {
            std::lock_guard<std::mutex> l(err_mu);
            EXPECT_TRUE(reported_err.is_aborted()) << reported_err;
        }
        EXPECT_EQ(0, writer->inflight_flush_count());
        EXPECT_EQ(0, writer->get_inflight_flush_bytes());
        EXPECT_FALSE(writer->has_inflight_backpressure());
        EXPECT_EQ(0, op_mem_mgr.releasable_memory());
    }
}

TEST_F(PartitionChunkWriterTest, sink_memory_manager_dual_driver_unblocks_driver_b_when_driver_a_flush_completes) {
    SCOPED_UPDATE(double, config::connector_sink_mem_low_watermark_ratio, 0.1);
    SCOPED_UPDATE(double, config::connector_sink_mem_urgent_space_ratio, 0.05);
    SCOPED_UPDATE(int32_t, config::connector_sink_memtable_max_inflight_flushes, 2);

    std::string fs_base_path = "base_path_p1_3_dual_driver";
    std::filesystem::create_directories(fs_base_path + "/c1");
    DeferOp cleanup([&]() { std::filesystem::remove_all(fs_base_path); });

    ConnectorSinkMemTableExecutor memtable_executor;
    ASSERT_OK(memtable_executor.init());

    std::promise<void> entered_flush;
    std::promise<void> release_flush;
    std::atomic<bool> release_signaled{false};
    auto signal_release = [&]() {
        if (!release_signaled.exchange(true)) {
            release_flush.set_value();
        }
    };
    DeferOp ensure_unblocked([&]() { signal_release(); });
    auto entered_future = entered_flush.get_future();
    auto release_future = release_flush.get_future().share();

    class BlockingBatchWriter final : public formats::FileWriter {
    public:
        BlockingBatchWriter(std::promise<void>* entered, std::shared_future<void> release)
                : _entered(entered), _release(std::move(release)) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 64; }
        Status write(Chunk*) override { return Status::OK(); }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks) override {
            if (_entered != nullptr && !_signaled.exchange(true)) {
                _entered->set_value();
                _release.wait();
            }
            for (const auto& c : chunks) {
                _bytes += static_cast<int64_t>(c->bytes_usage());
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = {.record_count = 4, .file_size = _bytes},
                                    .location = "path/to/dual_driver.parquet"};
        }

    private:
        std::promise<void>* _entered;
        std::shared_future<void> _release;
        std::atomic<bool> _signaled{false};
        int64_t _bytes = 0;
    };

    class BlockingFactory final : public formats::FileWriterFactory {
    public:
        BlockingFactory(std::promise<void>* entered, std::shared_future<void> release)
                : _entered(entered), _release(std::move(release)) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return 16; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            WriterAndStream ws;
            ws.writer = std::make_unique<BlockingBatchWriter>(_entered, _release);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        std::promise<void>* _entered;
        std::shared_future<void> _release;
    };

    auto factory_a = std::make_shared<BlockingFactory>(&entered_flush, release_future);
    auto factory_b = std::make_shared<BlockingFactory>(nullptr, release_future);
    auto location_provider = std::make_shared<LocationProvider>(fs_base_path, "ffffff", 0, 0, "parquet");
    auto ctx_a = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {factory_a, location_provider, 1024LL * 1024, false}, _runtime_state.get(), &memtable_executor});
    auto ctx_b = std::make_shared<BufferPartitionChunkWriterContext>(BufferPartitionChunkWriterContext{
            {factory_b, location_provider, 1024LL * 1024, false}, _runtime_state.get(), &memtable_executor});

    MockPoller poller_a;
    MockPoller poller_b;
    auto writer_a = std::make_shared<MemTablePartitionChunkWriter>("c1", std::vector<int8_t>{}, ctx_a);
    auto writer_b = std::make_shared<MemTablePartitionChunkWriter>("c1", std::vector<int8_t>{}, ctx_b);
    writer_a->set_io_poller(&poller_a);
    writer_a->set_commit_callback([](const CommitResult&) {});
    writer_a->set_error_handler([](const Status& st) { FAIL() << st; });
    writer_b->set_io_poller(&poller_b);
    writer_b->set_commit_callback([](const CommitResult&) {});
    writer_b->set_error_handler([](const Status& st) { FAIL() << st; });
    ASSERT_OK(writer_a->init());
    ASSERT_OK(writer_b->init());

    // Configure memory tracker under low watermark (available = 50 <= low_watermark = 100).
    MemTracker query_pool_tracker(MemTrackerType::QUERY_POOL, 1000, "p1_3_dual_driver_pool");
    MemTracker query_tracker(MemTrackerType::QUERY, -1, "p1_3_dual_driver_query");
    query_pool_tracker.consume(950);
    SinkMemoryManager sink_mem_mgr(&query_pool_tracker, &query_tracker);

    std::vector<PartitionChunkWriterPtr> writers_a;
    std::vector<PartitionChunkWriterPtr> writers_b{writer_b};
    auto op_mgr_a = std::make_unique<PartitionChunkWriterMemoryManager>();
    auto op_mgr_b = std::make_unique<PartitionChunkWriterMemoryManager>();
    ASSERT_OK(op_mgr_a->init(&writers_a, &poller_a));
    ASSERT_OK(op_mgr_b->init(&writers_b, &poller_b));
    auto* mgr_a = sink_mem_mgr.register_child_manager(std::move(op_mgr_a));
    auto* mgr_b = sink_mem_mgr.register_child_manager(std::move(op_mgr_b));

    // Mirror production PartitionedConnectorChunkSink: writer_a is appended AFTER op_mgr_a->init().
    writers_a.push_back(writer_a);

    parquet::Utils::SlotDesc slot_descs[] = {{"c1", TYPE_INT_DESC}, {""}};
    TupleDescriptor* tuple_desc = parquet::Utils::create_tuple_descriptor(_runtime_state.get(), &_pool, slot_descs);
    ChunkPtr chunk = RuntimeChunkHelper::new_chunk(*tuple_desc, 4);
    for (int i = 0; i < 4; ++i) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
    }

    // Driver A submits an async flush and checks need_input() once while inflight > 0.
    ASSERT_OK(writer_a->write(chunk));
    ASSERT_EQ(std::future_status::ready, entered_future.wait_for(std::chrono::seconds(5)));
    EXPECT_FALSE(sink_mem_mgr.can_accept_more_input(mgr_a));
    EXPECT_GT(mgr_a->releasable_memory(), 0);

    // While Driver A's flush is still in flight under low watermark, Driver B is backpressured.
    EXPECT_FALSE(sink_mem_mgr.can_accept_more_input(mgr_b));

    // Driver A now reaches EOF and NEVER calls need_input() / update_releasable_memory() again.
    signal_release();
    ASSERT_OK(writer_a->finish());
    ASSERT_TRUE(Awaitility().timeout(5 * 1000 * 1000).until([&]() { return writer_a->is_finished(); }));
    EXPECT_EQ(0, writer_a->get_inflight_flush_bytes());

    // Without any further call on mgr_a, Driver A's releasable memory must immediately reflect 0
    // and Driver B must be unblocked right away.
    EXPECT_EQ(0, mgr_a->releasable_memory());
    EXPECT_TRUE(sink_mem_mgr.can_accept_more_input(mgr_b));

    // Closing mgr_a must explicitly zero any cached occupied/releasable memory.
    mgr_a->close();
    EXPECT_EQ(0, mgr_a->releasable_memory());
    EXPECT_EQ(0, mgr_a->writer_occupied_memory());
    EXPECT_TRUE(sink_mem_mgr.can_accept_more_input(mgr_b));
}

TEST_F(PartitionChunkWriterTest, memtable_writer_sorted_bounds_memtable_cap_and_rotates_sorted_files) {
    SCOPED_UPDATE(bool, config::enable_connector_sink_memtable, true);
    SCOPED_UPDATE(int32_t, config::connector_sink_memtable_max_inflight_flushes, 2);

    ConnectorSinkMemTableExecutor executor;
    ASSERT_OK(executor.init());

    std::mutex mu;
    std::vector<std::vector<int32_t>> committed_file_rows;

    class SortedRecordingWriter final : public formats::FileWriter {
    public:
        SortedRecordingWriter(std::mutex* mu, std::vector<std::vector<int32_t>>* files) : _mu(mu), _files(files) {}
        Status init() override { return Status::OK(); }
        int64_t get_written_bytes() override { return _bytes; }
        int64_t get_allocated_bytes() override { return 0; }
        int64_t get_flush_batch_size() override { return 256LL * 1024; }
        Status write(Chunk*) override { return Status::InternalError("unexpected scalar write()"); }
        bool supports_batch_write() const override { return true; }
        Status write_batch(const std::vector<ChunkPtr>& chunks, std::span<const PermutationItem> permutation) override {
            for (const auto& p : permutation) {
                int32_t val = chunks[p.chunk_index]->get_column_by_index(0)->get(p.index_in_chunk).get_int32();
                _rows.push_back(val);
                _bytes += sizeof(int32_t);
            }
            return Status::OK();
        }
        FileCommitResult close() override {
            {
                std::lock_guard<std::mutex> l(*_mu);
                _files->push_back(_rows);
            }
            formats::FileStatistics stats;
            stats.record_count = static_cast<int64_t>(_rows.size());
            stats.file_size = _bytes;
            return FileCommitResult{.io_status = Status::OK(),
                                    .format = formats::PARQUET,
                                    .file_statistics = std::move(stats),
                                    .location = "path/to/sorted_bounded.parquet"};
        }

    private:
        std::mutex* _mu;
        std::vector<std::vector<int32_t>>* _files;
        std::vector<int32_t> _rows;
        int64_t _bytes = 0;
    };

    class BoundedSortedFactory final : public formats::FileWriterFactory {
    public:
        BoundedSortedFactory(int64_t preferred_bytes, std::mutex* mu, std::vector<std::vector<int32_t>>* files)
                : _preferred_bytes(preferred_bytes), _mu(mu), _files(files) {}
        Status init() override { return Status::OK(); }
        int64_t preferred_memtable_bytes() const override { return _preferred_bytes; }
        StatusOr<WriterAndStream> create(const std::string&) const override {
            WriterAndStream ws;
            ws.writer = std::make_unique<SortedRecordingWriter>(_mu, _files);
            ws.stream = std::make_unique<Stream>(std::make_unique<MockFile>(), nullptr, nullptr);
            return ws;
        }

    private:
        int64_t _preferred_bytes;
        std::mutex* _mu;
        std::vector<std::vector<int32_t>>* _files;
    };

    constexpr int64_t kOneGiB = 1024LL * 1024 * 1024;
    constexpr int64_t k128MiB = 128LL * 1024 * 1024;
    constexpr int64_t k256KiB = 256LL * 1024;

    auto location_provider = std::make_shared<LocationProvider>("base_path_p1_4", "ffffff", 0, 0, "parquet");
    auto evaluators = std::make_shared<std::vector<std::unique_ptr<ColumnEvaluator>>>(
            ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC}));
    auto ordering = std::make_shared<SortOrdering>();
    ordering->sort_key_idxes = {0};
    ordering->sort_descs.descs.emplace_back(true, true);

    // 1. With Iceberg default 1 GiB max_file_size and 128 MiB MemTable cap, sorted _memtable_max_bytes
    //    must stay strictly capped at 128 MiB (never raised to 1 GiB).
    {
        SCOPED_UPDATE(int64_t, config::connector_sink_memtable_max_bytes, k128MiB);
        auto factory = std::make_shared<BoundedSortedFactory>(k128MiB, &mu, &committed_file_rows);
        auto ctx = std::make_shared<BufferPartitionChunkWriterContext>();
        ctx->file_writer_factory = factory;
        ctx->location_provider = location_provider;
        ctx->max_file_size = kOneGiB;
        ctx->state = _runtime_state.get();
        ctx->memtable_executor = &executor;
        ctx->column_evaluators = evaluators;
        ctx->sort_ordering = ordering;

        MemTablePartitionChunkWriter writer("p1", {}, ctx);
        EXPECT_EQ(k128MiB, writer.memtable_max_bytes());
        EXPECT_LT(writer.memtable_max_bytes(), kOneGiB);
    }

    // 2. With 1 GiB max_file_size and 256 KiB MemTable cap on a narrow single-INT column,
    //    accumulation must honor both the 256 KiB cap and per-row sort overhead (24 B/row),
    //    rotating multiple individually globally-sorted Parquet files without growing toward 1 GiB.
    {
        SCOPED_UPDATE(int64_t, config::connector_sink_memtable_max_bytes, k256KiB);
        auto factory = std::make_shared<BoundedSortedFactory>(k256KiB, &mu, &committed_file_rows);
        auto ctx = std::make_shared<BufferPartitionChunkWriterContext>();
        ctx->file_writer_factory = factory;
        ctx->location_provider = location_provider;
        ctx->max_file_size = kOneGiB;
        ctx->state = _runtime_state.get();
        ctx->memtable_executor = &executor;
        ctx->column_evaluators = evaluators;
        ctx->sort_ordering = ordering;

        MockPoller poller;
        std::atomic<int> commits{0};
        MemTablePartitionChunkWriter writer("p1", {}, ctx);
        EXPECT_EQ(k256KiB, writer.memtable_max_bytes());
        writer.set_io_poller(&poller);
        writer.set_commit_callback([&](const CommitResult& r) {
            ASSERT_OK(r.file_result.io_status);
            commits.fetch_add(1);
        });
        writer.set_error_handler([](const Status& st) { FAIL() << st; });
        ASSERT_OK(writer.init());

        // 6 chunks x 4096 INT32 rows = 24,576 rows (~96 KiB raw, ~686 KiB with 24 B/row sort overhead).
        // Must trigger multiple bounded sorted file rotations even though raw bytes < 256 KiB << 1 GiB.
        constexpr int kNumChunks = 6;
        constexpr int kRowsPerChunk = 4096;
        std::vector<int32_t> expected_all;
        expected_all.reserve(kNumChunks * kRowsPerChunk);
        for (int c = 0; c < kNumChunks; ++c) {
            auto chunk = std::make_shared<Chunk>();
            auto col = Int32Column::create();
            for (int r = 0; r < kRowsPerChunk; ++r) {
                int32_t val = (kNumChunks - c) * 100000 - r;
                col->append(val);
                expected_all.push_back(val);
            }
            chunk->append_column(std::move(col), 0);
            ASSERT_OK(writer.write(chunk));
        }
        ASSERT_OK(writer.finish());
        ASSERT_TRUE(Awaitility().timeout(5 * 1000 * 1000).until([&]() { return writer.is_finished(); }));
        ASSERT_OK(writer.status());

        EXPECT_GE(commits.load(), 2);
        ASSERT_EQ(static_cast<size_t>(commits.load()), committed_file_rows.size());

        std::vector<int32_t> actual_all;
        for (const auto& file_rows : committed_file_rows) {
            EXPECT_FALSE(file_rows.empty());
            EXPECT_LT(file_rows.size(), expected_all.size());
            EXPECT_TRUE(std::is_sorted(file_rows.begin(), file_rows.end()));
            actual_all.insert(actual_all.end(), file_rows.begin(), file_rows.end());
        }
        std::sort(expected_all.begin(), expected_all.end());
        std::sort(actual_all.begin(), actual_all.end());
        EXPECT_EQ(expected_all, actual_all);
    }
}

} // namespace
} // namespace starrocks::connector
