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

#include "connector/hive/hive_chunk_sink.h"

#include <gmock/gmock.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <thread>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "connector/common/partitioned_connector_chunk_sink.h"
#include "connector/common/utils.h"
#include "connector_primitive/sink_memory_manager.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/utils.h"
#include "runtime/runtime_state.h"

namespace starrocks::connector {
namespace {

using WriterAndStream = formats::WriterAndStream;
using ::testing::Return;
using ::testing::ByMove;
using ::testing::_;

class HiveChunkSinkTest : public ::testing::Test {
protected:
    RuntimeState _runtime_state_storage;
    RuntimeState* _runtime_state = &_runtime_state_storage;
};

class MockFileWriterFactory : public formats::FileWriterFactory {
public:
    MOCK_METHOD(Status, init, (), (override));
    MOCK_METHOD(StatusOr<formats::WriterAndStream>, create, (const std::string&), (const override));
};

TEST_F(HiveChunkSinkTest, test_callback) {
    {
        std::vector<std::string> partition_column_names = {"k1"};
        std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
                ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
        auto location_provider = std::make_shared<LocationProvider>("base_path", "ffffff", 0, 0, "parquet");
        auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
                BufferPartitionChunkWriterContext{mock_writer_factory, location_provider, 100, false});
        auto partition_chunk_writer_factory =
                std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
        auto sink = std::make_unique<HiveChunkSink>(partition_column_names, std::move(partition_column_evaluators),
                                                    std::move(partition_chunk_writer_factory), _runtime_state);
        sink->init_profile();
        sink->callback_on_commit(CommitResult{
                .file_result =
                        {
                                .io_status = Status::OK(),
                                .format = formats::PARQUET,
                                .file_statistics =
                                        {
                                                .record_count = 100,
                                        },
                                .location = "path/to/directory/data.parquet",
                        },
        });

        EXPECT_EQ(_runtime_state->num_rows_load_sink(), 100);
    }
}

TEST_F(HiveChunkSinkTest, test_concurrent_callback_on_commit) {
    std::vector<std::string> partition_column_names = {"k1"};
    std::vector<std::unique_ptr<ColumnEvaluator>> partition_column_evaluators =
            ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
    auto mock_writer_factory = std::make_shared<MockFileWriterFactory>();
    auto location_provider = std::make_shared<LocationProvider>("base_path", "ffffff", 0, 0, "parquet");
    auto partition_chunk_writer_ctx = std::make_shared<BufferPartitionChunkWriterContext>(
            BufferPartitionChunkWriterContext{{mock_writer_factory, location_provider, 100, false}});
    auto partition_chunk_writer_factory =
            std::make_unique<BufferPartitionChunkWriterFactory>(partition_chunk_writer_ctx);
    auto sink = std::make_unique<HiveChunkSink>(partition_column_names, std::move(partition_column_evaluators),
                                                std::move(partition_chunk_writer_factory), _runtime_state);
    sink->init_profile();

    constexpr int kThreads = 16;
    constexpr int kCommitsPerThread = 100;
    std::atomic<int> rollback_count{0};
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            auto rollback_action = [&rollback_count]() { rollback_count.fetch_add(1, std::memory_order_relaxed); };
            for (int i = 0; i < kCommitsPerThread; ++i) {
                sink->callback_on_commit(CommitResult{
                        .file_result =
                                {
                                        .io_status = Status::OK(),
                                        .format = formats::PARQUET,
                                        .file_statistics = {.record_count = 1, .file_size = 64},
                                        .location = "path/to/dir/file_" + std::to_string(t) + "_" + std::to_string(i) +
                                                    ".parquet",
                                        .rollback_action = rollback_action,
                                },
                });
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    EXPECT_EQ(kThreads * kCommitsPerThread, _runtime_state->num_rows_load_sink());
    EXPECT_EQ(kThreads * kCommitsPerThread, _runtime_state->sink_commit_infos().size());
    sink->rollback();
    EXPECT_EQ(kThreads * kCommitsPerThread, rollback_count.load());
}

TEST_F(HiveChunkSinkTest, test_factory) {
    {
        auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->data_column_names = {"k1"};
        sink_ctx->partition_column_names = {"k2"};
        sink_ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        sink_ctx->partition_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->executor = nullptr;
        sink_ctx->format = formats::PARQUET;
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->runtime_state = _runtime_state;
        HiveChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));
        EXPECT_NE(sink->op_mem_mgr(), nullptr);
    }

    {
        auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->data_column_names = {"k1"};
        sink_ctx->partition_column_names = {"k2"};
        sink_ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        sink_ctx->partition_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->executor = nullptr;
        sink_ctx->format = formats::ORC;
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->runtime_state = _runtime_state;
        HiveChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_OK(sink->init(&poller, nullptr, &mgr));
        EXPECT_NE(sink->op_mem_mgr(), nullptr);
    }

    {
        auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
        sink_ctx->path = "/path/to/directory/";
        sink_ctx->data_column_names = {"k1"};
        sink_ctx->partition_column_names = {"k2"};
        sink_ctx->data_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_VARCHAR_DESC});
        sink_ctx->partition_column_evaluators = ColumnSlotIdEvaluator::from_types({TYPE_INT_DESC});
        sink_ctx->executor = nullptr;
        sink_ctx->format = "unknown";
        sink_ctx->compression_type = TCompressionType::NO_COMPRESSION;
        sink_ctx->options = {}; // default for now
        sink_ctx->max_file_size = 1 << 30;
        sink_ctx->runtime_state = _runtime_state;
        HiveChunkSinkProvider provider(sink_ctx);
        formats::AsyncFlushStreamPoller poller;
        SinkMemoryManager mgr(nullptr, nullptr);
        auto sink = provider.create_sink(0).value();
        EXPECT_EQ(sink->op_mem_mgr(), nullptr);
        EXPECT_ERROR(sink->init(&poller, nullptr, &mgr));
    }
}

TEST_F(HiveChunkSinkTest, test_factory_requires_runtime_state) {
    auto sink_ctx = std::make_shared<connector::HiveChunkSinkContext>();
    HiveChunkSinkProvider provider(sink_ctx);

    auto result = provider.create_sink(0);

    ASSERT_FALSE(result.ok());
    EXPECT_TRUE(result.status().is_internal_error());
    EXPECT_THAT(std::string(result.status().message()), ::testing::HasSubstr("requires runtime_state"));
}

} // namespace
} // namespace starrocks::connector
