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
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "base/uid_util.h"
#include "column/sorting/sorting.h"
#include "column/vectorized_fwd.h"
#include "common/thread/threadpool.h"
#include "connector/common/connector_sink_commit.h"
#include "connector/common/connector_sink_profile.h"
#include "connector/common/utils.h"
#include "formats/column_evaluator.h"
#include "formats/file_writer.h"
#include "fs/fs_fwd.h"

namespace starrocks {

class RuntimeState;
class SlotDescriptor;
class TupleDescriptor;
class LoadChunkSpiller;
class LoadSpillBlockManager;

} // namespace starrocks

namespace starrocks::formats {
class AsyncFlushStreamPoller;
} // namespace starrocks::formats

namespace starrocks::connector {

class ConnectorSinkMemTableExecutor;
class ConnectorSinkSpillExecutor;
class MemTablePartitionChunkWriter;

struct SortOrdering {
    std::vector<uint32_t> sort_key_idxes;
    SortDescs sort_descs;
};

struct PartitionChunkWriterContext {
    std::shared_ptr<formats::FileWriterFactory> file_writer_factory;
    std::shared_ptr<LocationProvider> location_provider;
    int64_t max_file_size = 0;
    bool is_default_partition = false;
};

struct BufferPartitionChunkWriterContext : PartitionChunkWriterContext {
    RuntimeState* state = nullptr;
    ConnectorSinkMemTableExecutor* memtable_executor = nullptr;
    std::shared_ptr<std::vector<std::unique_ptr<ColumnEvaluator>>> column_evaluators;
    std::shared_ptr<SortOrdering> sort_ordering;
};

struct SpillPartitionChunkWriterContext : PartitionChunkWriterContext {
    std::shared_ptr<FileSystem> fs;
    RuntimeState* state = nullptr;
    ConnectorSinkSpillExecutor* spill_executor = nullptr;
    TupleDescriptor* tuple_desc = nullptr;
    std::shared_ptr<std::vector<std::unique_ptr<ColumnEvaluator>>> column_evaluators;
    std::shared_ptr<SortOrdering> sort_ordering;
    // A column the merge chunk cannot hold (e.g. VARIANT); set by SpillPartitionChunkWriterFactory::init.
    const SlotDescriptor* unmergeable_slot = nullptr;
    ConnectorSinkMemTableExecutor* memtable_executor = nullptr;
};

class PartitionChunkWriter {
public:
    PartitionChunkWriter(std::string partition, std::vector<int8_t> partition_field_null_list,
                         const std::shared_ptr<PartitionChunkWriterContext>& ctx);

    virtual ~PartitionChunkWriter() = default;

    virtual Status init() = 0;

    virtual Status write(const ChunkPtr& chunk) = 0;

    virtual Status flush() = 0;

    virtual Status wait_flush() = 0;

    virtual Status finish() = 0;

    virtual Status abort(const Status& cause);

    Status status() const;

    void record_error(const Status& st);

    virtual bool has_spilled_data() const { return false; }

    virtual bool is_finished() = 0;

    virtual int64_t get_written_bytes() = 0;

    virtual int64_t get_flushable_bytes() = 0;

    virtual int64_t get_inflight_flush_bytes() const { return 0; }

    virtual bool has_inflight_backpressure() const { return false; }

    // Attach a shared atomic counter to receive live delta updates of inflight async flush bytes.
    // Returns true if this writer actively maintains `tracker` on inflight byte transitions.
    virtual bool attach_inflight_memory_tracker(const std::shared_ptr<std::atomic<int64_t>>& tracker) { return false; }

    virtual std::string current_filename() const;

    const std::string& partition() const { return _partition; }

    const std::vector<int8_t>& partition_field_null_list() const { return _partition_field_null_list; }

    std::shared_ptr<formats::FileWriter> file_writer() { return _file_writer; }

    std::shared_ptr<formats::AsyncFlushOutputStream> out_stream() { return _out_stream; }

    void set_io_poller(formats::AsyncFlushStreamPoller* io_poller) { _io_poller = io_poller; }

    void set_commit_callback(const CommitFunc& commit_callback) { _commit_callback = commit_callback; }

    void set_error_handler(const ErrorHandleFunc& error_handler) { _error_handler = error_handler; }

    void set_sink_profile(ConnectorSinkProfile* sink_profile) { _sink_profile = sink_profile; }

protected:
    Status create_file_writer_if_needed();

    Status commit_file();

    std::string _partition;
    std::vector<int8_t> _partition_field_null_list;
    std::shared_ptr<formats::FileWriterFactory> _file_writer_factory;
    std::shared_ptr<LocationProvider> _location_provider;
    int64_t _max_file_size = 0;
    bool _is_default_partition = false;
    formats::AsyncFlushStreamPoller* _io_poller = nullptr;

    // The destruction of _file_writer triggers a flush of _out_stream.
    // Therefore, we must ensure _file_writer is destroyed first, followed by _out_stream.
    // Failing to do so will result in a use-after-free error for _out_stream.
    // TODO: Refactor the file writer and output stream to make them more robust and user-friendly.
    std::shared_ptr<formats::AsyncFlushOutputStream> _out_stream;
    std::shared_ptr<formats::FileWriter> _file_writer;
    CommitFunc _commit_callback;
    std::string _commit_extra_data;
    ErrorHandleFunc _error_handler = nullptr;
    ConnectorSinkProfile* _sink_profile = nullptr;
    mutable std::mutex _status_mutex;
    Status _status;
    std::string _current_filename;
};

class BufferPartitionChunkWriter final : public PartitionChunkWriter {
public:
    BufferPartitionChunkWriter(std::string partition, std::vector<int8_t> partition_field_null_list,
                               const std::shared_ptr<BufferPartitionChunkWriterContext>& ctx)
            : PartitionChunkWriter(std::move(partition), std::move(partition_field_null_list), ctx) {}

    Status init() override;

    Status write(const ChunkPtr& chunk) override;

    Status flush() override;

    Status wait_flush() override;

    Status finish() override;

    bool is_finished() override { return true; }

    int64_t get_written_bytes() override { return _file_writer ? _file_writer->get_written_bytes() : 0; }

    int64_t get_flushable_bytes() override { return _file_writer ? _file_writer->get_allocated_bytes() : 0; }
};

class SpillPartitionChunkWriter final : public PartitionChunkWriter {
public:
    SpillPartitionChunkWriter(std::string partition, std::vector<int8_t> partition_field_null_list,
                              const std::shared_ptr<SpillPartitionChunkWriterContext>& ctx);

    ~SpillPartitionChunkWriter() override;

    Status init() override;

    Status write(const ChunkPtr& chunk) override;

    Status flush() override;

    Status wait_flush() override;

    Status finish() override;

    Status abort(const Status& cause) override;

    bool has_spilled_data() const override;

    bool is_finished() override;

    int64_t get_written_bytes() override;

    int64_t get_flushable_bytes() override;

    int64_t get_inflight_flush_bytes() const override;

    bool has_inflight_backpressure() const override;

    bool attach_inflight_memory_tracker(const std::shared_ptr<std::atomic<int64_t>>& tracker) override;

    std::string current_filename() const override;

    Status merge_blocks();

private:
    Status _sort();

    Status _spill();

    Status _flush_to_file();

    Status _flush_chunk(Chunk* chunk, bool split);

    Status _write_chunk(Chunk* chunk);

    Status _merge_chunks();

    SchemaPtr _make_schema();

    ChunkPtr _create_schema_chunk(const ChunkPtr& base_chunk, size_t row_nums);

    bool _mem_insufficent();

    void _handle_err(const Status& st);

private:
    std::shared_ptr<FileSystem> _fs = nullptr;
    RuntimeState* _state = nullptr;
    TupleDescriptor* _tuple_desc = nullptr;
    std::shared_ptr<std::vector<std::unique_ptr<ColumnEvaluator>>> _column_evaluators;
    std::shared_ptr<SortOrdering> _sort_ordering;
    std::unique_ptr<ThreadPoolToken> _chunk_spill_token;
    std::unique_ptr<ThreadPoolToken> _block_merge_token;
    std::unique_ptr<LoadSpillBlockManager> _load_spill_block_mgr;
    std::shared_ptr<LoadChunkSpiller> _load_chunk_spiller;
    TUniqueId _writer_id;

    std::list<ChunkPtr> _chunks;
    int64_t _chunk_bytes_usage = 0;
    std::atomic<int64_t> _spilling_bytes_usage = 0;
    ChunkPtr _result_chunk;
    ChunkPtr _base_chunk;
    SchemaPtr _schema;
    std::unordered_map<int, int> _col_index_map; // input chunk column index -> materialized chunk column index
    bool _spill_mode = false;
    bool _has_spill_submitted = false;
    bool _use_memtable = false;
    const SlotDescriptor* _unmergeable_slot = nullptr;
    ConnectorSinkMemTableExecutor* _memtable_executor = nullptr;
    std::unique_ptr<MemTablePartitionChunkWriter> _memtable_writer;

    static const int64_t kWaitMilliseconds;
};

using PartitionChunkWriterPtr = std::shared_ptr<PartitionChunkWriter>;

class PartitionChunkWriterFactory {
public:
    virtual ~PartitionChunkWriterFactory() = default;

    virtual Status init() = 0;

    virtual PartitionChunkWriterPtr create(std::string partition,
                                           std::vector<int8_t> partition_field_null_list) const = 0;
};

class BufferPartitionChunkWriterFactory final : public PartitionChunkWriterFactory {
public:
    BufferPartitionChunkWriterFactory(std::shared_ptr<BufferPartitionChunkWriterContext> ctx) : _ctx(std::move(ctx)) {}

    ~BufferPartitionChunkWriterFactory() override = default;

    Status init() override { return _ctx->file_writer_factory->init(); }

    PartitionChunkWriterPtr create(std::string partition, std::vector<int8_t> partition_field_null_list) const override;

private:
    std::shared_ptr<BufferPartitionChunkWriterContext> _ctx;
};

class SpillPartitionChunkWriterFactory final : public PartitionChunkWriterFactory {
public:
    SpillPartitionChunkWriterFactory(std::shared_ptr<SpillPartitionChunkWriterContext> ctx) : _ctx(std::move(ctx)) {}

    ~SpillPartitionChunkWriterFactory() override = default;

    Status init() override;

    PartitionChunkWriterPtr create(std::string partition,
                                   std::vector<int8_t> partition_field_null_list) const override {
        return std::make_shared<SpillPartitionChunkWriter>(std::move(partition), std::move(partition_field_null_list),
                                                           _ctx);
    }

private:
    std::shared_ptr<SpillPartitionChunkWriterContext> _ctx;
};

} // namespace starrocks::connector
