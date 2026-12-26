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

#include <algorithm>

#include "base/failpoint/fail_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "formats/file_writer.h"
#include "formats/io/async_flush_stream_poller.h"

namespace starrocks::connector {

DEFINE_FAIL_POINT(parquet_chunk_writer_init_failed);

PartitionChunkWriter::PartitionChunkWriter(std::string partition, std::vector<int8_t> partition_field_null_list,
                                           const std::shared_ptr<PartitionChunkWriterContext>& ctx)
        : _partition(std::move(partition)),
          _partition_field_null_list(std::move(partition_field_null_list)),
          _file_writer_factory(ctx->file_writer_factory),
          _location_provider(ctx->location_provider),
          _max_file_size(ctx->max_file_size),
          _is_default_partition(ctx->is_default_partition) {
    _commit_extra_data.resize(_partition_field_null_list.size(), '0');
    std::transform(_partition_field_null_list.begin(), _partition_field_null_list.end(), _commit_extra_data.begin(),
                   [](int8_t b) { return b + '0'; });
}

Status PartitionChunkWriter::create_file_writer_if_needed() {
    if (!_file_writer) {
        std::string path = _is_default_partition ? _location_provider->get() : _location_provider->get(_partition);
        ASSIGN_OR_RETURN(auto new_writer_and_stream, _file_writer_factory->create(path));
        // Declare out_stream before file_writer so any early return or thrown exception destroys
        // file_writer before out_stream (file_writer may hold a raw pointer to out_stream).
        std::shared_ptr<formats::AsyncFlushOutputStream> out_stream = std::move(new_writer_and_stream.stream);
        std::shared_ptr<formats::FileWriter> file_writer = std::move(new_writer_and_stream.writer);
        if (file_writer == nullptr) {
            return Status::InternalError("FileWriterFactory returned null file writer");
        }

        FAIL_POINT_TRIGGER_EXECUTE(parquet_chunk_writer_init_failed,
                                   { return Status::InternalError("Create file writer failed due to fail point"); });

        Status st = file_writer->init();
        if (!st.ok()) {
            // Clean up without calling close() on an uninitialized FileWriter or leaving a
            // half-initialized _file_writer / unregistered _out_stream on this writer.
            file_writer.reset();
            out_stream.reset();
            return st;
        }

        if (_io_poller != nullptr) {
            _io_poller->enqueue(out_stream);
        }
        _out_stream = std::move(out_stream);
        _file_writer = std::move(file_writer);
        {
            std::lock_guard<std::mutex> l(_status_mutex);
            _current_filename = std::move(path);
        }
    }
    return Status::OK();
}

Status PartitionChunkWriter::status() const {
    std::lock_guard<std::mutex> l(_status_mutex);
    return _status;
}

std::string PartitionChunkWriter::current_filename() const {
    std::lock_guard<std::mutex> l(_status_mutex);
    return _current_filename.empty() ? _partition : _current_filename;
}

void PartitionChunkWriter::record_error(const Status& st) {
    if (st.ok()) {
        return;
    }
    bool first_error = false;
    {
        std::lock_guard<std::mutex> l(_status_mutex);
        if (_status.ok()) {
            _status = st;
            first_error = true;
        }
    }
    if (first_error && _error_handler != nullptr) {
        _error_handler(st);
    }
}

Status PartitionChunkWriter::abort(const Status& cause) {
    record_error(cause);
    if (_file_writer) {
        // Guarantee _file_writer is destroyed before _out_stream and members are cleared
        // even if close() or _commit_callback throws.
        DeferOp clear_writer([this]() {
            _file_writer = nullptr;
            _out_stream = nullptr;
            std::lock_guard<std::mutex> l(_status_mutex);
            _current_filename.clear();
        });
        auto file_result = _file_writer->close();
        file_result.io_status.update(status());
        CommitResult result{.file_result = std::move(file_result)};
        result.set_partition_null_fingerprint(_commit_extra_data);
        if (_commit_callback) {
            _commit_callback(result);
        }
    }
    return status();
}

Status PartitionChunkWriter::commit_file() {
    if (!_file_writer) {
        return status();
    }
    SCOPED_TIMER(_sink_profile ? _sink_profile->commit_file_timer : nullptr);
    int64_t file_size = 0;
    DeferOp clear_writer([this, &file_size]() {
        _file_writer = nullptr;
        VLOG(3) << "commit to remote file, filename: " << (_out_stream ? _out_stream->filename() : _partition)
                << ", size: " << file_size;
        _out_stream = nullptr;
        std::lock_guard<std::mutex> l(_status_mutex);
        _current_filename.clear();
    });
    auto file_result = _file_writer->close();
    if (Status sticky = status(); !sticky.ok()) {
        file_result.io_status.update(sticky);
    }
    const auto io_status = file_result.io_status;
    file_size = file_result.file_statistics.file_size;
    CommitResult result{.file_result = std::move(file_result)};
    result.set_partition_null_fingerprint(_commit_extra_data);
    if (_commit_callback) {
        _commit_callback(result);
    }
    return io_status;
}

Status BufferPartitionChunkWriter::init() {
    RETURN_IF_ERROR(create_file_writer_if_needed());
    return Status::OK();
}

Status BufferPartitionChunkWriter::write(const ChunkPtr& chunk) {
    RETURN_IF_ERROR(status());
    if (_file_writer && _file_writer->get_written_bytes() >= _max_file_size) {
        RETURN_IF_ERROR(commit_file());
    }
    RETURN_IF_ERROR(create_file_writer_if_needed());
    SCOPED_TIMER(_sink_profile ? _sink_profile->write_file_timer : nullptr);
    return _file_writer->write(chunk.get());
}

Status BufferPartitionChunkWriter::flush() {
    if (Status st = status(); !st.ok()) {
        return abort(st);
    }
    return commit_file();
}

Status BufferPartitionChunkWriter::wait_flush() {
    return status();
}

Status BufferPartitionChunkWriter::finish() {
    if (Status st = status(); !st.ok()) {
        return abort(st);
    }
    return commit_file();
}

} // namespace starrocks::connector
