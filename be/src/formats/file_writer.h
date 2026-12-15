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

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "column/sorting/sort_permute.h"
#include "column/vectorized_fwd.h"
#include "common/status.h"
#include "common/statusor.h"
#include "formats/file_commit_result.h"

namespace starrocks {
class ThreadPool;
} // namespace starrocks

namespace starrocks::formats {

class AsyncFlushOutputStream;

struct FileWriterOptions {
    virtual ~FileWriterOptions() = default;
};

class FileWriter {
public:
    virtual ~FileWriter() = default;
    virtual Status init() = 0;
    virtual int64_t get_written_bytes() = 0;
    virtual int64_t get_allocated_bytes() = 0;
    virtual int64_t get_flush_batch_size() = 0;
    virtual Status write(Chunk* chunk) = 0;
    virtual bool supports_batch_write() const { return false; }
    virtual Status write_batch(const std::vector<ChunkPtr>& chunks) {
        for (const auto& chunk : chunks) {
            if (chunk != nullptr) {
                RETURN_IF_ERROR(write(chunk.get()));
            }
        }
        return Status::OK();
    }
    // Write `chunks` in the row order specified by `permutation` (each item addresses
    // {chunk_index, index_in_chunk}). Formats that support batch writing (e.g. Parquet)
    // gather rows column-at-a-time in small cache-resident slices directly into column encoders
    // without materializing a full sorted copy of the input chunks.
    virtual Status write_batch(const std::vector<ChunkPtr>& chunks, std::span<const PermutationItem> permutation);
    // Optional compute pool for intra-row-group parallel column encoding on large batches.
    // max_threads == 1 disables parallel column encoding; 0 selects an automatic default.
    virtual void set_encode_thread_pool(ThreadPool* pool, int32_t max_threads = 0) {}
    virtual FileCommitResult close() = 0;
};

struct WriterAndStream {
    std::unique_ptr<AsyncFlushOutputStream> stream;
    std::unique_ptr<FileWriter> writer;
};

class FileWriterFactory {
public:
    virtual ~FileWriterFactory() = default;

    virtual Status init() = 0;

    virtual StatusOr<WriterAndStream> create(const std::string& path) const = 0;

    // Preferred uncompressed MemTable batch size before flushing via FileWriter::write_batch().
    // Returns 0 when the format does not benefit from MemTable batching (e.g., ORC/CSV).
    virtual int64_t preferred_memtable_bytes() const { return 0; }

    // Whether create() truncates a file that already exists at the path. By default the path must not have a file
    // yet, which file systems that can tell, such as HDFS and local disks, enforce with an AlreadyExist error.
    void set_overwrite_existing(bool overwrite_existing) { _overwrite_existing = overwrite_existing; }
    bool overwrite_existing() const { return _overwrite_existing; }

private:
    bool _overwrite_existing = false;
};

class UnknownFileWriterFactory : public FileWriterFactory {
public:
    UnknownFileWriterFactory(std::string format);

    Status init() override;

    StatusOr<WriterAndStream> create(const std::string& path) const override;

private:
    std::string _format;
};

} // namespace starrocks::formats
