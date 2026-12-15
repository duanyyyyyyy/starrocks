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
#include <utility>
#include <vector>

#include "column/chunk.h"
#include "column/vectorized_fwd.h"

namespace starrocks::connector {

// Immutable sealed batch transferred from the operator thread to an asynchronous flush worker.
struct MemTableBatch {
    std::vector<ChunkPtr> chunks;
    int64_t bytes_usage = 0;
    int64_t num_rows = 0;

    bool empty() const { return chunks.empty() || num_rows == 0; }

    void clear() {
        chunks.clear();
        bytes_usage = 0;
        num_rows = 0;
    }
};

// Lightweight active chunk buffer held per partition writer before sealing into a Parquet row group.
// Avoids copying incoming chunks on the operator thread and tracks exact uncompressed byte footprint.
class ChunkMemTable {
public:
    void append(const ChunkPtr& chunk) {
        if (chunk == nullptr || chunk->num_rows() == 0) {
            return;
        }
        _bytes_usage += static_cast<int64_t>(chunk->bytes_usage());
        _num_rows += static_cast<int64_t>(chunk->num_rows());
        _chunks.push_back(chunk);
    }

    MemTableBatch seal() {
        MemTableBatch batch;
        batch.chunks = std::move(_chunks);
        batch.bytes_usage = _bytes_usage;
        batch.num_rows = _num_rows;
        _chunks.clear();
        _bytes_usage = 0;
        _num_rows = 0;
        return batch;
    }

    void clear() {
        _chunks.clear();
        _bytes_usage = 0;
        _num_rows = 0;
    }

    bool empty() const { return _chunks.empty() || _num_rows == 0; }

    int64_t bytes_usage() const { return _bytes_usage; }

    int64_t num_rows() const { return _num_rows; }

    size_t num_chunks() const { return _chunks.size(); }

private:
    std::vector<ChunkPtr> _chunks;
    int64_t _bytes_usage = 0;
    int64_t _num_rows = 0;
};

} // namespace starrocks::connector
