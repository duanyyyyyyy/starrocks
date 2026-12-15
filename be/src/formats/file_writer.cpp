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

#include "formats/file_writer.h"

#include <fmt/format.h>

#include <algorithm>
#include <utility>

#include "column/chunk.h"
#include "formats/io/async_flush_output_stream.h"

namespace starrocks::formats {

Status FileWriter::write_batch(const std::vector<ChunkPtr>& chunks, std::span<const PermutationItem> permutation) {
    if (chunks.empty() || permutation.empty()) {
        return Status::OK();
    }
    const Chunk* template_chunk = nullptr;
    for (const auto& chunk : chunks) {
        if (chunk != nullptr && chunk->num_columns() > 0) {
            template_chunk = chunk.get();
            break;
        }
    }
    if (template_chunk == nullptr) {
        return Status::OK();
    }

    constexpr size_t kSliceRows = 4096;
    const size_t batch_cap = std::min(kSliceRows, permutation.size());
    auto slice_chunk = template_chunk->clone_empty_with_schema(batch_cap);
    for (const auto& [slot_id, index] : template_chunk->get_slot_id_to_index_map()) {
        slice_chunk->set_slot_id_to_index(slot_id, index);
    }

    for (size_t offset = 0; offset < permutation.size(); offset += kSliceRows) {
        const size_t n = std::min(kSliceRows, permutation.size() - offset);
        slice_chunk->reset();
        materialize_by_permutation(slice_chunk.get(), chunks, permutation.subspan(offset, n));
        RETURN_IF_ERROR(write(slice_chunk.get()));
    }
    return Status::OK();
}

UnknownFileWriterFactory::UnknownFileWriterFactory(std::string format) : _format(std::move(format)) {}

Status UnknownFileWriterFactory::init() {
    return Status::NotSupported(fmt::format("got unsupported file format: {}", _format));
}

StatusOr<WriterAndStream> UnknownFileWriterFactory::create(const std::string& path) const {
    return Status::NotSupported(fmt::format("got unsupported file format: {}", _format));
}

} // namespace starrocks::formats
