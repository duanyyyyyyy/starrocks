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

#include "connector/common/partition_chunk_writer_memory_manager.h"

#include "common/logging.h"

namespace starrocks::connector {

void PartitionChunkWriterMemoryManager::_attach_candidates(std::vector<PartitionChunkWriterPtr>* writers) {
    if (writers == nullptr) {
        return;
    }
    for (auto& writer : *writers) {
        if (writer != nullptr) {
            (void)writer->attach_inflight_memory_tracker(_inflight_flush_memory);
        }
    }
}

Status PartitionChunkWriterMemoryManager::init(std::vector<PartitionChunkWriterPtr>* writers,
                                               formats::AsyncFlushStreamPoller* io_poller) {
    for (auto* candidates : _candidate_lists) {
        if (candidates == nullptr) {
            continue;
        }
        for (auto& writer : *candidates) {
            if (writer != nullptr) {
                (void)writer->attach_inflight_memory_tracker(nullptr);
            }
        }
    }
    _candidate_lists.clear();
    _io_releasable_memory.store(0, std::memory_order_relaxed);
    _untracked_inflight_memory.store(0, std::memory_order_relaxed);
    _writer_occupied_memory.store(0, std::memory_order_relaxed);
    _io_poller = io_poller;
    _closed.store(false, std::memory_order_release);
    if (writers != nullptr) {
        _candidate_lists.push_back(writers);
        _attach_candidates(writers);
    }
    return Status::OK();
}

void PartitionChunkWriterMemoryManager::add_candidates(std::vector<PartitionChunkWriterPtr>* writers) {
    if (writers == nullptr || _closed.load(std::memory_order_acquire)) {
        return;
    }
    _candidate_lists.push_back(writers);
    _attach_candidates(writers);
}

bool PartitionChunkWriterMemoryManager::kill_victim() {
    if (_closed.load(std::memory_order_acquire)) {
        return false;
    }
    // Find a target file writer to flush across all registered candidate lists.
    // For buffered partition writer, choose the the writer with the largest file size.
    // For spillable partition writer, choose the the writer with the largest memory size that can be spilled.
    PartitionChunkWriterPtr victim = nullptr;
    for (auto* candidates : _candidate_lists) {
        if (candidates == nullptr) {
            continue;
        }
        for (auto& writer : *candidates) {
            if (writer == nullptr) {
                continue;
            }
            int64_t flushable_bytes = writer->get_flushable_bytes();
            if (flushable_bytes == 0) {
                continue;
            }
            if (victim && flushable_bytes < victim->get_flushable_bytes()) {
                continue;
            }
            victim = writer;
        }
    }
    if (victim == nullptr) {
        return false;
    }

    // The flush will decrease the writer flushable memory bytes, so it usually
    // will not be choosed in a short time.
    const std::string filename = victim->current_filename();
    size_t flush_bytes = victim->get_flushable_bytes();
    const auto result = victim->flush();
    LOG(INFO) << "kill victim: " << filename << ", result: " << result << ", flushable_bytes: " << flush_bytes;
    return true;
}

int64_t PartitionChunkWriterMemoryManager::update_releasable_memory() {
    if (_closed.load(std::memory_order_acquire)) {
        return 0;
    }
    const int64_t io_releasable = _io_poller != nullptr ? _io_poller->releasable_memory() : 0;
    _io_releasable_memory.store(io_releasable, std::memory_order_relaxed);

    int64_t untracked_inflight = 0;
    for (auto* candidates : _candidate_lists) {
        if (candidates == nullptr) {
            continue;
        }
        for (auto& writer : *candidates) {
            if (writer == nullptr) {
                continue;
            }
            if (!writer->attach_inflight_memory_tracker(_inflight_flush_memory)) {
                untracked_inflight += writer->get_inflight_flush_bytes();
            }
        }
    }
    _untracked_inflight_memory.store(untracked_inflight, std::memory_order_relaxed);
    return releasable_memory();
}

bool PartitionChunkWriterMemoryManager::has_inflight_backpressure() const {
    if (_closed.load(std::memory_order_acquire)) {
        return false;
    }
    for (auto* candidates : _candidate_lists) {
        if (candidates == nullptr) {
            continue;
        }
        for (const auto& writer : *candidates) {
            if (writer != nullptr && writer->has_inflight_backpressure()) {
                return true;
            }
        }
    }
    return false;
}

int64_t PartitionChunkWriterMemoryManager::update_writer_occupied_memory() {
    if (_closed.load(std::memory_order_acquire)) {
        return 0;
    }
    int64_t writer_occupied_memory = 0;
    for (auto* candidates : _candidate_lists) {
        if (candidates == nullptr) {
            continue;
        }
        for (auto& writer : *candidates) {
            if (writer == nullptr) {
                continue;
            }
            (void)writer->attach_inflight_memory_tracker(_inflight_flush_memory);
            writer_occupied_memory += writer->get_flushable_bytes();
        }
    }
    _writer_occupied_memory.store(writer_occupied_memory, std::memory_order_relaxed);
    return writer_occupied_memory;
}

void PartitionChunkWriterMemoryManager::close() {
    if (_closed.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    for (auto* candidates : _candidate_lists) {
        if (candidates == nullptr) {
            continue;
        }
        for (auto& writer : *candidates) {
            if (writer != nullptr) {
                (void)writer->attach_inflight_memory_tracker(nullptr);
            }
        }
    }
    _candidate_lists.clear();
    _io_poller = nullptr;
    _io_releasable_memory.store(0, std::memory_order_relaxed);
    _untracked_inflight_memory.store(0, std::memory_order_relaxed);
    _writer_occupied_memory.store(0, std::memory_order_relaxed);
}

} // namespace starrocks::connector
