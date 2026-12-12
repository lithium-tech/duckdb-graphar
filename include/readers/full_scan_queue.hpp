#pragma once

#include "readers/adjacency_ranges.hpp"

#include <condition_variable>
#include <deque>
#include <exception>
#include <mutex>
#include <optional>

namespace duckdb::graphar_scan {

// Reserve in physical order, load outside the lock, and publish batches in reservation order.
template <class Task>
class FullScanQueue {
public:
    FullScanQueue(int64_t partitions, int64_t chunk_size, uint64_t workers, bool split_file)
        : partitions(partitions), chunk_size(chunk_size), workers(workers), split_file(split_file) {}

    template <class Count, class Prepare>
    bool Next(Count count, Prepare prepare, Task& task, uint64_t& task_id) {
        std::unique_lock<std::mutex> guard(lock);
        while (true) {
            if (failure) std::rethrow_exception(failure);
            if (!files.empty() && files.front().tasks) {
                auto& file = files.front();
                if (file.next == file.tasks->size()) {
                    files.pop_front();
                    continue;
                }
                task = std::move((*file.tasks)[file.next++]);
                task_id = next_task++;
                if (file.next == file.tasks->size()) files.pop_front();
                changed.notify_all();
                return true;
            }
            if (!pending.empty() && pending.front().rows) {
                auto& partition = pending.front();
                const auto rows = *partition.rows;
                if (partition.position == rows) {
                    pending.pop_front();
                    continue;
                }
                if (files.size() < workers) {
                    const auto size = std::min(rows - partition.position, chunk_size);
                    ChunkTask physical{partition.chunk, partition.position / chunk_size, {{0, size}}};
                    partition.position += size;
                    const auto file_count = static_cast<uint64_t>(rows / chunk_size + (rows % chunk_size != 0));
                    const auto parallelism = workers / std::max<uint64_t>(partitions, file_count);
                    if (partition.position == rows) pending.pop_front();
                    auto& file = files.emplace_back();
                    if (!split_file || parallelism <= 1) {
                        file.tasks.emplace();
                        file.tasks->emplace_back(std::move(physical));
                    } else {
                        Load(
                            guard, [&] { return prepare(std::move(physical), parallelism); },
                            [&](auto prepared) { file.tasks.emplace(std::move(prepared)); });
                    }
                    continue;
                }
            }
            if (next_partition < partitions && pending.size() < workers) {
                auto& partition = pending.emplace_back(Partition{next_partition++, 0, std::nullopt});
                Load(guard, [&] { return count(partition.chunk); }, [&](int64_t rows) { partition.rows = rows; });
                continue;
            }
            if (pending.empty() && files.empty() && next_partition == partitions) return false;
            changed.wait(guard);
        }
    }

private:
    template <class Read, class Publish>
    void Load(std::unique_lock<std::mutex>& guard, Read read, Publish publish) {
        guard.unlock();
        try {
            auto result = read();
            guard.lock();
            publish(std::move(result));
        } catch (...) {
            if (!guard.owns_lock()) guard.lock();
            failure = std::current_exception();
            changed.notify_all();
            throw;
        }
        changed.notify_all();
    }

    struct Partition {
        int64_t chunk;
        int64_t position;
        std::optional<int64_t> rows;
    };
    struct File {
        std::optional<std::vector<Task>> tasks;
        size_t next = 0;
    };
    const int64_t partitions;
    const int64_t chunk_size;
    const uint64_t workers;
    const bool split_file;
    std::mutex lock;
    std::condition_variable changed;
    std::deque<Partition> pending;
    std::deque<File> files;
    int64_t next_partition = 0;
    uint64_t next_task = 0;
    std::exception_ptr failure;
};

}  // namespace duckdb::graphar_scan
