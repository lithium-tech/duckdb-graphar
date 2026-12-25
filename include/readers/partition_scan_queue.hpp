#pragma once

#include "readers/adjacency_ranges.hpp"

#include <chrono>
#include <cmath>
#include <condition_variable>
#include <deque>
#include <exception>
#include <mutex>
#include <optional>

namespace duckdb::graphar_scan {

// Interrupt() sets a flag, without notifying synchronous condition variables.
inline constexpr auto interruption_poll_interval = std::chrono::milliseconds(50);

enum class PartitionAcquireResult { READY, BLOCKED, EXHAUSTED };

// A synchronous caller cannot register a DuckDB task callback.
struct SynchronousPartitionWait {
    using Request = std::nullptr_t;
    bool Park(Request) { return false; }
    void Wake(std::unique_lock<std::mutex>&) {}
};

// Reserve in physical order, load outside the lock, and publish in reservation order.
// Each pending partition holds a resumable producer and at most one prepared physical file.
// The only execution threads are the workers calling Next().
template <class Task, class Partition = PhysicalPartition, class Waiter = SynchronousPartitionWait>
class PartitionScanQueue {
public:
    PartitionScanQueue(int64_t partitions, int64_t chunk_size, uint64_t workers, bool split_file,
                       std::pmr::memory_resource* memory, bool selective_split = false)
        : partitions(partitions),
          chunk_size(chunk_size),
          workers(workers),
          split_file(split_file && partitions > 0 && (selective_split ? workers > 1 : workers / partitions > 1)),
          selective_split(selective_split && this->split_file),
          memory(memory) {}

    template <class Count, class Prepare, class Check>
    PartitionAcquireResult Next(Count count, Prepare prepare, Task& task, uint64_t& task_id, Check check,
                                typename Waiter::Request request = {}) {
        return Next<true>([](int64_t chunk) { return chunk; },
                          [&](int64_t chunk) { return Partition(chunk, chunk_size, count(chunk), memory); },
                          [](Partition& part) { return part.Files().NextFile(); }, prepare, task, task_id, check,
                          request);
    }

    // Reserve only advances an in-memory cursor. Read and Advance may perform I/O outside the lock.
    // InlineAdvance is reserved for full/logical partitions whose NextFile performs no I/O.
    // Every caller supplies a check that throws on cancellation. It must not re-enter this queue.
    template <bool InlineAdvance = false, class Reserve, class Read, class Advance, class Prepare, class Check>
    PartitionAcquireResult Next(Reserve reserve, Read read, Advance advance, Prepare prepare, Task& task,
                                uint64_t& task_id, Check check, typename Waiter::Request request = {}) {
        std::unique_lock<std::mutex> guard(lock);
        try {
            while (true) {
                if (failure) std::rethrow_exception(failure);
                check();
                if (HasPublishedFile()) {
                    auto& file = files.front();
                    if (file.next == file.tasks->size()) {
                        files.pop_front();
                        Notify(guard);
                        continue;
                    }
                    task = std::move((*file.tasks)[file.next++]);
                    task_id = next_task++;
                    if (selective_split) ++active_tasks;
                    if (file.next == file.tasks->size()) files.pop_front();
                    Notify(guard);
                    return PartitionAcquireResult::READY;
                }
                if (CanAdvancePartition()) {
                    auto& head = pending.front();
                    auto& partition = *head.partition;
                    auto& cursor = partition.Files();
                    if (!head.ready) {
                        if (cursor.Empty()) {
                            pending.pop_front();
                            Notify(guard);
                            continue;
                        }
                        if (cursor.CanAdvanceInline()) {
                            head.ready = cursor.NextFile();
                        } else {
                            head.loading = true;
                            Load(
                                guard, check, [&] { return advance(partition); },
                                [&](auto next) {
                                    head.ready = std::move(next);
                                    head.loading = false;
                                });
                            continue;
                        }
                    }
                    auto physical = std::move(*head.ready);
                    const auto parallelism = SplitParallelism(cursor);
                    head.ready.reset();
                    const bool partition_done = cursor.Empty();
                    if (partition_done) pending.pop_front();
                    // Without an earlier unpublished file, the unsplit task is already next in order.
                    if (parallelism <= 1 && files.empty()) {
                        task = Task(std::move(physical));
                        task_id = next_task++;
                        if (selective_split) ++active_tasks;
                        Notify(guard);
                        return PartitionAcquireResult::READY;
                    }
                    auto& file = files.emplace_back();
                    file.reserved = parallelism;
                    if (parallelism <= 1) {
                        file.tasks.emplace();
                        file.tasks->emplace_back(std::move(physical));
                        if (partition_done) Notify(guard);
                    } else {
                        if (partition_done) {
                            // An unpublished file cannot be popped by another worker.
                            Notify(guard);
                            if (failure) std::rethrow_exception(failure);
                            check();
                        }
                        Load(
                            guard, check, [&] { return prepare(std::move(physical), parallelism); },
                            [&](auto prepared) { file.tasks.emplace(std::move(prepared)); });
                    }
                    continue;
                }
                if (CanReservePartition()) {
                    auto selected = reserve(next_partition++);
                    auto& entry = pending.emplace_back();
                    if constexpr (InlineAdvance) {
                        Load(
                            guard, check, [&] { return read(std::move(selected)); },
                            [&](auto&& mapped) {
                                entry.partition.emplace(std::move(mapped));
                                entry.loading = false;
                            });
                    } else {
                        // Prepare the first file of different partitions concurrently.
                        Load(
                            guard, check,
                            [&] {
                                auto mapped = read(std::move(selected));
                                auto first = advance(mapped);
                                return std::make_pair(std::move(mapped), std::move(first));
                            },
                            [&](auto&& mapped) {
                                entry.partition.emplace(std::move(mapped.first));
                                entry.ready = std::move(mapped.second);
                                entry.loading = false;
                            });
                    }
                    continue;
                }
                if (Exhausted()) return PartitionAcquireResult::EXHAUSTED;
                // Native task executors park instead of occupying a worker.
                if (waiter.Park(request)) return PartitionAcquireResult::BLOCKED;
                // DuckDB interruption does not notify this condition variable.
                // Publication still wakes workers immediately; polling is only for cancellation.
                changed.wait_for(guard, interruption_poll_interval);
            }
        } catch (...) {
            if (!guard.owns_lock()) guard.lock();
            // Errors during reservation, mapping, splitting or publication must wake every waiter.
            if (!failure) failure = std::current_exception();
            Notify(guard);
            throw;
        }
    }

    // Only the adaptive traversal queues account for issued work. Completion
    // changes the budget for later preparations, not the publication order.
    void Complete() {
        if (!selective_split) return;
        std::lock_guard<std::mutex> guard(lock);
        --active_tasks;
    }

private:
    uint64_t SplitParallelism(const PhysicalPartition& cursor) {
        if (!split_file) return 1;
        if (!selective_split) return workers / std::max<uint64_t>(partitions, cursor.FileCount());
        // If this is the last known file, an unusually large file can outlive
        // all issued smaller files. Publish a bounded subdivision now, even
        // if those workers are still busy. No active reader is rescheduled.
        const auto rows = cursor.LastRows();
        const auto previous_peak = largest_file_rows;
        largest_file_rows = std::max(largest_file_rows, rows);
        const bool terminal = files.empty() && pending.size() == 1 && next_partition == partitions && cursor.Empty();
        const auto tail_budget = terminal && active_tasks && previous_peak && rows > previous_peak
                                     ? std::min(workers, rows / previous_peak + (rows % previous_peak != 0))
                                     : uint64_t{1};
        // Share the remaining worker budget across independent producers and
        // known files. Never grant a full worker budget to each partition.
        uint64_t occupied = active_tasks;
        for (const auto& file : files) {
            occupied += file.tasks ? file.tasks->size() - file.next : file.reserved;
            if (occupied >= workers) return 1;
        }
        if (occupied >= workers) return 1;
        const auto available = workers - occupied;
        if (available == 1) return tail_budget;
        // Unprepared partitions are independent work, not necessarily equal
        // work. Use the ready files as the only available sample of skew.
        long double independent = static_cast<uint64_t>(partitions - next_partition) + pending.size();
        independent += cursor.RemainingFiles();
        long double known_rows = cursor.LastRows();
        uint64_t known_files = 1;
        for (size_t i = 1; i < pending.size(); ++i) {
            auto& peer = pending[i];
            if (peer.loading) continue;
            const auto& other = peer.partition->Files();
            if (peer.ready) {
                independent += other.RemainingFiles();
                known_rows += other.LastRows();
                ++known_files;
            } else if (other.CanAdvanceInline()) {
                if (other.Empty()) {
                    --independent;
                    continue;
                }
                independent += other.RemainingFiles() - 1;
                known_rows += other.KnownNextRows();
                ++known_files;
            }
        }
        const auto ordinary = independent >= available ? uint64_t{1} : static_cast<uint64_t>(available / independent);
        if (known_files == 1 || !known_rows) return std::max(ordinary, tail_budget);
        // Estimate unseen file weights by the mean of the ready sample. A
        // large observed file can use more slots, but never more than the
        // shared budget. Uniform work receives no extra split for skew.
        const auto desired = std::ceil(static_cast<long double>(cursor.LastRows()) * known_files * available /
                                       (known_rows * independent));
        return std::max({ordinary, tail_budget, static_cast<uint64_t>(std::min<long double>(available, desired))});
    }

    bool HasPublishedFile() const { return !files.empty() && files.front().tasks.has_value(); }
    bool CanAdvancePartition() const { return !pending.empty() && !pending.front().loading && files.size() < workers; }
    bool CanReservePartition() const { return next_partition < partitions && pending.size() < workers; }
    bool Exhausted() const { return pending.empty() && files.empty() && next_partition == partitions; }

    // Wake may temporarily unlock the queue; callers must not reuse consumable entries after it.
    void Notify(std::unique_lock<std::mutex>& guard) {
        if (failure || HasPublishedFile() || CanAdvancePartition() || CanReservePartition() || Exhausted()) {
            changed.notify_all();
            waiter.Wake(guard);
        }
    }

    template <class Check, class Read, class Publish>
    void Load(std::unique_lock<std::mutex>& guard, Check& check, Read read, Publish publish) {
        guard.unlock();
        auto result = read();
        guard.lock();
        if (failure) std::rethrow_exception(failure);
        check();
        publish(std::move(result));
        Notify(guard);
    }

    struct Pending {
        std::optional<Partition> partition;
        std::optional<ChunkTask> ready;
        bool loading = true;
    };
    struct File {
        std::optional<std::vector<Task>> tasks;
        size_t next = 0;
        uint64_t reserved = 1;
    };
    const int64_t partitions;
    const int64_t chunk_size;
    const uint64_t workers;
    const bool split_file;
    const bool selective_split;
    std::pmr::memory_resource* const memory;
    std::mutex lock;
    Waiter waiter;
    std::condition_variable changed;
    std::deque<Pending> pending;
    std::deque<File> files;
    int64_t next_partition = 0;
    uint64_t next_task = 0;
    uint64_t active_tasks = 0;
    uint64_t largest_file_rows = 0;
    std::exception_ptr failure;
};

}  // namespace duckdb::graphar_scan
