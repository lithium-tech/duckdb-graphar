#pragma once

#include "readers/adjacency_ranges.hpp"
#include "readers/sparse_growth.hpp"

#include <boost/unordered/unordered_flat_set.hpp>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace duckdb::graphar_scan {

// All calls are made under the hop phase lock. A reservation counts until its queue call returns;
// exhaustion alone is not sufficient while another worker is publishing or executing a root task.
class RootPhaseBarrier {
public:
    bool Reserve() {
        if (exhausted) return false;
        ++acquiring;
        return true;
    }
    bool Acquired(bool task) {
        --acquiring;
        if (task)
            ++outstanding;
        else
            exhausted = true;
        return Ready();
    }
    bool Parked() {
        --acquiring;
        return Ready();
    }
    bool Complete() {
        --outstanding;
        return Ready();
    }

private:
    bool Ready() const { return exhausted && acquiring == 0 && outstanding == 0; }
    size_t acquiring = 0;
    size_t outstanding = 0;
    bool exhausted = false;
};

// Promote when bitmap storage is no larger than the sparse storage or a required growth.
class ChunkVertices {
    using SparseSet = boost::unordered_flat_set<uint64_t, boost::hash<uint64_t>, std::equal_to<uint64_t>,
                                                std::pmr::polymorphic_allocator<uint64_t>>;

public:
    explicit ChunkVertices(uint64_t width, std::pmr::memory_resource* memory = std::pmr::get_default_resource())
        : words(width / 64 + (width % 64 != 0)), sparse(memory), bits(memory) {}

    ChunkVertices(const ChunkVertices&) = delete;
    ChunkVertices& operator=(const ChunkVertices&) = delete;
    // The chunk is moved only after the root barrier or while exclusively owned.
    ChunkVertices(ChunkVertices&& other)
        : words(other.words), sparse(std::move(other.sparse)), bits(std::move(other.bits)) {}
    ChunkVertices& operator=(ChunkVertices&&) = delete;

    void Insert(uint64_t index) {
        if (!bits.empty()) {
            bits[index / 64] |= uint64_t{1} << (index % 64);
            return;
        }
        if (PromoteBeforeGrowth(sparse, sparse.size() + 1, words)) {
            if (sparse.contains(index)) return;
            MakeDense();
            bits[index / 64] |= uint64_t{1} << (index % 64);
        } else if (sparse.insert(index).second && sparse.bucket_count() >= words) {
            MakeDense();
        }
    }

    bool Contains(uint64_t index) const {
        return bits.empty() ? sparse.contains(index) : (bits[index / 64] & (uint64_t{1} << (index % 64))) != 0;
    }

    bool Empty() const {
        return bits.empty() ? sparse.empty()
                            : std::none_of(bits.begin(), bits.end(), [](auto word) { return word != 0; });
    }

private:
    friend class ChunkFrontier;

    bool Exclude(const ChunkVertices& other) {
        if (bits.empty()) {
            if (other.bits.empty() && other.sparse.size() < sparse.size()) {
                for (auto index : other.sparse) sparse.erase(index);
            } else {
                for (auto it = sparse.begin(); it != sparse.end();) {
                    if (other.Contains(*it))
                        it = sparse.erase(it);
                    else
                        ++it;
                }
            }
        } else if (other.bits.empty()) {
            for (auto index : other.sparse) bits[index / 64] &= ~(uint64_t{1} << (index % 64));
        } else {
            uint64_t remaining = 0;
            for (size_t i = 0; i < bits.size(); ++i) {
                bits[i] &= ~other.bits[i];
                remaining |= bits[i];
            }
            return remaining != 0;
        }
        return !Empty();
    }

    void Merge(ChunkVertices&& other) {
        std::lock_guard<std::mutex> guard(merge_lock);
        if (other.bits.empty()) {
            if (bits.empty()) {
                // Retain the larger table; size growth to the union.
                if (sparse.size() < other.sparse.size()) sparse.swap(other.sparse);
                if (other.sparse.size() > sparse.max_load() - sparse.size()) {
                    auto size = sparse.size();
                    for (auto index : other.sparse) {
                        size += !sparse.contains(index);
                        if (size >= words) break;
                    }
                    if (PromoteBeforeGrowth(sparse, size, words)) {
                        MakeDense();
                    } else if (size > sparse.max_load()) {
                        sparse.reserve(size);
                        if (sparse.bucket_count() >= words) MakeDense();
                    }
                }
                if (bits.empty()) {
                    sparse.insert(other.sparse.begin(), other.sparse.end());
                    return;
                }
            }
            for (auto index : other.sparse) bits[index / 64] |= uint64_t{1} << (index % 64);
        } else if (bits.empty()) {
            bits = std::move(other.bits);
            for (auto index : sparse) bits[index / 64] |= uint64_t{1} << (index % 64);
            ReleaseSparse();
        } else {
            for (size_t i = 0; i < bits.size(); ++i) bits[i] |= other.bits[i];
        }
    }

public:
    // A dense cursor borrows immutable root bits, or takes ownership of a consumed frontier chunk.
    // Sparse chunks need a local sort, but never a materialized vector of CSR ranges.
    class RangeCursor {
    public:
        using Range = std::pair<uint64_t, uint64_t>;

        explicit RangeCursor(const ChunkVertices& vertices)
            : data(vertices.bits.get_allocator().resource()), dense(!vertices.bits.empty()) {
            if (dense) {
                borrowed = &vertices.bits;
                SetDenseEnd(*borrowed);
            } else {
                Sort(vertices.sparse);
            }
        }
        explicit RangeCursor(ChunkVertices&& vertices)
            : data(vertices.bits.get_allocator().resource()), dense(!vertices.bits.empty()) {
            if (dense) {
                data = std::move(vertices.bits);
                SetDenseEnd(data);
            } else {
                Sort(vertices.sparse);
            }
        }

        bool Exhausted() const { return position == limit; }

        template <class Check>
        std::optional<Range> Next(Check check) {
            if (Exhausted()) return std::nullopt;
            if (!dense) {
                const auto begin = data[position++];
                auto end = begin + 1;
                while (position < data.size() && data[position] == end) {
                    check();
                    ++position;
                    ++end;
                }
                check();
                return Range{begin, end};
            }
            const auto& bits = borrowed ? *borrowed : data;
            auto word_index = position / 64;
            auto shift = position % 64;
            const auto words = (limit - 1) / 64 + 1;
            while (word_index < words) {
                check();
                const auto word = bits[word_index] & (~uint64_t{0} << shift);
                if (word) {
                    const auto first = std::countr_zero(word);
                    const auto length = std::countr_one(word >> first);
                    const auto begin = word_index * 64 + first;
                    position = begin + length;
                    // A consecutive run may cross arbitrarily many complete words.
                    while (position % 64 == 0 && position / 64 < words) {
                        check();
                        const auto next = std::countr_one(bits[position / 64]);
                        position += next;
                        if (next != 64) break;
                    }
                    return Range{begin, position};
                }
                ++word_index;
                shift = 0;
            }
            position = limit;
            return std::nullopt;
        }

    private:
        void SetDenseEnd(const std::pmr::vector<uint64_t>& bits) {
            // Locate the actual end once; Next and Exhausted never scan the empty suffix.
            auto last = bits.size();
            while (last && !bits[last - 1]) --last;
            limit = last ? (last - 1) * uint64_t{64} + std::bit_width(bits[last - 1]) : 0;
        }
        void Sort(const SparseSet& sparse) {
            data.assign(sparse.begin(), sparse.end());
            std::sort(data.begin(), data.end());
            limit = data.size();
        }
        const std::pmr::vector<uint64_t>* borrowed = nullptr;
        std::pmr::vector<uint64_t> data;
        uint64_t position = 0;
        uint64_t limit = 0;
        bool dense;
    };

private:
    void ReleaseSparse() {
        SparseSet empty(sparse.get_allocator());
        sparse.swap(empty);
    }

    void MakeDense() {
        bits.resize(words, 0);
        for (auto index : sparse) bits[index / 64] |= uint64_t{1} << (index % 64);
        ReleaseSparse();
    }
    const uint64_t words;
    std::mutex merge_lock;
    SparseSet sparse;
    std::pmr::vector<uint64_t> bits;
};

// Chunk-local IDs preserve CSR order without a global VID sort.
class ChunkFrontier {
public:
    explicit ChunkFrontier(uint64_t chunk_size, std::pmr::memory_resource* memory = std::pmr::get_default_resource(),
                           std::optional<uint64_t> domain = std::nullopt)
        : chunk_size(chunk_size), memory(memory), domain(domain), chunks(memory) {}

    ChunkFrontier(const ChunkFrontier&) = delete;
    ChunkFrontier& operator=(const ChunkFrontier&) = delete;
    ChunkFrontier(ChunkFrontier&&) = delete;
    ChunkFrontier& operator=(ChunkFrontier&&) = delete;

    bool Empty() const { return chunks.empty(); }

    bool Contains(int64_t vid) const {
        const auto id = static_cast<uint64_t>(vid);
        if (domain && id >= *domain) return false;
        const auto it = chunks.find(id / chunk_size);
        return it != chunks.end() && it->second.Contains(id % chunk_size);
    }

    class Inserter {
    public:
        explicit Inserter(ChunkFrontier& frontier) : frontier(frontier) {}
        bool Insert(int64_t vid) {
            const auto id = static_cast<uint64_t>(vid);
            if (frontier.domain && id >= *frontier.domain) return false;
            const auto chunk = id / frontier.chunk_size;
            if (!last || chunk != last_chunk) {
                const auto width = frontier.domain
                                       ? std::min(frontier.chunk_size, *frontier.domain - chunk * frontier.chunk_size)
                                       : frontier.chunk_size;
                last = &frontier.chunks.try_emplace(chunk, width, frontier.memory).first->second;
                last_chunk = chunk;
            }
            last->Insert(id % frontier.chunk_size);
            return true;
        }

    private:
        ChunkFrontier& frontier;
        ChunkVertices* last = nullptr;
        uint64_t last_chunk = 0;
    };

    class Membership {
    public:
        explicit Membership(const ChunkFrontier& frontier) : frontier(frontier) {}
        bool Contains(int64_t vid) {
            const auto id = static_cast<uint64_t>(vid);
            if (frontier.domain && id >= *frontier.domain) return false;
            const auto chunk = id / frontier.chunk_size;
            if (!initialized || chunk != last_chunk) {
                const auto it = frontier.chunks.find(chunk);
                last = it == frontier.chunks.end() ? nullptr : &it->second;
                last_chunk = chunk;
                initialized = true;
            }
            return last && last->Contains(id % frontier.chunk_size);
        }

    private:
        const ChunkFrontier& frontier;
        const ChunkVertices* last = nullptr;
        uint64_t last_chunk = 0;
        bool initialized = false;
    };

    template <class Check>
    void Merge(ChunkFrontier&& other, Check check) {
        // Only Merge may run concurrently on the destination. Source frontiers
        // are exclusive to their worker. Moving map nodes preserves references;
        // no reader or eraser may access the destination until the phase barrier.
        check();
        {
            std::lock_guard<std::mutex> guard(merge_lock);
            chunks.merge(other.chunks);
        }
        while (!other.chunks.empty()) {
            check();
            const auto it = other.chunks.begin();
            ChunkVertices* target;
            {
                std::lock_guard<std::mutex> guard(merge_lock);
                target = &chunks.at(it->first);
            }
            // Overlapping destination chunks serialize, disjoint chunks merge
            // in parallel without holding the map or hop phase lock.
            target->Merge(std::move(it->second));
            other.chunks.erase(it);
        }
        check();
    }

    template <class Check>
    void Exclude(const ChunkFrontier& other, Check check) {
        check();
        for (const auto& [chunk, vertices] : other.chunks) {
            check();
            const auto it = chunks.find(chunk);
            if (it != chunks.end() && !it->second.Exclude(vertices)) chunks.erase(it);
        }
    }

    // Only immutable, domain-bounded roots use this query. No per-Insert count
    // maintenance is needed in the hot frontier accumulation path.
    template <class Check>
    bool CoversDomain(Check check) const {
        if (!domain) return false;
        uint64_t count = 0;
        for (const auto& entry : chunks) {
            check();
            const auto& vertices = entry.second;
            if (vertices.bits.empty()) {
                count += vertices.sparse.size();
            } else {
                for (auto word : vertices.bits) count += std::popcount(word);
            }
        }
        return count == *domain;
    }

    // Count only stored members in the requested bounded domain. Dense
    // chunks use word-level population counts; sparse chunks visit stored
    // keys once, not every possible VID. Roots/exclusions are immutable here.
    template <class Check>
    uint64_t CountInRanges(std::span<const RowRange> ranges, int64_t bound, Check check) const {
        if (ranges.empty() || bound <= 0) return 0;
        uint64_t count = 0;
        const auto limit = static_cast<uint64_t>(bound);
        for (const auto& [chunk, vertices] : chunks) {
            check();
            if (chunk > (limit - 1) / chunk_size) break;
            const auto base = chunk * chunk_size;
            const auto end = base + std::min(chunk_size, limit - base);
            const auto first = std::upper_bound(ranges.begin(), ranges.end(), static_cast<int64_t>(base),
                                                [](int64_t vid, const RowRange& range) { return vid < range.second; });
            if (first == ranges.end()) break;
            if (static_cast<uint64_t>(first->first) >= end) continue;
            if (vertices.bits.empty()) {
                if (first->first <= static_cast<int64_t>(base) && first->second >= static_cast<int64_t>(end) &&
                    (end - base == chunk_size || (domain && *domain <= limit))) {
                    count += vertices.sparse.size();
                    continue;
                }
                for (auto index : vertices.sparse) {
                    check();
                    const auto vid = base + index;
                    if (vid >= end) continue;
                    const auto range = std::upper_bound(first, ranges.end(), static_cast<int64_t>(vid),
                                                        [](int64_t id, const RowRange& r) { return id < r.second; });
                    count += range != ranges.end() && range->first <= static_cast<int64_t>(vid);
                }
            } else {
                for (auto it = first; it != ranges.end() && static_cast<uint64_t>(it->first) < end; ++it) {
                    const auto lo = std::max(base, static_cast<uint64_t>(it->first)) - base;
                    const auto hi = std::min(end, static_cast<uint64_t>(it->second)) - base;
                    for (auto word = lo / 64; word <= (hi - 1) / 64; ++word) {
                        check();
                        const auto low = word == lo / 64 ? (~uint64_t{0} << (lo % 64)) : ~uint64_t{0};
                        const auto high =
                            word == (hi - 1) / 64 && hi % 64 ? ((uint64_t{1} << (hi % 64)) - 1) : ~uint64_t{0};
                        count += std::popcount(vertices.bits[word] & low & high);
                    }
                }
            }
        }
        return count;
    }

    size_t ChunkCount() const { return chunks.size(); }

    // Only the queue's reservation lock advances this cursor. Roots remain immutable until the barrier.
    class Reader {
    public:
        explicit Reader(const ChunkFrontier& frontier) : next(frontier.chunks.begin()) {}
        std::pair<uint64_t, const ChunkVertices*> Next() {
            const auto it = next++;
            return {it->first, &it->second};
        }

    private:
        std::pmr::map<uint64_t, ChunkVertices>::const_iterator next;
    };

    std::pair<uint64_t, ChunkVertices> TakeFirst() {
        auto node = chunks.extract(chunks.begin());
        return {node.key(), std::move(node.mapped())};
    }

private:
    const uint64_t chunk_size;
    std::pmr::memory_resource* const memory;
    const std::optional<uint64_t> domain;
    std::mutex merge_lock;
    std::pmr::map<uint64_t, ChunkVertices> chunks;
};

}  // namespace duckdb::graphar_scan
