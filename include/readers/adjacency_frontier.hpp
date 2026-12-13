#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <unordered_set>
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

// Promote when the bitmap payload is no larger than the sparse ID payload.
class ChunkVertices {
public:
    explicit ChunkVertices(uint64_t width) : words(width / 64 + (width % 64 != 0)) {}

    void Insert(uint64_t index) {
        if (!bits.empty()) {
            bits[index / 64] |= uint64_t{1} << (index % 64);
            return;
        }
        if (sparse.insert(index).second && sparse.size() >= words) {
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
        if (other.bits.empty()) {
            if (bits.empty()) {
                sparse.merge(other.sparse);
                if (sparse.size() >= words) MakeDense();
            } else {
                for (auto index : other.sparse) Insert(index);
            }
        } else if (bits.empty()) {
            bits = std::move(other.bits);
            for (auto index : sparse) Insert(index);
            std::unordered_set<uint64_t>().swap(sparse);
        } else {
            for (size_t i = 0; i < bits.size(); ++i) bits[i] |= other.bits[i];
        }
    }

    // A dense cursor borrows immutable root bits, or takes ownership of a consumed frontier chunk.
    // Sparse chunks need a local sort, but never a materialized vector of CSR ranges.
    class RangeCursor {
    public:
        using Range = std::pair<uint64_t, uint64_t>;

        explicit RangeCursor(const ChunkVertices& vertices) : dense(!vertices.bits.empty()) {
            if (dense)
                borrowed = &vertices.bits;
            else
                Sort(vertices.sparse);
        }
        explicit RangeCursor(ChunkVertices&& vertices) : dense(!vertices.bits.empty()) {
            if (dense)
                data = std::move(vertices.bits);
            else
                Sort(vertices.sparse);
        }

        template <class Check>
        std::optional<Range> Next(Check check) {
            if (!dense) {
                if (position == data.size()) return std::nullopt;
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
            while (word_index < bits.size()) {
                check();
                const auto word = bits[word_index] & (~uint64_t{0} << shift);
                if (word) {
                    const auto first = std::countr_zero(word);
                    const auto length = std::countr_one(word >> first);
                    const auto begin = word_index * 64 + first;
                    position = begin + length;
                    // A consecutive run may cross arbitrarily many complete words.
                    while (position % 64 == 0 && position / 64 < bits.size()) {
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
            position = word_index * 64;
            return std::nullopt;
        }

    private:
        void Sort(const std::unordered_set<uint64_t>& sparse) {
            data.assign(sparse.begin(), sparse.end());
            std::sort(data.begin(), data.end());
        }
        const std::vector<uint64_t>* borrowed = nullptr;
        std::vector<uint64_t> data;
        uint64_t position = 0;
        bool dense;
    };

private:
    void MakeDense() {
        bits.resize(words, 0);
        for (auto index : sparse) bits[index / 64] |= uint64_t{1} << (index % 64);
        std::unordered_set<uint64_t>().swap(sparse);
    }
    uint64_t words;
    std::unordered_set<uint64_t> sparse;
    std::vector<uint64_t> bits;
};

// Chunk-local IDs preserve CSR order without a global VID sort.
class ChunkFrontier {
public:
    explicit ChunkFrontier(uint64_t chunk_size) : chunk_size(chunk_size) {}

    bool Empty() const { return chunks.empty(); }

    void Insert(int64_t vid) {
        const auto id = static_cast<uint64_t>(vid);
        const auto chunk = id / chunk_size;
        auto it = chunks.try_emplace(chunk, chunk_size).first;
        it->second.Insert(id % chunk_size);
    }

    bool Contains(int64_t vid) const {
        const auto id = static_cast<uint64_t>(vid);
        const auto it = chunks.find(id / chunk_size);
        return it != chunks.end() && it->second.Contains(id % chunk_size);
    }

    class Inserter {
    public:
        explicit Inserter(ChunkFrontier& frontier) : frontier(frontier) {}
        void Insert(int64_t vid) {
            const auto id = static_cast<uint64_t>(vid);
            const auto chunk = id / frontier.chunk_size;
            if (!last || chunk != last_chunk) {
                last = &frontier.chunks.try_emplace(chunk, frontier.chunk_size).first->second;
                last_chunk = chunk;
            }
            last->Insert(id % frontier.chunk_size);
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

    void Merge(ChunkFrontier&& other) {
        chunks.merge(other.chunks);
        for (auto& [chunk, vertices] : other.chunks) {
            chunks.at(chunk).Merge(std::move(vertices));
        }
        other.chunks.clear();
    }

    void Exclude(const ChunkFrontier& other) {
        if (this == &other) {
            chunks.clear();
            return;
        }
        for (const auto& [chunk, vertices] : other.chunks) {
            const auto it = chunks.find(chunk);
            if (it != chunks.end() && !it->second.Exclude(vertices)) chunks.erase(it);
        }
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
        std::map<uint64_t, ChunkVertices>::const_iterator next;
    };

    std::pair<uint64_t, ChunkVertices> TakeFirst() {
        auto node = chunks.extract(chunks.begin());
        return {node.key(), std::move(node.mapped())};
    }

private:
    uint64_t chunk_size;
    std::map<uint64_t, ChunkVertices> chunks;
};

}  // namespace duckdb::graphar_scan
