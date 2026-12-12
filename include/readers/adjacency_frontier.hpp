#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>
#include <map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace duckdb::graphar_scan {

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

    template <class Emit, class Check>
    void ForEachRange(Emit emit, Check check) const {
        uint64_t begin = 0, end = 0;
        auto append = [&](uint64_t lo, uint64_t hi) {
            if (begin != end && end != lo) {
                emit(begin, end);
                begin = lo;
            } else if (begin == end) {
                begin = lo;
            }
            end = hi;
        };
        if (bits.empty()) {
            std::vector<uint64_t> sorted(sparse.begin(), sparse.end());
            std::sort(sorted.begin(), sorted.end());
            for (auto index : sorted) {
                check();
                append(index, index + 1);
            }
        } else {
            for (size_t i = 0; i < bits.size(); ++i) {
                check();
                auto word = bits[i];
                while (word) {
                    const auto first = std::countr_zero(word);
                    const auto length = std::countr_one(word >> first);
                    const auto base = static_cast<uint64_t>(i) * 64;
                    append(base + first, base + first + length);
                    const auto next = first + length;
                    word = next == 64 ? 0 : (word & (~uint64_t{0} << next));
                }
            }
        }
        if (begin != end) emit(begin, end);
    }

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

    template <class Emit>
    void ForEachChunk(Emit emit) const {
        for (const auto& [chunk, vertices] : chunks) emit(chunk, vertices);
    }

    // No Inserter or Membership may outlive a consumed entry.
    template <class Emit>
    void ConsumeChunks(Emit emit) {
        while (!chunks.empty()) {
            const auto it = chunks.begin();
            emit(it->first, std::as_const(it->second));
            chunks.erase(it);
        }
    }

private:
    uint64_t chunk_size;
    std::map<uint64_t, ChunkVertices> chunks;
};

}  // namespace duckdb::graphar_scan
