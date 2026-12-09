#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>
#include <map>
#include <unordered_set>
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

    void Erase(uint64_t index) {
        if (bits.empty()) {
            sparse.erase(index);
        } else {
            bits[index / 64] &= ~(uint64_t{1} << (index % 64));
        }
    }

    void Merge(ChunkVertices&& other) {
        if (other.bits.empty()) {
            if (bits.empty()) {
                sparse.merge(other.sparse);
                if (sparse.size() >= words) MakeDense();
            } else {
                for (auto index : other.sparse) Insert(index);
            }
        } else {
            if (bits.empty()) MakeDense();
            for (size_t i = 0; i < bits.size(); ++i) bits[i] |= other.bits[i];
        }
    }

    template <class Emit>
    void ForEach(Emit emit) const {
        if (bits.empty()) {
            std::vector<uint64_t> sorted(sparse.begin(), sparse.end());
            std::sort(sorted.begin(), sorted.end());
            for (auto index : sorted) emit(index);
        } else {
            for (size_t i = 0; i < bits.size(); ++i) {
                auto word = bits[i];
                while (word) {
                    emit(static_cast<uint64_t>(i) * 64 + std::countr_zero(word));
                    word &= word - 1;
                }
            }
        }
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

    void Insert(int64_t vid) {
        const auto id = static_cast<uint64_t>(vid);
        const auto chunk = id / chunk_size;
        auto it = chunks.try_emplace(chunk, chunk_size).first;
        it->second.Insert(id % chunk_size);
    }

    void Merge(ChunkFrontier&& other) {
        chunks.merge(other.chunks);
        for (auto& [chunk, vertices] : other.chunks) {
            chunks.at(chunk).Merge(std::move(vertices));
        }
        other.chunks.clear();
    }

    void Exclude(const ChunkFrontier& other) {
        for (const auto& [chunk, vertices] : other.chunks) {
            const auto it = chunks.find(chunk);
            if (it != chunks.end()) vertices.ForEach([&](uint64_t index) { it->second.Erase(index); });
        }
    }

    template <class Emit>
    void ForEach(Emit emit) const {
        for (const auto& [chunk, vertices] : chunks) {
            vertices.ForEach([&](uint64_t index) { emit(static_cast<int64_t>(chunk * chunk_size + index)); });
        }
    }

private:
    uint64_t chunk_size;
    std::map<uint64_t, ChunkVertices> chunks;
};

}  // namespace duckdb::graphar_scan
