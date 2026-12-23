#pragma once

#include "readers/sparse_growth.hpp"

#include <boost/unordered/unordered_flat_map.hpp>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory_resource>
#include <utility>
#include <vector>

namespace duckdb::graphar_scan {

// A parent is also the visited marker. Allocate only touched vertex chunks.
// Promote at a sparse growth boundary when dense storage costs no more than
// the current slots and the minimum slots required by the next insertion.
class AdjacencyParents {
    using Id = int64_t;
    using Sparse = boost::unordered_flat_map<Id, Id, boost::hash<Id>, std::equal_to<Id>,
                                             std::pmr::polymorphic_allocator<std::pair<const Id, Id>>>;
    struct Chunk {
        Chunk(Id count, Id chunk_size, Id chunk, std::pmr::memory_resource* memory)
            : width(std::min(chunk_size, count - chunk * chunk_size)), sparse(memory), dense(memory) {}
        Chunk(Chunk&&) = default;

        Id Find(Id local) const {
            if (!dense.empty()) return dense[local];
            const auto it = sparse.find(local);
            return it == sparse.end() ? missing : it->second;
        }

        bool Insert(Id local, Id parent) {
            if (!dense.empty()) {
                auto& slot = dense[local];
                if (slot != missing) return false;
                slot = parent;
                return true;
            }
            constexpr auto slots_per_parent = sizeof(Sparse::value_type) / sizeof(Id);
            const auto threshold = static_cast<uint64_t>(width) / slots_per_parent +
                                   (static_cast<uint64_t>(width) % slots_per_parent != 0);
            if (PromoteBeforeGrowth(sparse, sparse.size() + 1, threshold)) {
                if (sparse.contains(local)) return false;
                dense.resize(width, missing);
                for (const auto& [id, value] : sparse) dense[id] = value;
                dense[local] = parent;
                Sparse empty(sparse.get_allocator());
                sparse.swap(empty);
                return true;
            }
            return sparse.try_emplace(local, parent).second;
        }

        Id width;
        Sparse sparse;
        std::pmr::vector<Id> dense;
    };

public:
    static constexpr Id missing = -1;

    AdjacencyParents(Id count, Id chunk_size, std::pmr::memory_resource* memory)
        : count(count), chunk_size(chunk_size), chunks(memory) {}

    Id Find(Id id) const {
        if (id < 0 || id >= count) return missing;
        const auto it = chunks.find(id / chunk_size);
        return it == chunks.end() ? missing : it->second.Find(id % chunk_size);
    }

    [[nodiscard]] bool Insert(Id id, Id parent) {
        if (id < 0 || id >= count) return false;
        const auto chunk = id / chunk_size;
        auto& state =
            chunks.try_emplace(chunk, count, chunk_size, chunk, chunks.get_allocator().resource()).first->second;
        return state.Insert(id % chunk_size, parent);
    }

private:
    Id count;
    Id chunk_size;
    boost::unordered_flat_map<Id, Chunk, boost::hash<Id>, std::equal_to<Id>,
                              std::pmr::polymorphic_allocator<std::pair<const Id, Chunk>>>
        chunks;
};

}  // namespace duckdb::graphar_scan
