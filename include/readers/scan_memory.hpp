#pragma once

#include <duckdb/common/allocator.hpp>

#include <cstddef>
#include <memory_resource>
#include <new>

namespace duckdb::graphar_scan {

// Adapter only: DuckDB owns accounting, eviction and allocation failure. No private budget
// or reservation is maintained. The allocator must outlive the resource and its containers.
// These allocations are not spillable themselves.
class ScanMemoryResource final : public std::pmr::memory_resource {
public:
    explicit ScanMemoryResource(Allocator& allocator) : allocator(allocator) {}
    explicit ScanMemoryResource(ClientContext& context) : ScanMemoryResource(BufferAllocator::Get(context)) {}

private:
    void* do_allocate(size_t bytes, size_t alignment) override {
        if (alignment > alignof(std::max_align_t)) throw std::bad_alloc();
        return allocator.AllocateData(bytes ? bytes : 1);
    }
    void do_deallocate(void* pointer, size_t bytes, size_t) override {
        allocator.FreeData(static_cast<data_ptr_t>(pointer), bytes ? bytes : 1);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }

    Allocator& allocator;
};

}  // namespace duckdb::graphar_scan
