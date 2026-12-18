#pragma once

#include <atomic>
#include <cstddef>
#include <memory_resource>

// Standalone resource for allocation tracking.
class TrackingMemory final : public std::pmr::memory_resource {
public:
    std::atomic<size_t> live{0};
    std::atomic<size_t> allocations{0};

private:
    void* do_allocate(size_t bytes, size_t alignment) override {
        auto* result = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        live += bytes;
        ++allocations;
        return result;
    }
    void do_deallocate(void* pointer, size_t bytes, size_t alignment) override {
        live -= bytes;
        std::pmr::new_delete_resource()->deallocate(pointer, bytes, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};
