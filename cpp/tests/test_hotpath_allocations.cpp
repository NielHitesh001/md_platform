#include "marketdata_hotpath.hpp"

#include <atomic>
#include <cassert>
#include <cstdlib>
#include <new>

namespace {
std::atomic<unsigned long long> new_calls{0};
std::atomic<unsigned long long> malloc_calls{0};
std::atomic<unsigned long long> calloc_calls{0};
std::atomic<unsigned long long> realloc_calls{0};
std::atomic<unsigned long long> free_calls{0};
std::atomic<bool> count_c_calls{false};
}

#if defined(MD_ALLOCATOR_WRAPPED)
extern "C" void* __real_malloc(std::size_t);
extern "C" void* __real_calloc(std::size_t, std::size_t);
extern "C" void* __real_realloc(void*, std::size_t);
extern "C" void __real_free(void*);

extern "C" void* __wrap_malloc(std::size_t size) {
    if (count_c_calls.load(std::memory_order_relaxed)) {
        malloc_calls.fetch_add(1, std::memory_order_relaxed);
    }
    return __real_malloc(size);
}
extern "C" void* __wrap_calloc(std::size_t count, std::size_t size) {
    if (count_c_calls.load(std::memory_order_relaxed)) {
        calloc_calls.fetch_add(1, std::memory_order_relaxed);
    }
    return __real_calloc(count, size);
}
extern "C" void* __wrap_realloc(void* ptr, std::size_t size) {
    if (count_c_calls.load(std::memory_order_relaxed)) {
        realloc_calls.fetch_add(1, std::memory_order_relaxed);
    }
    return __real_realloc(ptr, size);
}
extern "C" void __wrap_free(void* ptr) {
    if (count_c_calls.load(std::memory_order_relaxed)) {
        free_calls.fetch_add(1, std::memory_order_relaxed);
    }
    __real_free(ptr);
}
#endif

void* operator new(std::size_t size) {
    new_calls.fetch_add(1, std::memory_order_relaxed);
    if (void* p = std::malloc(size)) return p;
    throw std::bad_alloc{};
}
void* operator new[](std::size_t size) {
    new_calls.fetch_add(1, std::memory_order_relaxed);
    if (void* p = std::malloc(size)) return p;
    throw std::bad_alloc{};
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
void* operator new(std::size_t size, std::align_val_t alignment) {
    new_calls.fetch_add(1, std::memory_order_relaxed);
    void* p = nullptr;
    if (posix_memalign(&p, static_cast<std::size_t>(alignment), size) == 0) return p;
    throw std::bad_alloc{};
}
void* operator new[](std::size_t size, std::align_val_t alignment) {
    return ::operator new(size, alignment);
}
void operator delete(void* p, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void* p, std::align_val_t) noexcept { std::free(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t, std::align_val_t) noexcept { std::free(p); }

int main() {
    using namespace md::hotpath;
    SpscRingBuffer<CanonicalEnvelope, 64> dist0, arch0, dist1, arch1;
    TickerPlantPartition<64, 128> partition0(0, dist0, arch0);
    TickerPlantPartition<64, 128> partition1(1, dist1, arch1);
    CanonicalEnvelope output{};

    const auto id_for_partition = [](std::size_t partition) {
        for (std::uint64_t id = 1; id < 10'000; ++id) {
            if (route_partition(id, 2) == partition) return id;
        }
        return std::uint64_t{0};
    };
    const std::uint64_t id0 = id_for_partition(0);
    const std::uint64_t id1 = id_for_partition(1);
    assert(id0 != 0 && id1 != 0);

    const auto process_one = [&](std::uint64_t id, std::uint64_t seq) {
        CanonicalEnvelope env{};
        env.header.instrument_id = id;
        env.header.venue_seq = seq;
        env.header.ingest_ts_ns = seq;
        env.set_payload(EquityL3Payload{.order_id = seq, .price_ns = 100, .size = 5});
        auto& partition = route_partition(id, 2) == 0 ? partition0 : partition1;
        assert(partition.process(env, seq));
        auto& dist = route_partition(id, 2) == 0 ? dist0 : dist1;
        auto& arch = route_partition(id, 2) == 0 ? arch0 : arch1;
        assert(dist.try_pop(output));
        assert(arch.try_pop(output));
    };

    for (std::uint64_t n = 1; n <= 4; ++n) {
        process_one(id0, n);
        process_one(id1, n);
    }

    const auto new_before = new_calls.load(std::memory_order_relaxed);
    const auto malloc_before = malloc_calls.load(std::memory_order_relaxed);
    const auto calloc_before = calloc_calls.load(std::memory_order_relaxed);
    const auto realloc_before = realloc_calls.load(std::memory_order_relaxed);
    const auto free_before = free_calls.load(std::memory_order_relaxed);
    count_c_calls.store(true, std::memory_order_relaxed);
    for (std::uint64_t n = 5; n < 1005; ++n) {
        process_one(id0, n);
        process_one(id1, n);
    }
    count_c_calls.store(false, std::memory_order_relaxed);
    assert(new_calls.load(std::memory_order_relaxed) == new_before);
#if defined(MD_ALLOCATOR_WRAPPED)
    assert(malloc_calls.load(std::memory_order_relaxed) == malloc_before);
    assert(calloc_calls.load(std::memory_order_relaxed) == calloc_before);
    assert(realloc_calls.load(std::memory_order_relaxed) == realloc_before);
    assert(free_calls.load(std::memory_order_relaxed) == free_before);
#else
    (void)malloc_before;
    (void)calloc_before;
    (void)realloc_before;
    (void)free_before;
#endif
}
