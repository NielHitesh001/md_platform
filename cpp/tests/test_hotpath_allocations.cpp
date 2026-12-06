#include "marketdata_hotpath.hpp"

#include <atomic>
#include <cassert>
#include <cstdlib>
#include <new>

namespace {
std::atomic<unsigned long long> allocations{0};
}

void* operator new(std::size_t size) {
    allocations.fetch_add(1, std::memory_order_relaxed);
    if (void* p = std::malloc(size)) return p;
    throw std::bad_alloc{};
}
void* operator new[](std::size_t size) {
    allocations.fetch_add(1, std::memory_order_relaxed);
    if (void* p = std::malloc(size)) return p;
    throw std::bad_alloc{};
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
void* operator new(std::size_t size, std::align_val_t alignment) {
    allocations.fetch_add(1, std::memory_order_relaxed);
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
    SpscRingBuffer<CanonicalEnvelope, 64> ring;
    SpscRingBuffer<CanonicalEnvelope, 64> archive;
    TickerPlantPartition<64, 128> partition(0, ring, archive);
    CanonicalEnvelope input{};
    input.header.instrument_id = 42;
    input.header.venue_seq = 1;
    input.header.ingest_ts_ns = 1;
    input.set_payload(EquityL3Payload{.order_id = 1, .price_ns = 100, .size = 5});
    CanonicalEnvelope output{};
    for (std::uint64_t n = 0; n < 4; ++n) {
        (void)partition.process(input, n + 1);
        assert(ring.try_pop(output));
        assert(archive.try_pop(output));
    }
    const auto before = allocations.load(std::memory_order_relaxed);
    for (std::uint64_t n = 0; n < 1000; ++n) {
        CanonicalEnvelope env{};
        env.header.instrument_id = 42;
        env.header.venue_seq = n + 5;
        env.header.ingest_ts_ns = n + 5;
        env.set_payload(EquityL3Payload{.order_id = n, .price_ns = 100, .size = 5});
        assert(partition.process(env, n + 5));
        assert(ring.try_pop(output));
        assert(archive.try_pop(output));
    }
    assert(allocations.load(std::memory_order_relaxed) == before);
}
