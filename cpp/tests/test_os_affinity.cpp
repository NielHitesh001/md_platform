#include "os_affinity.hpp"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <thread>
#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

int main() {
#if defined(__linux__)
    std::thread pinned_worker([] {
        cpu_set_t available;
        CPU_ZERO(&available);
        assert(pthread_getaffinity_np(pthread_self(), sizeof(available), &available) == 0);
        int selected = -1;
        for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
            if (CPU_ISSET(cpu, &available)) { selected = cpu; break; }
        }
        assert(selected >= 0);
        assert(md::platform::apply_current_thread_cpu_affinity(selected) == 0);
        std::atomic<std::uint64_t> work{0};
        for (std::uint64_t i = 0; i < 1000; ++i) {
            work.fetch_add(i, std::memory_order_relaxed);
        }
        assert(work.load(std::memory_order_relaxed) != 0);
        cpu_set_t applied;
        CPU_ZERO(&applied);
        assert(pthread_getaffinity_np(pthread_self(), sizeof(applied), &applied) == 0);
        for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
            assert(CPU_ISSET(cpu, &applied) == (cpu == selected));
        }
    });
    pinned_worker.join();
#endif
}
