#include "os_affinity.hpp"

#include <cassert>
#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

int main() {
#if defined(__linux__)
    cpu_set_t available;
    CPU_ZERO(&available);
    assert(pthread_getaffinity_np(pthread_self(), sizeof(available), &available) == 0);
    int selected = -1;
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(cpu, &available)) { selected = cpu; break; }
    }
    assert(selected >= 0);
    assert(md::platform::apply_current_thread_cpu_affinity(selected) == 0);
    cpu_set_t applied;
    CPU_ZERO(&applied);
    assert(pthread_getaffinity_np(pthread_self(), sizeof(applied), &applied) == 0);
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        assert(CPU_ISSET(cpu, &applied) == (cpu == selected));
    }
#endif
}
