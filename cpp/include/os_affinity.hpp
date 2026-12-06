#pragma once

#include <cerrno>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

namespace md::platform {

inline int apply_current_thread_cpu_affinity(int cpu) noexcept {
#if defined(__linux__)
    if (cpu < 0 || cpu >= CPU_SETSIZE) return EINVAL;
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(cpu, &mask);
    return pthread_setaffinity_np(pthread_self(), sizeof(mask), &mask);
#else
    (void)cpu;
    return ENOTSUP;
#endif
}

}  // namespace md::platform
