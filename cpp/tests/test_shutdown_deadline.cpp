#include "shutdown_deadline.hpp"

#include <cassert>
#include <chrono>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

int main() {
    const pid_t child = fork();
    assert(child >= 0);
    if (child == 0) {
        md::runtime::ShutdownDeadline deadline(std::chrono::milliseconds(150));
        for (;;) std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    const auto start = std::chrono::steady_clock::now();
    int status = 0;
    assert(waitpid(child, &status, 0) == child);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    assert(WIFEXITED(status));
    assert(WEXITSTATUS(status) == md::runtime::kShutdownTimeoutExitCode);
    assert(elapsed >= std::chrono::milliseconds(100));
    assert(elapsed < std::chrono::seconds(2));
}
