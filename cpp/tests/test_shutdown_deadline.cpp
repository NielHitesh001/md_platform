#include "shutdown_deadline.hpp"

#include <cassert>
#include <array>
#include <chrono>
#include <cstring>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

int main() {
    int output_pipe[2]{};
    assert(pipe(output_pipe) == 0);
    const pid_t child = fork();
    assert(child >= 0);
    if (child == 0) {
        close(output_pipe[0]);
        assert(dup2(output_pipe[1], STDERR_FILENO) == STDERR_FILENO);
        close(output_pipe[1]);
        md::runtime::ShutdownDeadline deadline(std::chrono::milliseconds(150));
        deadline.arm();
        for (;;) std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    close(output_pipe[1]);
    const auto start = std::chrono::steady_clock::now();
    int status = 0;
    assert(waitpid(child, &status, 0) == child);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    assert(WIFEXITED(status));
    assert(WEXITSTATUS(status) == md::runtime::kShutdownTimeoutExitCode);
    assert(elapsed >= std::chrono::milliseconds(100));
    assert(elapsed < std::chrono::seconds(2));
    std::array<char, 256> output{};
    const auto bytes = read(output_pipe[0], output.data(), output.size() - 1);
    close(output_pipe[0]);
    assert(bytes > 0);
    assert(std::strstr(output.data(), "queued/unflushed data may be lost") != nullptr);
}
