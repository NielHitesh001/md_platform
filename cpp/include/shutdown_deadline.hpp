#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <thread>

namespace md::runtime {

// Process-level bound for shutdown code that may block inside external I/O.
// On expiry this process exits immediately with kShutdownTimeoutExitCode.
inline constexpr int kShutdownTimeoutExitCode = 6;

class ShutdownDeadline final {
public:
    explicit ShutdownDeadline(std::chrono::milliseconds timeout)
        : watchdog_([this, timeout] {
              std::unique_lock lock(mutex_);
              cv_.wait(lock, [this] { return armed_ || finished_; });
              if (finished_) return;
              if (!cv_.wait_for(lock, timeout, [this] { return finished_; })) {
                  std::fputs(
                      "[ERROR] shutdown deadline exceeded; queued/unflushed data may be lost\n",
                      stderr);
                  std::fflush(stderr);
                  std::_Exit(kShutdownTimeoutExitCode);
              }
          }) {}

    ShutdownDeadline(const ShutdownDeadline&) = delete;
    ShutdownDeadline& operator=(const ShutdownDeadline&) = delete;

    ~ShutdownDeadline() { finish(); }

    void arm() noexcept {
        {
            std::lock_guard lock(mutex_);
            armed_ = true;
        }
        cv_.notify_one();
    }

    void finish() noexcept {
        {
            std::lock_guard lock(mutex_);
            finished_ = true;
        }
        cv_.notify_one();
        if (watchdog_.joinable()) watchdog_.join();
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool finished_{false};
    bool armed_{false};
    std::thread watchdog_;
};

}  // namespace md::runtime
