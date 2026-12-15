#pragma once

#include "distribution_transport.hpp"
#include "platform_version.hpp"

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <new>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

namespace md::dist {

namespace detail {
[[nodiscard]] constexpr bool shared_region_size_is_valid(
    std::uint64_t actual_bytes, std::uint64_t required_bytes) noexcept {
    return actual_bytes >= required_bytes;
}
}  // namespace detail

// POSIX shared-memory backing for the frozen ShmRingTransport<RingCap>.
// Supports both named shm_open() regions and MAP_SHARED|MAP_ANONYMOUS regions for fork().
template <std::size_t RingCap>
class PosixShmRing {
public:
    static constexpr std::uint64_t kMagic = 0x4D4453484D52494EULL;  // "MDSHMRIN"

    struct alignas(64) SharedRegion {
        std::uint64_t magic{0};
        std::uint32_t wire_version{0};
        std::uint32_t ring_capacity{0};
        std::atomic<std::uint64_t> producer_seq{0};
        md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap> ring{};
    };

    PosixShmRing() noexcept = default;
    ~PosixShmRing() { close_mapping(); }

    PosixShmRing(const PosixShmRing&) = delete;
    PosixShmRing& operator=(const PosixShmRing&) = delete;

    // Creates an anonymous MAP_SHARED region suitable for fork() across parent/child processes.
    [[nodiscard]] bool create_anonymous_shared() noexcept {
        close_mapping();
        void* mem = ::mmap(
            nullptr, sizeof(SharedRegion), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
        if (mem == MAP_FAILED) return false;
        region_ = new (mem) SharedRegion{};
        region_->magic = kMagic;
        region_->wire_version = md::version::kCanonicalWireVersion;
        region_->ring_capacity = static_cast<std::uint32_t>(RingCap);
        owned_fd_ = -1;
        return true;
    }

    // Creates or opens a named POSIX shm_open() region for independent processes.
    [[nodiscard]] bool open_named(const char* name, bool create) noexcept {
        close_mapping();
        if (name == nullptr) return false;
        const int oflag = create ? (O_CREAT | O_EXCL | O_RDWR) : O_RDWR;
        const int fd = ::shm_open(name, oflag, 0600);
        if (fd < 0) return false;
        if (create && ::ftruncate(fd, static_cast<off_t>(sizeof(SharedRegion))) < 0) {
            ::close(fd);
            (void)::shm_unlink(name);
            return false;
        }
        struct stat st{};
        if (::fstat(fd, &st) < 0 ||
            !detail::shared_region_size_is_valid(
                static_cast<std::uint64_t>(st.st_size), sizeof(SharedRegion))) {
            ::close(fd);
            if (create) (void)::shm_unlink(name);
            return false;
        }
        void* mem = ::mmap(nullptr, sizeof(SharedRegion), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (mem == MAP_FAILED) {
            ::close(fd);
            if (create) (void)::shm_unlink(name);
            return false;
        }
        owned_fd_ = fd;
        if (create) {
            region_ = new (mem) SharedRegion{};
            region_->magic = kMagic;
            region_->wire_version = md::version::kCanonicalWireVersion;
            region_->ring_capacity = static_cast<std::uint32_t>(RingCap);
        } else {
            region_ = static_cast<SharedRegion*>(mem);
            if (region_->magic != kMagic ||
                region_->wire_version != md::version::kCanonicalWireVersion ||
                region_->ring_capacity != RingCap) {
                close_mapping();
                return false;
            }
        }
        return true;
    }

    void close_mapping() noexcept {
        if (region_ != nullptr) {
            ::munmap(region_, sizeof(SharedRegion));
            region_ = nullptr;
        }
        if (owned_fd_ >= 0) {
            ::close(owned_fd_);
            owned_fd_ = -1;
        }
    }

    [[nodiscard]] bool valid() const noexcept { return region_ != nullptr; }
    [[nodiscard]] md::hotpath::SpscRingBuffer<md::hotpath::CanonicalEnvelope, RingCap>& ring()
        noexcept {
        return region_->ring;
    }

private:
    SharedRegion* region_{nullptr};
    int owned_fd_{-1};
};

// POSIX stream-socket implementation of the frozen IWireSender interface.
// Intended for cross-process / cross-host RemoteFrameTransport outside the hot path.
class PosixSocketWireSender final : public IWireSender {
public:
    explicit PosixSocketWireSender(int fd = -1) noexcept : fd_(fd) {
#ifdef SO_NOSIGPIPE
        if (fd_ >= 0) {
            int on = 1;
            (void)::setsockopt(fd_, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
        }
#endif
    }

    [[nodiscard]] bool is_connected() const noexcept override { return fd_ >= 0; }

    void set_disconnected() noexcept {
        fd_ = -1;
        clear_partial_frame();
    }

    [[nodiscard]] PublishStatus send_frame(const std::byte* data,
                                           std::size_t size_bytes) noexcept override {
        if (fd_ < 0) return PublishStatus::Disconnected;
        if (partial_offset_ == 0) {
            partial_data_ = data;
            partial_size_ = size_bytes;
        } else if (partial_data_ != data || partial_size_ != size_bytes) {
            return PublishStatus::Backpressure;
        }
        while (partial_offset_ < size_bytes) {
            int flags = 0;
#ifdef MSG_NOSIGNAL
            flags |= MSG_NOSIGNAL;
#endif
            const ssize_t n = ::send(fd_, data + partial_offset_, size_bytes - partial_offset_, flags);
            if (n > 0) {
                partial_offset_ += static_cast<std::size_t>(n);
                continue;
            }
            if (n < 0 && errno == EINTR) continue;
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                return PublishStatus::Backpressure;
            }
            fd_ = -1;
            clear_partial_frame();
            return PublishStatus::Disconnected;
        }
        clear_partial_frame();
        return PublishStatus::Ok;
    }

private:
    void clear_partial_frame() noexcept {
        partial_data_ = nullptr;
        partial_size_ = 0;
        partial_offset_ = 0;
    }

    int fd_{-1};
    const std::byte* partial_data_{nullptr};
    std::size_t partial_size_{0};
    std::size_t partial_offset_{0};
};

}  // namespace md::dist
