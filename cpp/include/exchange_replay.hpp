#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <istream>

namespace md::replay {

enum class ReadStatus : std::uint8_t { Record, End, Malformed };

struct ReplayRecord {
    std::array<std::byte, 2048> packet{};
    std::size_t size{0};
    std::uint64_t timestamp_ns{0};
    bool timestamped{false};
};

// Versioned exchange-neutral capture format: "MDREC1\r\n", then repeated
// uint64 BE timestamp_ns, uint32 BE packet_size, packet bytes. Legacy files
// contain only uint32 BE packet_size + packet bytes and have no source timestamp.
class CaptureReader {
public:
    explicit CaptureReader(std::istream& input) : input_(input) {
        std::array<unsigned char, 8> prefix{};
        input_.read(reinterpret_cast<char*>(prefix.data()), 8);
        const auto read = input_.gcount();
        constexpr std::array<unsigned char, 8> magic{'M','D','R','E','C','1','\r','\n'};
        if (read == 8 && prefix == magic) {
            timestamped_ = true;
        } else {
            input_.clear();
            input_.seekg(0);
        }
    }

    [[nodiscard]] bool timestamped() const noexcept { return timestamped_; }

    ReadStatus next(ReplayRecord& out) {
        std::array<unsigned char, 12> header{};
        const std::size_t header_size = timestamped_ ? 12U : 4U;
        input_.read(reinterpret_cast<char*>(header.data()), static_cast<std::streamsize>(header_size));
        const std::size_t read = static_cast<std::size_t>(input_.gcount());
        if (read == 0 && input_.eof()) return ReadStatus::End;
        if (read != header_size) return ReadStatus::Malformed;

        std::size_t offset = 0;
        out.timestamped = timestamped_;
        if (timestamped_) {
            for (std::size_t i = 0; i < 8; ++i) {
                out.timestamp_ns = (out.timestamp_ns << 8) | header[i];
            }
            offset = 8;
        } else {
            out.timestamp_ns = 0;
        }
        std::uint32_t length = 0;
        for (; offset < header_size; ++offset) length = (length << 8) | header[offset];
        if (length == 0 || length > out.packet.size()) return ReadStatus::Malformed;
        input_.read(reinterpret_cast<char*>(out.packet.data()), static_cast<std::streamsize>(length));
        if (input_.gcount() != static_cast<std::streamsize>(length)) return ReadStatus::Malformed;
        out.size = length;
        return ReadStatus::Record;
    }

private:
    std::istream& input_;
    bool timestamped_{false};
};

}  // namespace md::replay
