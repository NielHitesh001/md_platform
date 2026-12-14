#include "exchange_replay.hpp"

#include <cassert>
#include <cstdint>
#include <sstream>
#include <string>

namespace {
void append_be(std::string& out, std::uint64_t value, unsigned bytes) {
    for (unsigned i = 0; i < bytes; ++i) {
        const auto shift = static_cast<unsigned>((bytes - i - 1U) * 8U);
        out.push_back(static_cast<char>((value >> shift) & 0xffU));
    }
}
}

int main() {
    std::string versioned = "MDREC1\r\n";
    append_be(versioned, 123456789ULL, 8);
    append_be(versioned, 3, 4);
    versioned.append("abc", 3);
    append_be(versioned, 223456789ULL, 8);
    append_be(versioned, 2, 4);
    versioned.append("de", 2);
    std::istringstream versioned_stream(versioned);
    md::replay::CaptureReader versioned_reader(versioned_stream);
    assert(versioned_reader.timestamped());
    md::replay::ReplayRecord record{};
    assert(versioned_reader.next(record) == md::replay::ReadStatus::Record);
    assert(record.timestamp_ns == 123456789ULL && record.size == 3 && record.timestamped);
    assert(record.packet[0] == std::byte{'a'} && record.packet[2] == std::byte{'c'});
    assert(versioned_reader.next(record) == md::replay::ReadStatus::Record);
    assert(record.timestamp_ns == 223456789ULL && record.size == 2);
    assert(versioned_reader.next(record) == md::replay::ReadStatus::End);

    std::string legacy;
    append_be(legacy, 1, 4);
    legacy.push_back('x');
    std::istringstream legacy_stream(legacy);
    md::replay::CaptureReader legacy_reader(legacy_stream);
    assert(!legacy_reader.timestamped());
    assert(legacy_reader.next(record) == md::replay::ReadStatus::Record);
    assert(record.size == 1 && !record.timestamped && record.timestamp_ns == 0);
    assert(legacy_reader.next(record) == md::replay::ReadStatus::End);

    std::string truncated;
    append_be(truncated, 5, 4);
    truncated.append("bad", 3);
    std::istringstream truncated_stream(truncated);
    md::replay::CaptureReader truncated_reader(truncated_stream);
    assert(truncated_reader.next(record) == md::replay::ReadStatus::Malformed);
}
