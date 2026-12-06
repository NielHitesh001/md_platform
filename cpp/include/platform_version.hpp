#pragma once

#include <cstdint>
#include <string_view>

namespace md::version {

// Semantic Version for the Market Data Platform library (cpp/include/).
inline constexpr std::uint16_t kLibraryMajor = 1;
inline constexpr std::uint16_t kLibraryMinor = 0;
inline constexpr std::uint16_t kLibraryPatch = 0;
inline constexpr std::string_view kLibraryVersion = "1.0.0";

// Frozen Interface & Binary Contract Version (ADR_HOTPATH_INVARIANTS / INTERFACE_CONTRACTS).
// - Bump kContractMajor only on breaking changes to CanonicalEnvelope layout,
//   frozen extension-point signatures, or hot-path invariants.
// - Bump kContractMinor on backwards-compatible cold-path / additive extensions.
inline constexpr std::uint16_t kContractMajor = 1;
inline constexpr std::uint16_t kContractMinor = 0;
inline constexpr std::string_view kContractVersion = "1.0";

// CanonicalEnvelope wire/archive layout version.
inline constexpr std::uint32_t kCanonicalWireVersion = 1;

[[nodiscard]] constexpr bool is_contract_compatible(std::uint16_t required_major,
                                                    std::uint16_t required_minor = 0) noexcept {
    return (required_major == kContractMajor) && (required_minor <= kContractMinor);
}

}  // namespace md::version
