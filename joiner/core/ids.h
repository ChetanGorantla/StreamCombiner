#ifndef STREAMCOMBINER_JOINER_CORE_IDS_H_
#define STREAMCOMBINER_JOINER_CORE_IDS_H_

#include <compare>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace streamcombiner {

// 128-bit identifier (impression_id, click_id). The 16 wire bytes are
// big-endian: bytes 0-7 are `hi`, bytes 8-15 are `lo`. Hex() renders the wire
// bytes in order, so hex and bytes always agree.
struct Id128 {
  uint64_t hi = 0;
  uint64_t lo = 0;

  friend bool operator==(const Id128&, const Id128&) = default;
  friend std::strong_ordering operator<=>(const Id128&, const Id128&) = default;

  template <typename H>
  friend H AbslHashValue(H h, const Id128& id) {
    return H::combine(std::move(h), id.hi, id.lo);
  }

  // Appends exactly 32 lowercase hex characters.
  void AppendHex(std::string* out) const {
    static constexpr char kDigits[] = "0123456789abcdef";
    char buf[32];
    for (int i = 0; i < 16; ++i) {
      const uint64_t word = i < 8 ? hi : lo;
      const int shift = 56 - 8 * (i % 8);
      const unsigned byte = static_cast<unsigned>((word >> shift) & 0xffu);
      buf[2 * i] = kDigits[byte >> 4];
      buf[2 * i + 1] = kDigits[byte & 0xfu];
    }
    out->append(buf, sizeof(buf));
  }

  std::string Hex() const {
    std::string s;
    s.reserve(32);
    AppendHex(&s);
    return s;
  }

  std::string ToBytes() const {
    std::string b(16, '\0');
    for (int i = 0; i < 8; ++i) {
      b[i] = static_cast<char>((hi >> (56 - 8 * i)) & 0xffu);
      b[8 + i] = static_cast<char>((lo >> (56 - 8 * i)) & 0xffu);
    }
    return b;
  }

  // Returns nullopt unless `bytes` is exactly 16 bytes long.
  static std::optional<Id128> FromBytes(std::string_view bytes) {
    if (bytes.size() != 16) return std::nullopt;
    Id128 id;
    for (int i = 0; i < 8; ++i) {
      id.hi = (id.hi << 8) | static_cast<unsigned char>(bytes[i]);
      id.lo = (id.lo << 8) | static_cast<unsigned char>(bytes[8 + i]);
    }
    return id;
  }
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_IDS_H_
