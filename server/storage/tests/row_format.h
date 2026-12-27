/**
 * @file server/storage/tests/row_format.h
 * Row bytes for PAX, validation and recovery tests.
 */

#ifndef HELIOS_STORAGE_TESTS_ROW_FORMAT_H
#define HELIOS_STORAGE_TESTS_ROW_FORMAT_H

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace TestHelper {

// One field in row format: the length-prefix width, the little-endian length
// and the payload, or the empty marker.
inline void pack_field(std::string &out, std::string_view payload) {
  if (payload.empty()) {
    out.push_back(static_cast<char>(0xFF));
    return;
  }
  uint32_t prefix = 0;
  for (size_t len = payload.size(); len > 0; len /= 256) prefix++;
  out.push_back(static_cast<char>(prefix));
  for (uint32_t i = 0; i < prefix; i++) {
    out.push_back(static_cast<char>((payload.size() >> (8 * i)) & 0xFF));
  }
  out.append(payload);
}

inline std::string PackRow(const std::vector<std::string> &fields) {
  std::string row;
  for (const auto &field : fields) pack_field(row, field);
  return row;
}

// A typed column's cell: the value's little-endian bytes.
template <typename T>
std::string Cell(T value) {
  return std::string(reinterpret_cast<const char *>(&value), sizeof(value));
}

}  // namespace TestHelper

#endif  // HELIOS_STORAGE_TESTS_ROW_FORMAT_H
