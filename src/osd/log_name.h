// An object's name for a line in the log. The client chose it: it can have line ends and
// a terminal's control characters in it, and be of any length.
#pragma once

#include <string>
#include <string_view>

namespace nvosd::osd {

inline constexpr size_t kLogName = 100;

// Escaped as in Ceph's logs (operator<< for hobject_t), then cut.
inline std::string log_name(std::string_view name) {
  constexpr char hex[] = "0123456789abcdef";
  std::string s;
  for (unsigned char c : name.substr(0, kLogName)) {
    if (c < 32 || c >= 127 || c == '%' || c == ':' || c == '/')
      s += {'%', hex[c >> 4], hex[c & 15]};
    else
      s += char(c);
  }
  if (s.size() > kLogName) s.resize(kLogName);
  return s;
}

}  // namespace nvosd::osd
