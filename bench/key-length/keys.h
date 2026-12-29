// The names and omap keys of bench/key-length: entry i of a run always has the same one.
#pragma once

#include <cstdint>
#include <string>

namespace keylen {

constexpr unsigned kId = 16;  // bytes that tell the entries apart, in hex

// Mixes i (splitmix64): one to one, so no two entries get the same.
inline uint64_t mix(uint64_t i) {
  i += 0x9e3779b97f4a7c15ull;
  i = (i ^ (i >> 30)) * 0xbf58476d1ce4e5b9ull;
  i = (i ^ (i >> 27)) * 0x94d049bb133111ebull;
  return i ^ (i >> 31);
}

inline void hex(uint64_t v, std::string* to) {
  for (int s = 60; s >= 0; s -= 4) *to += "0123456789abcdef"[v >> s & 15];
}

// len bytes (kId at least). common: all begin alike and differ in their last 16 bytes; else they
// differ from the first byte on, and everywhere.
inline std::string key(uint64_t i, unsigned len, bool common) {
  std::string k;
  k.reserve(len + kId);
  if (common) k.assign(len - kId, 'k');
  for (uint64_t v = mix(i); k.size() < len; v = mix(v)) hex(v, &k);
  k.resize(len);
  return k;
}

// A value says whose it is, so that a read can tell.
inline std::string value(uint64_t i, unsigned size) {
  std::string v;
  v.reserve(size + kId);
  hex(mix(i), &v);
  v.resize(size, 'v');
  return v;
}

}  // namespace keylen
