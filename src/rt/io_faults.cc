#include "rt/io_faults.h"

#include <charconv>
#include <sstream>
#include <vector>

namespace nvosd::rt {

namespace {
bool number(const std::string& s, int64_t* n) {
  auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), *n);
  return ec == std::errc() && end == s.data() + s.size() && *n >= 0;
}
}  // namespace

bool IoFaults::parse(const std::string& text) {
  std::vector<std::pair<IoKind, Fault>> out;
  std::istringstream in(text);
  for (std::string line; std::getline(in, line);) {
    std::istringstream words(line);
    std::string kind, what, times, more;
    if (!(words >> kind)) continue;
    words >> what >> times >> more;
    Fault f;
    if (what == "hold") {
      f.what = Fault::kHold;
    } else if (what == "hold-answer") {
      f.what = Fault::kHoldAnswer;
    } else if (int64_t ms; what.starts_with("delay=") && number(what.substr(6), &ms) && ms <= 3'600'000) {
      f.what = Fault::kDelay;
      f.delay = std::chrono::milliseconds(ms);
    } else {
      return false;
    }
    if (!more.empty() || (!times.empty() && !number(times, &f.times))) return false;
    if (kind == "all") {
      for (IoKind k : {IoKind::kRead, IoKind::kWrite, IoKind::kFlush}) out.emplace_back(k, f);
    } else if (kind == "read") {
      out.emplace_back(IoKind::kRead, f);
    } else if (kind == "write") {
      out.emplace_back(IoKind::kWrite, f);
    } else if (kind == "submit") {
      out.emplace_back(IoKind::kSubmit, f);
    } else if (kind == "flush") {
      out.emplace_back(IoKind::kFlush, f);
    } else {
      return false;
    }
  }
  clear();
  for (auto& [k, f] : out) set(k, f);
  return true;
}

}  // namespace nvosd::rt
