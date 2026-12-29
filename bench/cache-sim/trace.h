// What a store sees: reads, writes and deletes of whole objects, from traces
// of LLM requests (prep.py) or made up.
#pragma once

#include <cmath>
#include <cstdio>
#include <random>

#include "caches.h"

namespace cachesim {

enum Op : uint32_t { kRead, kOther, kWrite, kDelete };  // kOther: a read of a scan or a model
struct Trace {
  std::vector<uint32_t> ev;    // the op in the two highest bits, the object below
  std::vector<uint32_t> size;  // of each object, bytes
  uint64_t data = 0;           // bytes of all that is stored: "100 %"
  void add(Op op, uint32_t k) { ev.push_back(uint32_t(op) << 30 | k); }
};
inline Op op_of(uint32_t e) { return Op(e >> 30); }
inline uint32_t key_of(uint32_t e) { return e & 0x3fffffff; }

struct Requests {
  struct One {
    uint32_t n, session;
    size_t at;
  };
  std::vector<One> r;
  std::vector<uint32_t> objects;
  uint32_t keys = 0;
  void add(uint32_t session, const std::vector<uint32_t>& o) {
    r.push_back({uint32_t(o.size()), session, objects.size()});
    for (uint32_t k : o) {
      objects.push_back(k);
      keys = std::max(keys, k + 1);
    }
  }
};

inline Requests load(const std::string& path) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) throw "cannot open " + path;
  std::unique_ptr<FILE, int (*)(FILE*)> close(f, std::fclose);
  Requests q;
  uint32_t head[2];
  std::vector<uint32_t> o;
  while (size_t got = std::fread(head, 4, 2, f)) {
    o.resize(got == 2 ? head[0] : 0);
    if (got != 2 || std::fread(o.data(), 4, o.size(), f) != o.size()) throw path + " ends within a request";
    q.add(head[1], o);
  }
  if (q.keys >= 1u << 30) throw path + " has too many objects";
  return q;
}

// Object sizes: all the same, or (0) by session one of 256 KiB, 1, 4.5 and
// 9 MiB, as when models of several sizes share a pool.
inline uint32_t size_for(uint32_t bytes, uint32_t session) {
  static constexpr uint32_t kMixed[] = {256 << 10, 1 << 20, 9 << 19, 9 << 20};
  return bytes ? bytes : kMixed[(session * 0x9e3779b97f4a7c15ull >> 40) % 4];
}

// What the clients of a KV cache do with a request: read the objects from the
// start of the prompt up to the first one that is not stored; write those that
// are missing. pool: the store's room as part of all the data, 0: no limit
// (else the clients delete what was used least recently in the whole pool).
// host: the same for a cache by LRU in the clients' memory, whose hits the
// store never sees.
inline Trace kv(const Requests& q, uint32_t bytes, double pool, double host) {
  Trace t;
  t.size.assign(q.keys, 0);
  for (auto& r : q.r)
    for (uint32_t i = 0; i < r.n; ++i)
      if (uint32_t& s = t.size[q.objects[r.at + i]]; s == 0) t.data += s = size_for(bytes, r.session);
  Links pl(q.keys), hl(q.keys);
  List stored(&pl, &t.size, 1), near(&hl, &t.size, 1);
  const uint64_t room = pool > 0 ? uint64_t(pool * double(t.data)) : UINT64_MAX;
  const uint64_t memory = uint64_t(host * double(t.data));
  auto use = [](List& l, uint32_t k) {
    if (l.has(k)) l.remove(k);
    l.push(k);
  };
  for (auto& r : q.r) {
    bool all = true;
    for (uint32_t i = 0; i < r.n; ++i) {
      const uint32_t k = q.objects[r.at + i];
      const bool there = stored.has(k), close = near.has(k);
      all = all && (there || close);
      if (!there && !close) t.add(kWrite, k);
      else if (all && !close) t.add(kRead, k);
      if (there || !close) use(stored, k);
      if (memory) use(near, k);
      while (near.bytes > memory) near.pop();
      while (stored.bytes > room) t.add(kDelete, stored.pop());
    }
  }
  return t;
}

// Between the reads of t, from its middle on, one of everything stored then: a
// copy or a listing that a client makes. Or eight times, evenly spread, a
// model of a tenth of the data, in objects of 4 MiB: the same one, or a new one each time.
// Two such reads follow each read of t.
enum class Scan { kNone, kCopy, kSameModel, kNewModels };
inline Trace with(const Trace& t, Scan scan) {
  if (scan == Scan::kNone) return t;
  Trace o;
  o.size = t.size;
  o.data = t.data;
  uint64_t reads = 0;
  for (uint32_t e : t.ev) reads += op_of(e) == kRead;
  constexpr uint32_t kPart = 4 << 20;
  const uint32_t parts = scan == Scan::kCopy ? 0 : uint32_t(std::max<uint64_t>(t.data / 10 / kPart, 1));
  const int times = scan == Scan::kCopy ? 1 : 8;
  o.size.resize(t.size.size() + size_t(parts) * (scan == Scan::kNewModels ? 8 : 1), kPart);
  std::vector<bool> stored(t.size.size());
  std::vector<uint32_t> todo;
  size_t next = 0;
  int begun = 0;
  uint64_t n = 0;
  auto step = [&] {
    if (next >= todo.size()) return;
    const uint32_t k = todo[next++];
    if (k >= stored.size() || stored[k]) o.add(kOther, k);  // (or deleted since)
  };
  for (uint32_t e : t.ev) {
    o.ev.push_back(e);
    if (op_of(e) == kWrite) stored[key_of(e)] = true;
    if (op_of(e) == kDelete) stored[key_of(e)] = false;
    if (op_of(e) != kRead) continue;
    ++n;
    if (begun < times && n > reads * uint64_t(2 * begun + 1) / uint64_t(2 * times)) {
      todo.erase(todo.begin(), todo.begin() + long(next));  // what is left of the last one goes first
      next = 0;
      if (scan == Scan::kCopy) {
        for (uint32_t k = 0; k < stored.size(); ++k)
          if (stored[k]) todo.push_back(k);
      } else {
        for (uint32_t i = 0; i < parts; ++i)
          todo.push_back(uint32_t(t.size.size()) + i + (scan == Scan::kNewModels ? uint32_t(begun) * parts : 0));
      }
      ++begun;
    }
    step();
    step();
  }
  while (next < todo.size()) step();
  return o;
}

// (Not std::*_distribution: their results differ between libraries.)
struct Dice {
  std::mt19937_64 g;
  explicit Dice(uint64_t seed) : g(seed) {}
  uint64_t below(uint64_t n) { return g() % n; }
  double part() { return double(g() >> 11) * 0x1p-53; }
};
class Zipf {
 public:
  Zipf(size_t n, double s) {
    double sum = 0;
    for (size_t i = 0; i < n; ++i) sum_.push_back(sum += std::pow(double(i + 1), -s));
  }
  size_t operator()(Dice& d) const {
    return std::min(size_t(std::lower_bound(sum_.begin(), sum_.end(), d.part() * sum_.back()) - sum_.begin()), sum_.size() - 1);
  }

 private:
  std::vector<double> sum_;
};

// A few prompts again and again, with many that are used once: each request
// begins with one of the shared prompts (a fifth of the data, by Zipf 0.9), and
// is a prompt of 16 objects that comes a second time later, and then never again.
inline Requests prompts(uint32_t objects, uint64_t seed) {
  constexpr uint32_t kLen = 16;
  Requests q;
  Dice d(seed);
  const uint32_t all = std::max(objects / kLen, 5u), shared = all / 5, once = all - shared;
  const Zipf z(shared, .9);
  std::vector<std::pair<uint32_t, uint32_t>> open;  // to come again: its shared prompt and its own part
  auto ask = [&](uint32_t s, uint32_t own) {
    std::vector<uint32_t> o;
    for (uint32_t part : {s, shared + own})
      for (uint32_t i = 0; i < kLen; ++i) o.push_back(part * kLen + i);
    q.add(s, o);
  };
  for (uint32_t i = 0; i < once || !open.empty();) {
    if (i < once && open.size() < std::max(once / 10, 1u)) {
      open.push_back({uint32_t(z(d)), i++});
      ask(open.back().first, open.back().second);
      continue;
    }
    std::swap(open[d.below(open.size())], open.back());
    ask(open.back().first, open.back().second);
    open.pop_back();
  }
  return q;
}
// Single objects: all written, then read `reads` times in all, by Zipf s (0: all the same).
inline Trace objects(uint32_t n, uint64_t reads, uint32_t bytes, double s, uint64_t seed) {
  Trace t;
  Dice d(seed);
  t.size.assign(n, bytes);
  t.data = uint64_t(n) * bytes;
  std::vector<uint32_t> name(n);
  for (uint32_t i = 0; i < n; ++i) name[i] = i, t.add(kWrite, i);
  for (uint32_t i = n; i > 1; --i) std::swap(name[i - 1], name[d.below(i)]);
  const Zipf z(n, s);
  for (uint64_t i = 0; i < reads; ++i) t.add(kRead, name[z(d)]);
  return t;
}

// For each event the next one of the same object, if that is a client's read;
// else kNil: up to a write, a delete or a scan's read (which brings the object
// in again at no cost) nothing is gained by keeping it.
inline std::vector<uint32_t> next_reads(const Trace& t) {
  std::vector<uint32_t> next(t.ev.size()), at(t.size.size(), kNil);
  for (size_t i = t.ev.size(); i-- > 0;) {
    const uint32_t k = key_of(t.ev[i]);
    next[i] = at[k];
    at[k] = op_of(t.ev[i]) == kRead ? uint32_t(i) : kNil;
  }
  return next;
}

struct Result {
  uint64_t reads = 0, bytes = 0, other_bytes = 0;
  double hits = 0, hit_bytes = 0, other_hits = 0;
  double by_bytes() const { return bytes ? 100 * hit_bytes / double(bytes) : 0; }
  double by_reads() const { return reads ? 100 * hits / double(reads) : 0; }
};
// next: of next_reads(), for "best" only. keep_writes: what is written goes into the cache too.
inline Result run(const Trace& t, const std::vector<uint32_t>& next, const std::string& way, uint64_t limit,
                  unsigned cores, bool keep_writes = false) {
  PerCore c(way, limit, cores, t.size);
  Result r;
  for (size_t i = 0; i < t.ev.size(); ++i) {
    const uint32_t k = key_of(t.ev[i]);
    const Op op = op_of(t.ev[i]);
    const uint64_t at = next.empty() || next[i] == kNil ? kNever : next[i];
    if (op == kWrite || op == kDelete) {
      c.drop(k);
      if (op == kWrite && keep_writes) c.read(k, at);
      continue;
    }
    const double hit = c.read(k, at);
    if (op == kRead) {
      ++r.reads;
      r.bytes += t.size[k];
      r.hits += hit;
      r.hit_bytes += hit * t.size[k];
    } else {
      r.other_bytes += t.size[k];
      r.other_hits += hit * t.size[k];
    }
  }
  return r;
}

}  // namespace cachesim
