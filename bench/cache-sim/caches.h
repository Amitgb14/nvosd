// Ways to choose what a data cache drops, for sim.cc. Each holds up to `limit`
// bytes of entries of any size, keyed by a dense number, and does what
// nvosd's DataCache does around it: only a read puts an entry in, an entry
// larger than an eighth of the limit is not kept, and an entry whose blocks
// are freed goes, with all that is remembered of it.
#pragma once

#include <algorithm>
#include <cstdint>
#include <memory>
#include <queue>
#include <string>
#include <vector>

namespace cachesim {

constexpr uint32_t kNil = UINT32_MAX;
constexpr uint64_t kNever = UINT64_MAX;

// Lists of keys through arrays: a key is in one list or none.
struct Links {
  explicit Links(size_t keys) : prev(keys, kNil), next(keys, kNil), in(keys, 0) {}
  std::vector<uint32_t> prev, next;
  std::vector<uint8_t> in;  // which list, 0: none
};
class List {
 public:
  List(Links* l, const std::vector<uint32_t>* size, uint8_t id) : l_(l), size_(size), id_(id) {}
  void push(uint32_t k) {  // as the newest
    l_->prev[k] = newest_;
    l_->next[k] = kNil;
    (newest_ == kNil ? oldest_ : l_->next[newest_]) = k;
    newest_ = k;
    l_->in[k] = id_;
    bytes += (*size_)[k];
    ++n;
  }
  void remove(uint32_t k) {
    const uint32_t p = l_->prev[k], x = l_->next[k];
    (p == kNil ? oldest_ : l_->next[p]) = x;
    (x == kNil ? newest_ : l_->prev[x]) = p;
    l_->in[k] = 0;
    bytes -= (*size_)[k];
    --n;
  }
  bool has(uint32_t k) const { return l_->in[k] == id_; }
  uint32_t oldest() const { return oldest_; }
  uint32_t newer(uint32_t k) const { return l_->next[k]; }
  uint32_t pop() {
    const uint32_t k = oldest_;
    remove(k);
    return k;
  }
  bool empty() const { return oldest_ == kNil; }
  uint64_t bytes = 0, n = 0;

 private:
  Links* l_;
  const std::vector<uint32_t>* size_;
  uint8_t id_;
  uint32_t oldest_ = kNil, newest_ = kNil;
};

class Cache {
 public:
  Cache(uint64_t limit, const std::vector<uint32_t>& size) : limit_(limit), size_(size) {}
  virtual ~Cache() = default;
  // A read of k: how much of it was there (0 to 1). next: the place in the
  // trace of the next read that counts, kNever if none (for Best alone).
  double read(uint32_t k, uint64_t next) {
    if (size_[k] == 0) return 0;
    return get(k, next, size_[k] <= limit_ / 8);
  }
  virtual void drop(uint32_t k) = 0;  // its blocks are freed
  virtual uint64_t bytes() const = 0;

 protected:
  // keep: it may be put in.
  virtual double get(uint32_t k, uint64_t next, bool keep) = 0;
  const uint64_t limit_;
  const std::vector<uint32_t>& size_;
};

// As DataCache: what was used least recently goes first.
class Lru : public Cache {
 public:
  Lru(uint64_t limit, const std::vector<uint32_t>& size, Links* l) : Cache(limit, size), q_(l, &size, 1) {}
  void drop(uint32_t k) override {
    if (q_.has(k)) q_.remove(k);
  }
  uint64_t bytes() const override { return q_.bytes; }

 protected:
  double get(uint32_t k, uint64_t, bool keep) override {
    const bool hit = q_.has(k);
    if (hit) q_.remove(k);
    if (hit || keep) q_.push(k);
    while (q_.bytes > limit_) q_.pop();
    return hit;
  }
  List q_;
};

// 2Q as BlueStore's TwoQBufferCacheShard: new entries wait in a queue `in`, where
// a hit moves nothing; those that left it are remembered (`out`), and read
// again then go to the LRU `hot`. kin: the part of the limit `in` may have
// while there is something hot; kout: the bytes remembered, as part of it.
class TwoQ : public Cache {
 public:
  TwoQ(uint64_t limit, const std::vector<uint32_t>& size, Links* l, double kin, double kout)
      : Cache(limit, size), in_(l, &size, 1), out_(l, &size, 2), hot_(l, &size, 3),
        kin_(uint64_t(kin * double(limit))), kout_(uint64_t(kout * double(limit))) {}
  void drop(uint32_t k) override {
    for (List* q : {&in_, &out_, &hot_})
      if (q->has(k)) return q->remove(k);
  }
  uint64_t bytes() const override { return in_.bytes + hot_.bytes; }

 protected:
  double get(uint32_t k, uint64_t, bool keep) override {
    if (in_.has(k)) return 1;
    if (hot_.has(k)) {
      hot_.remove(k);
      hot_.push(k);
      return 1;
    }
    if (!keep) return 0;
    const bool again = out_.has(k);
    if (again) out_.remove(k);
    (again ? hot_ : in_).push(k);
    while (bytes() > limit_) {
      if (!in_.empty() && (in_.bytes > kin_ || hot_.empty())) out_.push(in_.pop());
      else hot_.pop();
    }
    while (out_.bytes > kout_) out_.pop();
    return 0;
  }
  List in_, out_, hot_;
  const uint64_t kin_, kout_;
};

// ARC (Megiddo and Modha, FAST '03), counted in bytes: t1 read once, t2 more
// often, b1 and b2 what left them; p_ is what t1 should have.
class Arc : public Cache {
 public:
  Arc(uint64_t limit, const std::vector<uint32_t>& size, Links* l)
      : Cache(limit, size), t1_(l, &size, 1), t2_(l, &size, 2), b1_(l, &size, 3), b2_(l, &size, 4) {}
  void drop(uint32_t k) override {
    for (List* q : {&t1_, &t2_, &b1_, &b2_})
      if (q->has(k)) return q->remove(k);
  }
  uint64_t bytes() const override { return t1_.bytes + t2_.bytes; }

 protected:
  double get(uint32_t k, uint64_t, bool keep) override {
    const uint64_t n = size_[k];
    for (List* q : {&t1_, &t2_})
      if (q->has(k)) {
        q->remove(k);
        t2_.push(k);
        return 1;
      }
    if (!keep) return 0;
    auto step = [n](const List& mine, const List& other) {
      return std::max<double>(double(n), double(n) * double(other.bytes) / double(std::max<uint64_t>(mine.bytes, 1)));
    };
    if (b1_.has(k)) {
      p_ = std::min(p_ + step(b1_, b2_), double(limit_));
      b1_.remove(k);
      room(n, false);
      t2_.push(k);
    } else if (b2_.has(k)) {
      p_ = std::max(p_ - step(b2_, b1_), 0.0);
      b2_.remove(k);
      room(n, true);
      t2_.push(k);
    } else {
      // t1 and b1 together at most the limit, all four at most twice that.
      while (t1_.bytes + b1_.bytes + n > limit_ && !b1_.empty()) b1_.pop();
      while (t1_.bytes + n > limit_) t1_.pop();
      while (t1_.bytes + t2_.bytes + b1_.bytes + b2_.bytes + n > 2 * limit_ && !b2_.empty()) b2_.pop();
      room(n, false);
      t1_.push(k);
    }
    return 0;
  }

 private:
  void room(uint64_t n, bool from_b2) {
    while (bytes() + n > limit_) {
      const bool first = !t1_.empty() && (t2_.empty() || double(t1_.bytes) > p_ || (from_b2 && double(t1_.bytes) == p_));
      if (first) b1_.push(t1_.pop());
      else b2_.push(t2_.pop());
    }
  }
  List t1_, t2_, b1_, b2_;
  double p_ = 0;
};

// S3-FIFO (Yang and others, SOSP '23): a small queue of a tenth, a main one,
// and as many bytes remembered as main has. An entry read twice or more while
// in `small` goes to main; main gives an entry another round for each read.
class S3Fifo : public Cache {
 public:
  S3Fifo(uint64_t limit, const std::vector<uint32_t>& size, Links* l)
      : Cache(limit, size), small_(l, &size, 1), main_(l, &size, 2), ghost_(l, &size, 3), freq_(size.size(), 0) {}
  void drop(uint32_t k) override {
    for (List* q : {&small_, &main_, &ghost_})
      if (q->has(k)) return q->remove(k);
  }
  uint64_t bytes() const override { return small_.bytes + main_.bytes; }

 protected:
  double get(uint32_t k, uint64_t, bool keep) override {
    if (small_.has(k) || main_.has(k)) {
      if (freq_[k] < 3) ++freq_[k];
      return 1;
    }
    if (!keep) return 0;
    const bool again = ghost_.has(k);
    if (again) ghost_.remove(k);
    while (bytes() + size_[k] > limit_) {
      if (!small_.empty() && (small_.bytes >= limit_ / 10 || main_.empty())) {
        const uint32_t v = small_.pop();
        if (freq_[v] > 1) {
          freq_[v] = 0;
          main_.push(v);
        } else {
          ghost_.push(v);
          while (ghost_.bytes > limit_ - limit_ / 10) ghost_.pop();
        }
      } else {
        const uint32_t v = main_.pop();
        if (freq_[v] > 0) {
          --freq_[v];
          main_.push(v);
        }
      }
    }
    freq_[k] = 0;
    (again ? main_ : small_).push(k);
    return 0;
  }

 private:
  List small_, main_, ghost_;
  std::vector<uint8_t> freq_;
};

// W-TinyLFU (Einziger and others): a window of 1 % by LRU; what leaves it gets
// into the main part only if it was read more often than what would have to
// go. Main is an LRU in two parts, four fifths for what was hit there.
// The counts are exact here, up to 15 and halved now and then, not a sketch.
// The original has entries of one size, and one has to go for one. Here
// several may have to: what comes must have been read more often than all of
// them together, which is one of several choices, and hard on large entries.
class TinyLfu : public Cache {
 public:
  TinyLfu(uint64_t limit, const std::vector<uint32_t>& size, Links* l)
      : Cache(limit, size), window_(l, &size, 1), once_(l, &size, 2), kept_(l, &size, 3),
        count_(size.size(), 0), epoch_(size.size(), 0) {}
  void drop(uint32_t k) override {
    count_[k] = 0;
    for (List* q : {&window_, &once_, &kept_})
      if (q->has(k)) return q->remove(k);
  }
  uint64_t bytes() const override { return window_.bytes + once_.bytes + kept_.bytes; }

 protected:
  double get(uint32_t k, uint64_t, bool keep) override {
    const unsigned c = count(k);
    count_[k] = uint8_t(std::min(c + 1, 15u));
    if (++reads_ >= 10 * std::max<uint64_t>(window_.n + once_.n + kept_.n, 16)) {
      reads_ = 0;
      ++now_;
    }
    const uint64_t win = limit_ / 100, main = limit_ - win;
    if (window_.has(k)) {
      window_.remove(k);
      window_.push(k);
      return 1;
    }
    if (once_.has(k) || kept_.has(k)) {
      (once_.has(k) ? once_ : kept_).remove(k);
      kept_.push(k);
      while (kept_.bytes > main / 5 * 4 && kept_.n > 1) once_.push(kept_.pop());
      return 1;
    }
    if (!keep) return 0;
    window_.push(k);
    while (window_.bytes > win) enter(window_.pop(), main);
    return 0;
  }

 private:
  unsigned count(uint32_t k) {
    const uint32_t old = now_ - epoch_[k];
    epoch_[k] = now_;
    return count_[k] = old > 4 ? 0 : uint8_t(count_[k] >> old);
  }
  void enter(uint32_t k, uint64_t main) {
    const uint64_t have = once_.bytes + kept_.bytes, need = have + size_[k] > main ? have + size_[k] - main : 0;
    uint64_t gone = 0, theirs = 0;
    uint32_t v = once_.oldest();
    bool kept = false;
    victims_.clear();
    while (gone < need) {
      if (v == kNil && !kept) {
        kept = true;
        v = kept_.oldest();
      }
      victims_.push_back(v);
      gone += size_[v];
      theirs += count(v);
      v = (kept ? kept_ : once_).newer(v);
    }
    if (need && count(k) <= theirs) return;
    for (uint32_t x : victims_) (once_.has(x) ? once_ : kept_).remove(x);
    once_.push(k);
  }
  List window_, once_, kept_;
  std::vector<uint8_t> count_;
  std::vector<uint32_t> epoch_;
  std::vector<uint32_t> victims_;
  uint32_t now_ = 0;
  uint64_t reads_ = 0;
};

// The most hits by bytes any way could get (Belady, with entries that may be
// kept in part, or not at all): what is read again last goes first. In part,
// it is the exact limit also for entries of different sizes.
class Best : public Cache {
 public:
  Best(uint64_t limit, const std::vector<uint32_t>& size) : Cache(limit, size), at_(size.size(), kNever), held_(size.size(), 0) {}
  void drop(uint32_t k) override { set(k, 0, kNever); }
  uint64_t bytes() const override { return bytes_; }

 protected:
  double get(uint32_t k, uint64_t next, bool keep) override {
    const double hit = double(held_[k]) / double(size_[k]);
    if (!keep || next == kNever) {
      set(k, 0, kNever);
      return hit;
    }
    set(k, size_[k], next);
    heap_.push_back({next, k});
    std::push_heap(heap_.begin(), heap_.end());
    while (bytes_ > limit_) {
      const auto [n, v] = heap_.front();
      if (held_[v] == 0 || at_[v] != n) {  // (from before)
        std::pop_heap(heap_.begin(), heap_.end());
        heap_.pop_back();
        continue;
      }
      set(v, held_[v] - uint32_t(std::min<uint64_t>(held_[v], bytes_ - limit_)), n);
    }
    if (heap_.size() > 4 * n_ + 1024) {
      std::erase_if(heap_, [this](const auto& e) { return held_[e.second] == 0 || at_[e.second] != e.first; });
      std::make_heap(heap_.begin(), heap_.end());
    }
    return hit;
  }

 private:
  void set(uint32_t k, uint32_t n, uint64_t next) {
    n_ += (n > 0) - (held_[k] > 0);
    bytes_ += n;
    bytes_ -= held_[k];
    held_[k] = n;
    at_[k] = next;
  }
  std::vector<uint64_t> at_;    // when it is read next
  std::vector<uint32_t> held_;  // bytes of it
  std::vector<std::pair<uint64_t, uint32_t>> heap_;
  uint64_t bytes_ = 0, n_ = 0;
};

inline const std::vector<std::string>& ways() {
  static const std::vector<std::string> w{"lru", "2q", "arc", "s3fifo", "tinylfu", "best"};
  return w;
}

// A cache of its own for each core, the limit split evenly. (The links are
// shared: a key is on one core only.) "2q25": 2Q with the paper's quarter for new entries.
class PerCore {
 public:
  PerCore(const std::string& way, uint64_t limit, unsigned cores, const std::vector<uint32_t>& size)
      : links_(size.size()) {
    for (unsigned i = 0; i < cores; ++i) {
      const uint64_t l = limit / cores;
      if (way == "lru") c_.push_back(std::make_unique<Lru>(l, size, &links_));
      else if (way == "2q") c_.push_back(std::make_unique<TwoQ>(l, size, &links_, .5, .5));
      else if (way == "2q25") c_.push_back(std::make_unique<TwoQ>(l, size, &links_, .25, .5));
      else if (way == "arc") c_.push_back(std::make_unique<Arc>(l, size, &links_));
      else if (way == "s3fifo") c_.push_back(std::make_unique<S3Fifo>(l, size, &links_));
      else if (way == "tinylfu") c_.push_back(std::make_unique<TinyLfu>(l, size, &links_));
      else if (way == "best") c_.push_back(std::make_unique<Best>(l, size));
      else throw std::string("no such way: " + way);
    }
  }
  unsigned core(uint32_t k) const { return unsigned((k * 0x9e3779b97f4a7c15ull >> 32) % c_.size()); }
  double read(uint32_t k, uint64_t next) { return c_[core(k)]->read(k, next); }
  void drop(uint32_t k) { c_[core(k)]->drop(k); }
  bool within(uint64_t limit) const {
    return std::all_of(c_.begin(), c_.end(), [&](auto& c) { return c->bytes() <= limit / c_.size(); });
  }

 private:
  Links links_;
  std::vector<std::unique_ptr<Cache>> c_;
};

}  // namespace cachesim
