#include "osd/health.h"

#include <pthread.h>

#include <cstdio>

namespace nvosd::osd {

HungRule::Core HungRule::Core::read(const rt::IoSign& s) {
  constexpr auto relaxed = std::memory_order_relaxed;
  auto io = [](const rt::IoSign::Oldest& o) {
    return Io{o.sent.load(relaxed), o.kind.load(relaxed), o.off.load(relaxed), o.len.load(relaxed)};
  };
  Core c;
  c.io = io(s.io);
  c.flush = io(s.flush);
  c.last_answer = s.last_answer.load(relaxed);
  c.newest_answered = s.newest_answered.load(relaxed);
  c.blocked_kind = s.blocked_kind.load(relaxed);
  c.blocked = s.blocked.load(relaxed);
  c.loops = s.loops.load(relaxed);
  c.asleep = s.asleep.load(relaxed);
  return c;
}

std::string HungRule::Hung::text() const {
  char b[200];
  const double s = double(age) / 1e9;
  const char* k = rt::name(io.kind);
  switch (why) {
    case kSilence:
    case kOvertaken:
      if (io.kind == rt::IoKind::kFlush)
        std::snprintf(b, sizeof b, "a flush of the disk has had no answer for %.1f s", s);
      else
        std::snprintf(b, sizeof b, "a %s of %llu bytes at %llu of the disk has had no answer for %.1f s", k,
                      (unsigned long long)io.len, (unsigned long long)io.off, s);
      return std::string(b) + (why == kSilence ? ", nor has any other I/O" : ", but later I/O has") + " (core " +
             std::to_string(core) + ")";
    case kBlocked:
      std::snprintf(b, sizeof b, "core %u waits in a %s of the disk for %.1f s", core, k, s);
      return b;
    case kCore: std::snprintf(b, sizeof b, "core %u has stood still for %.1f s", core, s); return b;
  }
  return "";
}

void HungRule::look(int64_t now, std::vector<Core> cores, int64_t late_after) {
  if (cores_.empty() || now - now_ > late_after) {
    since_ = now;
    moved_.assign(cores.size(), now);
    runs_.assign(cores.size(), now);
  } else {
    for (size_t i = 0; i < cores.size(); ++i)
      if (cores[i].asleep || cores[i].loops != cores_[i].loops) {
        if (now - moved_[i] > late_after) runs_[i] = now;
        moved_[i] = now;
      }
  }
  now_ = now;
  cores_ = std::move(cores);
}

std::optional<HungRule::Hung> HungRule::hung(int64_t limit, int64_t flush_limit, bool cores_too) const {
  int64_t last = since_, newest = 0;
  for (auto& c : cores_) {
    last = std::max(last, c.last_answer);
    newest = std::max(newest, c.newest_answered);
  }
  std::optional<Hung> worst;
  auto found = [&](Hung h) {
    if (!worst || h.age > worst->age) worst = h;
  };
  for (unsigned i = 0; i < cores_.size(); ++i) {
    const Core& c = cores_[i];
    if (c.blocked && now_ - std::max(c.blocked, since_) >= limit)
      found({Hung::kBlocked, i, {c.blocked, c.blocked_kind}, now_ - c.blocked});
    for (auto* io : {&c.io, &c.flush}) {
      if (!io->sent) continue;
      const int64_t from = std::max(io->sent, runs_[i]);
      // (moved_: a core that does not run has not taken its answers either.)
      if (moved_[i] - std::max(from, last) >= limit)
        found({Hung::kSilence, i, *io, now_ - io->sent});
      else if (newest - from >= (io == &c.flush ? flush_limit : limit))
        found({Hung::kOvertaken, i, *io, now_ - io->sent});
    }
    if (cores_too && !c.blocked && now_ - moved_[i] >= limit) found({Hung::kCore, i, {}, now_ - moved_[i]});
  }
  return worst;
}

Health::Change Health::look(int64_t now, std::vector<HungRule::Core> cores, const Limits& l, bool cores_too) {
  rule_.look(now, std::move(cores), l.late());
  if (l.end && !ended_)
    if (auto h = rule_.hung(l.end, l.end, cores_too)) {
      why_ = *h;
      healthy_ = may_boot_ = false;
      ended_ = true;
      return Change::kEnd;
    }
  if (ended_) return Change::kNone;
  auto h = l.unhealthy ? rule_.hung(l.unhealthy, l.flush(), cores_too) : std::nullopt;
  if (h) {
    why_ = *h;
    may_boot_ = false;
    if (!healthy_) return Change::kNone;
    healthy_ = false;
    since_ = now;
    ++times_;
    return Change::kUnhealthy;
  }
  Change c = Change::kNone;
  if (!healthy_) {
    healthy_ = true;
    good_since_ = now;
    lasted_ = now - since_;
    c = Change::kHealthy;
  }
  if (!may_boot_) {
    // (A third of the time without an answer is no good sign.)
    if (l.unhealthy && rule_.hung(std::max<int64_t>(l.unhealthy / 3, 1), l.flush(), cores_too)) good_since_ = now;
    may_boot_ = now - good_since_ >= l.unhealthy;
  }
  return c;
}

HealthWatch::HealthWatch(std::vector<const rt::IoSign*> cores, Env env)
    : cores_(std::move(cores)), env_(std::move(env)), thread_([this] { run(); }) {
  pthread_setname_np(thread_.native_handle(), "nvosd-health");
}

void HealthWatch::stop() {
  {
    std::lock_guard l(lock_);
    stopping_ = true;
  }
  wake_.notify_all();
  if (thread_.joinable()) thread_.join();
}

void HealthWatch::run() {
  Health h;
  auto times = [&] { return h.times() == 1 ? std::string() : " (" + std::to_string(h.times()) + " times since the start)"; };
  std::unique_lock l(lock_);
  while (!stopping_) {
    const Health::Limits limits = env_.limits();
    l.unlock();
    std::vector<HungRule::Core> cores;
    for (auto* s : cores_) cores.push_back(HungRule::Core::read(*s));
    const auto c = h.look(rt::IoSign::ns(std::chrono::steady_clock::now()), std::move(cores), limits, cores_count_);
    healthy_ = h.healthy();
    may_boot_ = h.may_boot();
    times_ = h.times();
    if (c == Health::Change::kUnhealthy)
      env_.tell(h.why().text() + ": no heartbeats are answered until it goes on" + times(), true);
    if (c == Health::Change::kHealthy) {
      char b[80];
      std::snprintf(b, sizeof b, "the disk answers again, after %.1f s without heartbeats", double(h.lasted()) / 1e9);
      env_.tell(b + times(), false);
    }
    if (c == Health::Change::kEnd) env_.end(h.why().text());
    l.lock();
    wake_.wait_for(l, std::chrono::nanoseconds(limits.every()), [&] { return stopping_; });
  }
}

}  // namespace nvosd::osd
