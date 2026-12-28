#include "osd/health.h"

#include <poll.h>
#include <pthread.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <deque>
#include <map>
#include <memory>

#include "include/ceph_assert.h"

namespace nvosd::osd {

HungRule::Core HungRule::Core::read(const rt::IoSign& s) {
  constexpr auto relaxed = std::memory_order_relaxed;
  auto io = [](const rt::IoSign::Oldest& o) {
    return Io{o.sent.load(relaxed), o.kind.load(relaxed), o.off.load(relaxed), o.len.load(relaxed)};
  };
  Core c;
  // First: what the core did before this pass, the rest shows at least.
  c.loops = s.loops.load(std::memory_order_acquire);
  c.asleep = s.asleep.load(std::memory_order_acquire);
  c.io = io(s.io);
  c.flush = io(s.flush);
  c.last_answer = s.last_answer.load(relaxed);
  c.newest_answered = s.newest_answered.load(relaxed);
  c.blocked_kind = s.blocked_kind.load(relaxed);
  c.blocked = s.blocked.load(relaxed);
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

void HungRule::look(int64_t now, std::vector<Core> cores, int64_t late_after, bool cores_too) {
  if (cores_.size() != cores.size() || now - now_ > late_after) {
    since_ = now;
    seen_.clear();
    for (auto& c : cores) seen_.push_back({now, now, now, c.loops});
  } else {
    for (size_t i = 0; i < cores.size(); ++i) {
      const Core &c = cores[i], &was = cores_[i];
      Seen& s = seen_[i];
      if (c.loops != was.loops || c.asleep || c.blocked != was.blocked || c.blocked || c.last_answer != was.last_answer)
        s.moved = now;
      // Asleep since the last look, in one and the same pass: an answer from before that
      // would have woken it. (Not if it is asleep only now: it says so before it looks.)
      if (c.asleep && was.asleep && c.loops == was.loops) s.taken = now_;
      if (c.loops - s.loops >= 2) {
        s.taken = std::max(s.taken, s.mark);
        s.loops = c.loops;
      }
      if (c.loops == s.loops) s.mark = now;
    }
  }
  if (cores_too && !cores_too_)
    for (auto& s : seen_) s.moved = now;
  cores_too_ = cores_too;
  now_ = now;
  cores_ = std::move(cores);
}

int64_t HungRule::newest_answered() const {
  int64_t t = 0;
  for (auto& c : cores_) t = std::max(t, c.newest_answered);
  return t;
}

std::optional<HungRule::Hung> HungRule::hung(int64_t limit, int64_t flush_limit) const {
  const int64_t newest = newest_answered();
  int64_t last = since_;
  for (auto& c : cores_) last = std::max(last, c.last_answer);
  std::optional<Hung> worst;
  // `io` had no answer at `known`, the last time that says something.
  auto check = [&](unsigned core, const Core::Io& io, int64_t known, Hung::Why silence, Hung::Why overtaken) {
    if (!io.sent) return;
    const int64_t from = std::max(io.sent, since_);
    std::optional<Hung::Why> why;
    if (known - std::max(from, last) >= limit) why = silence;
    else if (std::min(newest, known) - from >= (io.kind == rt::IoKind::kFlush ? flush_limit : limit)) why = overtaken;
    if (why && (!worst || now_ - io.sent > worst->age)) worst = Hung{*why, core, io, now_ - io.sent};
  };
  for (unsigned i = 0; i < cores_.size(); ++i) {
    const Core& c = cores_[i];
    check(i, c.io, seen_[i].taken, Hung::kSilence, Hung::kOvertaken);
    check(i, c.flush, seen_[i].taken, Hung::kSilence, Hung::kOvertaken);
    check(i, {c.blocked, c.blocked_kind}, now_, Hung::kBlocked, Hung::kBlocked);
    if (const int64_t still = now_ - seen_[i].moved; cores_too_ && still >= limit && (!worst || still > worst->age))
      worst = Hung{Hung::kCore, i, {}, still};
  }
  return worst;
}

Health::Change Health::look(int64_t now, std::vector<HungRule::Core> cores, const Limits& l, bool cores_too) {
  rule_.look(now, std::move(cores), l.late(), cores_too);
  if (l.end && !ended_)
    if (auto h = rule_.hung(l.end, l.end)) {
      why_ = *h;
      healthy_ = may_boot_ = false;
      ended_ = true;
      return Change::kEnd;
    }
  if (ended_) return Change::kNone;
  auto h = l.unhealthy ? rule_.hung(l.unhealthy, l.flush()) : std::nullopt;
  if (h) {
    why_ = *h;
    may_boot_ = false;
    if (!healthy_) return Change::kNone;
    healthy_ = false;
    since_ = now;
    wait_ = l.unhealthy;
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
    // (A third of the time without an answer is no good sign. Nor is a flush that was
    // overtaken for all of it, though it may take longer: we would be up only until it has.)
    if (l.unhealthy && rule_.hung(std::max<int64_t>(l.unhealthy / 3, 1), l.unhealthy)) good_since_ = now;
    may_boot_ = rule_.newest_answered() - good_since_ >= std::min(wait_, l.unhealthy) || !l.unhealthy;
  }
  return c;
}

HealthWatch::Env HealthWatch::alone(const std::string& who, std::function<Health::Limits()> limits, int fd) {
  return {.limits = std::move(limits),
          .tell = [who, fd](const std::string& what, bool) { say(who + what, std::chrono::seconds(0), fd); },
          .end = [who, fd](const std::string& what) {
            end_hung([] {}, who + what + kStopping, std::chrono::seconds(10), fd);
          }};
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
    // The time first: what the cores show is from then or later.
    const int64_t now = rt::IoSign::ns(std::chrono::steady_clock::now());
    std::vector<HungRule::Core> cores;
    for (auto* s : cores_) cores.push_back(HungRule::Core::read(*s));
    const auto c = h.look(now, std::move(cores), limits, cores_count_);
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

bool say(const std::string& line, std::chrono::milliseconds max, int fd) {
  struct Log {
    std::mutex lock;
    std::condition_variable written;
    std::deque<std::string> lines;
    uint64_t in = 0, out = 0;  // lines so far
    bool writing = false;
  };
  // Never freed: a thread may be stuck with it when the process ends.
  static auto& logs = *new std::map<int, Log>;
  static auto& logs_lock = *new std::mutex;
  Log* log;
  {
    std::lock_guard l(logs_lock);
    log = &logs[fd];
  }
  std::unique_lock l(log->lock);
  constexpr size_t kMost = 100;  // (nobody reads them: the first ones say why)
  if (log->lines.size() >= kMost) return false;
  log->lines.push_back(line + "\n");
  const uint64_t mine = ++log->in;
  if (!log->writing) {
    log->writing = true;
    std::thread([log, fd] {
      std::unique_lock l(log->lock);
      while (!log->lines.empty()) {
        const std::string s = std::move(log->lines.front());
        log->lines.pop_front();
        l.unlock();
        for (size_t at = 0; at < s.size();) {
          const ssize_t n = ::write(fd, s.data() + at, s.size() - at);
          if (n > 0) at += size_t(n);
          if (n >= 0 || errno == EINTR) continue;
          if (errno != EAGAIN) break;
          pollfd p{fd, POLLOUT, 0};  // (Ceph's log makes a stderr that is a pipe non-blocking)
          ::poll(&p, 1, -1);
        }
        l.lock();
        ++log->out;
        log->written.notify_all();
      }
      log->writing = false;
    }).detach();
  }
  return log->written.wait_for(l, max, [&] { return log->out >= mine; });
}

void end_hung(const std::function<void()>& mark_down, const std::string& why, std::chrono::milliseconds max, int fd) {
  std::thread([max] {
    std::this_thread::sleep_for(max);
    _exit(1);
  }).detach();
  mark_down();
  say(why, std::chrono::seconds(1), fd);
  ceph_abort_msg("the disk does not answer, or a core stands still");
}

}  // namespace nvosd::osd
