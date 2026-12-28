#include "net/session.h"

#include "include/random.h"
#include "net/msgr2.h"

namespace nvosd::net {

namespace {
uint64_t random_cookie(uint64_t max = ~0ull) {
  return ceph::util::generate_random_number<uint64_t>(1, max);
}
}  // namespace

// ------------------------------------------------------------ OutSession

OutSession::OutSession(unsigned slot, bool offer) : slot_(slot), offer_(offer) { renew(); }

void OutSession::renew() {
  q_.clear();
  last_ = 0;
  cookie_ = uint64_t(slot_ & 0xffff) << 48 | random_cookie((1ull << 48) - 1);
  peer_cookie_ = 0;
}

void OutSession::send(ceph::ref_t<Message> m) {
  auto c = conn_.lock();
  const bool open = c && !c->closed();
  if (open && !c->lossless()) {
    c->send(std::move(m));
    return;
  }
  q_.push_back(m);
  ++last_;
  if (open) c->transmit(m.get(), last_);
}

void OutSession::attach(const std::shared_ptr<Msgr2Conn>& c) {
  conn_ = c;
  c->write_at_once();
  if (!c->lossless()) {
    last_ = 0;
    for (auto& m : std::exchange(q_, {})) c->send(std::move(m));
    return;
  }
  // (Nothing leaves q_ meanwhile: acks are read later. A write may fail.)
  for (size_t i = 0; i < q_.size() && !c->closed(); ++i) c->transmit(q_[i].get(), first() + i);
}

bool OutSession::acked(uint64_t seq) {
  if (seq > last_) return false;
  while (!q_.empty() && first() <= seq) {
    q_.pop_front();
    ++progress_;
  }
  return true;
}

// ------------------------------------------------------------ InSessions

// s.m is held.
InSessions::Grant InSessions::take(InSession& s, const Attempt& a,
                                   const std::shared_ptr<Msgr2Conn>& c) {
  s.global_seq = a.global_seq;
  s.owner = c.get();
  // (close() only posts if the old one is on another reactor.)
  if (auto old = std::exchange(s.conn, c).lock()) old->close();
  return {Result::kOk, nullptr, s.in_seq, s.my_cookie, s.features};
}

InSessions::Grant InSessions::open(const Attempt& a, uint64_t features,
                                   const std::shared_ptr<Msgr2Conn>& c) {
  std::shared_ptr<InSession> s;
  {
    std::lock_guard l(m_);
    s = sessions_[key(a)].s;
  }
  std::lock_guard l(s->m);
  if (a.global_seq <= s->global_seq) return {};
  s->cookie = a.cookie;
  s->my_cookie = random_cookie();
  s->in_seq = 0;
  s->features = features;
  auto g = take(*s, a, c);
  g.session = s;
  return g;
}

InSessions::Grant InSessions::resume(const Attempt& a, uint64_t my_cookie,
                                     const std::shared_ptr<Msgr2Conn>& c) {
  std::shared_ptr<InSession> s;
  {
    std::lock_guard l(m_);
    auto it = sessions_.find(key(a));
    if (it == sessions_.end()) return {Result::kUnknown};
    s = it->second.s;
  }
  std::lock_guard l(s->m);
  if (a.global_seq <= s->global_seq) return {};
  if (a.cookie != s->cookie || my_cookie != s->my_cookie) return {Result::kUnknown};
  auto g = take(*s, a, c);
  g.session = s;
  return g;
}

void InSessions::trim(const std::function<bool(int, const entity_addr_t&)>& current,
                      Clock::time_point now) {
  std::lock_guard l(m_);
  for (auto it = sessions_.begin(); it != sessions_.end();) {
    auto& e = it->second;
    // A connection holds its session, until it is gone.
    if (e.s.use_count() > 1 || current(std::get<0>(it->first), std::get<1>(it->first))) {
      e.idle_since = {};
    } else if (e.idle_since == Clock::time_point{}) {
      e.idle_since = now;
    } else if (now - e.idle_since >= kKeep) {
      it = sessions_.erase(it);
      continue;
    }
    ++it;
  }
}

size_t InSessions::size() const {
  std::lock_guard l(m_);
  return sessions_.size();
}

}  // namespace nvosd::net
