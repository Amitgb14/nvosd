// Writes that clients may send again after an interval change (#131).
//
// A write that was applied, but whose client did not hear of it, is known by its request
// id in the PG log when it comes again. But first all of the client's older writes come
// again, and new ones of others. If these are more than the log holds, its entry would be
// trimmed before it is looked up, and it would be applied twice. (Ceph's dups do not help:
// they reach back osd_pg_log_dups_tracked versions, the log included.)
//
// So the primary does not trim the entries of clients that may not have sent all again.
// What it trims its replicas trim, so the entries are on every OSD's disk: after a
// restart, or with another primary, they are found in the log and held anew.
//
// A client sends its unanswered writes again in the order of their tids, and only then
// new ones (Objecter::handle_osd_map(), ceph's kernel client too). So when one with the
// tid of its last entry, or a later one, is looked up in the log, the others were.
#pragma once

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <set>
#include <unordered_map>
#include <utility>

#include "osd/osd_types.h"

namespace nvosd::osd {

template <typename Conn>
class Resent {
 public:
  using Time = std::chrono::steady_clock::time_point;
  using Duration = std::chrono::steady_clock::duration;
  using ConnRef = std::shared_ptr<Conn>;
  // An answer that was sent so long ago has arrived, if the connection is still open;
  // surely so for a client that has nothing under way.
  static constexpr auto kArrived = std::chrono::seconds(30);
  // The answer to a write that was found in the log can be lost, too. It is known for so
  // long. (No longer: after each change a busy client has such writes, and all that come
  // meanwhile are held with them.)
  static constexpr auto kFound = std::chrono::seconds(2);

  // The PG is active, with this log (a list of pg_log_entry_t). wait: how long a client
  // is waited for of which nothing comes.
  template <typename Log>
  void begin(const Log& log, Time now, Duration wait) {
    wait_ = wait;
    given_up_ = false;
    std::map<Client, Open> were = std::exchange(open_, {});
    oldest_.clear();
    std::unordered_map<ClientTid, eversion_t, Hash> owed;  // their entries, if still there
    for (auto& [c, o] : were)
      for (auto& [tid, conn] : o.owed) owed.emplace(ClientTid{c, tid}, eversion_t());
    for (auto& e : log) {
      if (!of_client(e.reqid)) continue;
      const Client c = client(e.reqid);
      auto [it, first] = open_.try_emplace(c);  // (the log is in the order of versions)
      if (first) it->second.oldest = e.version, it->second.until = now + wait;
      it->second.last = std::max(it->second.last, e.reqid.tid);
      if (!owed.empty())
        if (auto i = owed.find({c, e.reqid.tid}); i != owed.end()) i->second = e.version;
    }
    for (auto& [c, o] : were)
      for (auto& [tid, conn] : o.owed)
        if (owed.at({c, tid}) != eversion_t()) open_.at(c).owed.emplace(tid, conn);
    // One that was idle: the last answer of this OSD, the primary before, has arrived.
    for (auto it = open_.begin(); it != open_.end();) {
      const bool idle = it->second.owed.empty() && was_idle(it->first, now);
      it = idle ? open_.erase(it) : std::next(it);
    }
    for (auto& [c, o] : open_) oldest_.emplace(o.oldest, c);
    std::erase_if(answered_, [](auto& a) { return gone(a.second.conn); });
    prune_at_ = 2 * answered_.size() + 64;
  }

  // The entries from here on are to stay; eversion_t::max(): none has to.
  eversion_t hold_from() const { return oldest_.empty() ? eversion_t::max() : oldest_.begin()->first; }
  bool holds() const { return !oldest_.empty(); }

  // A write is looked up in the log, and was there or not. sent_all(): whether its client
  // had nothing to hold back when it sent it (asked only if that matters).
  template <typename SentAll>
  void looked_up(const osd_reqid_t& r, bool there, Time now, SentAll sent_all) {
    if (open_.empty()) return;
    auto it = open_.find(client(r));
    if (it == open_.end()) return;
    Open& o = it->second;
    o.owed.erase(r.tid);
    o.until = std::max(o.until, now + wait_);
    if (there) o.keep = now + kFound;
    if (r.tid >= o.last && !o.came && sent_all()) o.came = true;
    if (o.came && o.owed.empty() && now >= o.keep) close(it);
  }
  // A write that is in the log at v is dropped, not looked up: its client sends it again,
  // perhaps after later ones for other objects.
  void dropped(const osd_reqid_t& r, eversion_t v, const ConnRef& conn, Time now) {
    if (given_up_ || !of_client(r)) return;
    auto [it, added] = open_.try_emplace(client(r));
    Open& o = it->second;
    if (added || v < o.oldest) {
      if (!added) oldest_.erase({o.oldest, it->first});
      o.oldest = v;
      oldest_.emplace(v, it->first);
    }
    if (added) o.last = r.tid;
    o.until = std::max(o.until, now + wait_);
    o.owed[r.tid] = conn;
  }

  // The answer to a client's write is sent, by us alone.
  void answered(const osd_reqid_t& r, const ConnRef& conn, Time now) {
    if (!of_client(r)) return;
    if (answered_.size() >= prune_at_) {
      std::erase_if(answered_, [](auto& a) { return gone(a.second.conn); });
      prune_at_ = 2 * answered_.size() + 64;
    }
    auto& a = answered_[client(r)];
    a.conn = conn;
    a.at = now;
  }
  // It is not, or we cannot know that it arrived.
  void unanswered(const osd_reqid_t& r) { answered_.erase(client(r)); }

  // Now and then. paused: clients hold back writes that they have not sent again.
  void tick(Time now, bool paused) {
    for (auto it = open_.begin(); it != open_.end();) {
      auto next = std::next(it);
      Open& o = it->second;
      if (paused) o.until = std::max(o.until, now + wait_);
      // On its new connection it sends all again.
      if (!o.owed.empty() && std::all_of(o.owed.begin(), o.owed.end(), [](auto& w) { return gone(w.second); })) {
        o.owed.clear();
        o.came = false;
        o.until = now + wait_;
      }
      if (o.owed.empty() && now >= o.keep && (o.came || now >= o.until)) close(it);
      it = next;
    }
  }
  // Too many: first those that have sent all again go.
  void let_answered_go() {
    for (auto it = open_.begin(); it != open_.end();) {
      auto next = std::next(it);
      if (it->second.came && it->second.owed.empty()) close(it);
      it = next;
    }
  }
  // How many clients are waited for, and how many writes that were dropped.
  std::pair<size_t, size_t> waits_for() const {
    size_t n = 0;
    for (auto& [c, o] : open_) n += o.owed.size();
    return {open_.size(), n};
  }
  // Too many, or no room for them: as without all this, until the next interval.
  void give_up() {
    open_.clear();
    oldest_.clear();
    given_up_ = true;
  }
  // Another OSD is the primary now, or nobody.
  void clear() {
    open_.clear();
    oldest_.clear();
    answered_.clear();
  }

 private:
  using Client = std::pair<entity_name_t, int32_t>;
  using ClientTid = std::pair<Client, ceph_tid_t>;
  struct Hash {
    size_t operator()(const Client& c) const {
      return std::hash<int64_t>()(c.first.num() * 31 + c.first.type() * 7 + c.second);
    }
    size_t operator()(const ClientTid& c) const { return (*this)(c.first) * 1000003 + c.second; }
  };
  struct Open {
    ceph_tid_t last = 0;
    eversion_t oldest;
    Time until{};  // it is gone, if nothing comes
    Time keep{};
    bool came = false;                             // one with `last` or a later one
    std::map<ceph_tid_t, std::weak_ptr<Conn>> owed;  // but these were dropped
  };
  struct Answered {
    std::weak_ptr<Conn> conn;
    Time at{};
  };
  // (Not of an OSD: snapshot trimming; nor of nobody: objects that are given up.)
  static bool of_client(const osd_reqid_t& r) { return r.name.type() && !r.name.is_osd(); }
  static Client client(const osd_reqid_t& r) { return {r.name, r.inc}; }
  static bool gone(const std::weak_ptr<Conn>& w) {
    const auto c = w.lock();
    return !c || c->closed();
  }
  bool was_idle(const Client& c, Time now) const {
    const auto a = answered_.find(c);
    return a != answered_.end() && now - a->second.at >= kArrived && !gone(a->second.conn);
  }
  void close(typename std::map<Client, Open>::iterator it) {
    oldest_.erase({it->second.oldest, it->first});
    open_.erase(it);
  }

  std::map<Client, Open> open_;
  std::set<std::pair<eversion_t, Client>> oldest_;  // of open_
  std::unordered_map<Client, Answered, Hash> answered_;
  size_t prune_at_ = 64;
  Duration wait_{};
  bool given_up_ = false;
};

// Of the oldest `most` entries of the log, how many are before `from`.
template <typename Log>
uint64_t entries_before(const Log& log, eversion_t from, uint64_t most) {
  if (from == eversion_t::max()) return most;
  uint64_t n = 0;
  for (auto it = log.begin(); n < most && it != log.end() && it->version < from; ++it) ++n;
  return n;
}

}  // namespace nvosd::osd
