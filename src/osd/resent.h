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
// new ones (Objecter::handle_osd_map(), ceph's kernel client too). The same when it has a
// new connection. The rule, for each client with entries in the log, and its connection:
//
//   It is done when a write came over the connection that is open now, sent with a map of
//   this interval, with the tid of its last entry or a later one, and it is owed nothing.
//
// Owed are those up to that tid which came, but were dropped, or whose answer is not sent, or
// was sent just now. When the connection is gone, all begins again for the client. A copy
// that was sent with an older map says only that a newer copy is to come. And of several copies
// of a write the one that was sent last counts, as its client ignores the answers to the others:
// they may come in between, as each waits for the map that it was sent with.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <unordered_map>
#include <utility>

#include "osd/osd_types.h"

namespace nvosd::osd {

// Conn: closed(), all_sent(), and number(), which is higher for a client's later one.
template <typename Conn, typename Object>
class Resent {
 public:
  using Time = std::chrono::steady_clock::time_point;
  using Duration = std::chrono::steady_clock::duration;
  using ConnRef = std::shared_ptr<Conn>;
  // An answer that left so long ago has arrived, if the connection is still open. (A guess:
  // nothing tells us. No longer, as after each change a busy client is owed answers, and
  // all that others write meanwhile is held with them.)
  static constexpr auto kArrives = std::chrono::seconds(2);
  static inline Duration arrives = kArrives;
  // The same where it costs nothing to be surer: a client that has nothing under way.
  static constexpr auto kIdle = std::chrono::seconds(30);
  static inline Duration idle = kIdle;  // (tests of an OSD do not wait so long)
  // A client that has unanswered writes sends them again so soon after a change, or has a reason not to.
  static constexpr auto kSoon = std::chrono::seconds(5);
  static inline Duration soon = kSoon;

  // The PG is active in the interval that began with the map `since`, with this log (a list
  // of pg_log_entry_t). wait: how long we wait for a client of which nothing comes, and for
  // a write that it owes us.
  template <typename Log>
  void begin(const Log& log, uint32_t since, Time now, Duration wait) {
    wait_ = wait;
    since_ = since;
    began_ = now;
    std::map<Client, Open> were = std::exchange(open_, {});
    oldest_.clear();
    newest_.clear();
    // Those that were dropped: the client sends them when it may go on, perhaps after
    // later ones. (One that ran runs again here, and is dropped then if its client has to keep it.) All others come in their order.
    std::unordered_map<ClientTid, Write*, Hash> kept;
    for (auto& [c, o] : were)
      if (!gone(o))
        for (auto& [tid, w] : o.owed)
          if (w.state == Write::kDropped) kept.emplace(ClientTid{c, tid}, &w);
    auto keep = [&](Open& o, const ClientTid& id, const Write& w) {
      const Open& was = were.at(id.first);
      o.conn = was.conn;
      o.number = was.number;
      o.owed[id.second] = {w.object, Write::kDropped, now, w.attempt, w.has_entry};
    };
    for (auto& e : log) {
      if (!of_client(e.reqid)) continue;
      const Client c = client(e.reqid);
      auto [it, first] = open_.try_emplace(c);  // (the log is in the order of versions)
      Open& o = it->second;
      if (first) o.oldest = e.version, o.until = now + wait;
      o.last = std::max(o.last, e.reqid.tid);
      o.newest = e.version;
      if (kept.empty()) continue;
      if (auto k = kept.find({c, e.reqid.tid}); k != kept.end()) {
        keep(o, k->first, *k->second);
        kept.erase(k);
      }
    }
    // Not in the log yet, but an earlier copy is here that runs now.
    for (auto& [id, w] : kept) {
      if (!w->has_entry) continue;
      auto [it, first] = open_.try_emplace(id.first);
      Open& o = it->second;
      if (first) o.oldest = log.empty() ? eversion_t() : log.back().version, o.until = now + wait;
      o.last = std::max(o.last, id.second);
      o.newest = eversion_t::max();
      keep(o, id, *w);
    }
    // One that was idle: the last answer of this OSD, the primary before, has arrived. (If a write
    // of its was under way, that runs again now, with its older map, and opens it. Only ops that
    // waited longer run before, and osd_client_message_cap keeps these below what a log holds.)
    for (auto it = open_.begin(); it != open_.end();) {
      const bool idle = it->second.owed.empty() && was_idle(it->first, now);
      it = idle ? open_.erase(it) : std::next(it);
    }
    for (auto& [c, o] : open_) oldest_.emplace(o.oldest, c), newest_.emplace(o.newest, c);
    prune();
  }

  // The entries from here on are to stay; eversion_t::max(): none has to.
  eversion_t hold_from() const { return oldest_.empty() ? eversion_t::max() : oldest_.begin()->first; }
  bool holds() const { return !oldest_.empty(); }
  // The log ends after `to` now. Nothing is left to hold for a client whose entries are all gone,
  // but for one that is owed something: a copy of it can be here that gets an entry yet.
  void trimmed(eversion_t to) {
    while (!newest_.empty() && newest_.begin()->first <= to) {
      const auto it = open_.find(newest_.begin()->second);
      if (it->second.owed.empty()) close(it);
      else may_get_one(it);
    }
  }
  // A client sends its writes again now, or it is so soon after the change that all may be about to.
  // Else there are only clients that might come.
  bool sending(Time now) const {
    return holds() && (now - began_ < soon || std::any_of(open_.begin(), open_.end(), [](auto& c) {
             const Open& o = c.second;
             return !o.owed.empty() || o.old_copy || (o.number && !gone(o));
           }));
  }
  // Sent before this interval: its client sends it again.
  bool is_old(uint32_t epoch) const { return epoch < since_; }

  // A write is looked up in the log. at: its entry, or if it is not there, the log's head:
  // it may get one after that. epoch: of the client's map. attempt: which copy it is
  // (the client counts them, and ignores the answers to older ones). sent_all(): whether its
  // client had nothing to hold back when it sent it (asked only if that matters).
  template <typename SentAll>
  void looked_up(const osd_reqid_t& r, eversion_t at, const Object& object, uint32_t epoch, int attempt,
                 const ConnRef& conn, Time now, SentAll sent_all) {
    if (!of_client(r)) return;
    auto it = open_.find(client(r));
    if (is_old(epoch)) {
      // Until it has the new map. But if it never gets it: not for ever, whatever it writes.
      Open& o = open(client(r), at, began_)->second;
      o.last = std::max(o.last, r.tid);
      o.came = false;
      o.old_copy = true;
      return;
    }
    if (it == open_.end() || !over(it->second, conn, now)) return;
    Open& o = it->second;
    if (r.tid <= o.last) owes(o, r.tid, {object, Write::kRuns, now, attempt});
    if (r.tid >= o.last && !o.came && sent_all()) o.came = true;
    o.last = std::max(o.last, r.tid);
    o.until = std::max(o.until, now + wait_);
    // (Not settle(): that goes over all it is owed, and this is for each write.)
    if (done(o, now)) close(it);
    else may_get_one(it);
  }
  // A write is dropped, not looked up: its client sends it again, perhaps after later ones
  // for other objects. at: its entry in the log; the log's head, if it has none, but a copy of
  // it runs and may get one; or nothing.
  void dropped(const osd_reqid_t& r, std::optional<eversion_t> at, const Object& object, int attempt,
               const ConnRef& conn, Time now) {
    if (!of_client(r) || conn->closed()) return;
    auto it = open_.find(client(r));
    // (Without either: one with an older map may have been here, and be under way.)
    if (!at && (it == open_.end() || r.tid > it->second.last)) return;
    if (at) it = open(client(r), *at, now);
    Open& o = it->second;
    if (!over(o, conn, now)) return;
    o.last = std::max(o.last, r.tid);
    owes(o, r.tid, {object, Write::kDropped, now, attempt, at.has_value()});
  }

  // The answer to a client's write is sent, by us alone. Or by the replicas: over connections
  // that we do not see, so it does not show that the client was idle.
  void answered(const osd_reqid_t& r, int attempt, const ConnRef& conn, Time now, bool by_us = true) {
    if (!of_client(r)) return;
    if (answered_.size() >= prune_at_) prune();
    if (by_us) answered_[client(r)] = {conn, now};
    else answered_.erase(client(r));
    const auto it = open_.find(client(r));
    if (it == open_.end() || it->second.conn.lock() != conn) return;
    if (auto w = it->second.owed.find(r.tid); w != it->second.owed.end() && w->second.state == Write::kRuns &&
                                                    w->second.attempt == attempt)
      w->second.state = Write::kAnswered, w->second.since = now;
  }

  // Now and then. paused: clients hold back writes that they have not sent again.
  // keeps(conn, object, tid): the client still has to keep a write that was dropped.
  // refused(conn): it may write no more (blocklisted).
  template <typename Keeps, typename Refused>
  void tick(Time now, bool paused, Keeps keeps, Refused refused) {
    for (auto it = open_.begin(); it != open_.end();) {
      auto next = std::next(it);
      Open& o = it->second;
      const ConnRef conn = o.conn.lock();
      if (paused) o.until = std::max(o.until, now + wait_);
      if (conn)
        for (auto& [tid, w] : o.owed)
          if (w.state == Write::kDropped && (paused || keeps(conn, w.object, tid))) w.since = now;
      if (conn && refused(conn)) close(it);
      else settle(it, now);
      it = next;
    }
  }
  // How many clients are waited for, and how many writes that came and are owed.
  std::pair<size_t, size_t> waits_for() const {
    size_t n = 0;
    for (auto& [c, o] : open_) n += o.owed.size();
    return {open_.size(), n};
  }
  // Another OSD is the primary now, or nobody.
  void clear() {
    open_.clear();
    oldest_.clear();
    newest_.clear();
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
  struct Write {
    Object object;
    enum State { kDropped, kRuns, kAnswered } state = kDropped;
    Time since{};
    int attempt = 0;        // of the copy that was sent last
    bool has_entry = true;  // in the log, or it may get one: another copy is here
  };
  struct Open {
    ceph_tid_t last = 0;
    eversion_t oldest, newest;  // its entries; newest is max() while it may still get one
    Time until{};               // it is gone, if nothing comes
    std::weak_ptr<Conn> conn;   // that its writes came over
    uint64_t number = 0;        // its number; 0: none came yet
    bool old_copy = false;      // one from before the change came: its client is there
    bool came = false;          // one with `last` or a later one, over conn
    std::map<ceph_tid_t, Write> owed;
  };
  struct Answered {
    std::weak_ptr<Conn> conn;
    Time at{};
  };
  using It = typename std::map<Client, Open>::iterator;

  // (Not of an OSD: snapshot trimming; nor of nobody: objects that are given up.)
  static bool of_client(const osd_reqid_t& r) { return r.name.type() && !r.name.is_osd(); }
  static Client client(const osd_reqid_t& r) { return {r.name, r.inc}; }
  static bool gone(const std::weak_ptr<Conn>& w) {
    const auto c = w.lock();
    return !c || c->closed();
  }
  static bool gone(const Open& o) { return o.number && gone(o.conn); }
  static bool all_sent(const std::weak_ptr<Conn>& w) {
    const auto c = w.lock();
    return c && c->all_sent();
  }
  bool was_idle(const Client& c, Time now) const {
    const auto a = answered_.find(c);
    return a != answered_.end() && now - a->second.at >= idle && !gone(a->second.conn) && all_sent(a->second.conn);
  }
  void prune() {
    std::erase_if(answered_, [](auto& a) { return gone(a.second.conn); });
    prune_at_ = 2 * answered_.size() + 64;
  }

  // The client is waited for, and the entries from `at` on stay.
  It open(const Client& c, eversion_t at, Time now) {
    auto [it, added] = open_.try_emplace(c);
    Open& o = it->second;
    if (added || at < o.oldest) {
      if (!added) oldest_.erase({o.oldest, c});
      o.oldest = at;
      oldest_.emplace(at, c);
    }
    if (added) newest_.emplace(o.newest, c);
    may_get_one(it);
    o.until = std::max(o.until, now + wait_);
    return it;
  }
  void may_get_one(It it) {
    Open& o = it->second;
    if (o.newest == eversion_t::max()) return;
    newest_.erase({o.newest, it->first});
    newest_.emplace(o.newest = eversion_t::max(), it->first);
  }
  // Unless a later copy of it is known.
  static void owes(Open& o, ceph_tid_t tid, Write w) {
    const auto [it, added] = o.owed.try_emplace(tid, w);
    if (!added && it->second.attempt <= w.attempt) it->second = std::move(w);
  }
  // It sends all again, as after an interval change.
  void anew(Open& o, Time now) {
    o.came = o.old_copy = false;
    o.owed.clear();
    o.conn.reset();
    o.number = 0;
    o.until = std::max(o.until, now + wait_);
  }
  // Something came over conn. False: over one that the client has given up.
  bool over(Open& o, const ConnRef& conn, Time now) {
    if (conn->closed() || conn->number() < o.number) return false;
    if (conn->number() > o.number) {
      if (o.number) anew(o, now);
      o.conn = conn;
      o.number = conn->number();
    }
    return true;
  }
  // Now and then: what it is owed no more, and whether it is done.
  void settle(It it, Time now) {
    Open& o = it->second;
    if (gone(o)) anew(o, now);
    // (Whatever a write waits for: not for ever.)
    std::erase_if(o.owed, [&](auto& w) {
      return now >= w.second.since + wait_ ||
             (w.second.state == Write::kAnswered && now >= w.second.since + arrives && all_sent(o.conn));
    });
    if (done(o, now)) close(it);
  }
  static bool done(const Open& o, Time now) { return o.owed.empty() && (o.came || now >= o.until); }
  void close(It it) {
    oldest_.erase({it->second.oldest, it->first});
    newest_.erase({it->second.newest, it->first});
    open_.erase(it);
  }

  std::map<Client, Open> open_;
  std::set<std::pair<eversion_t, Client>> oldest_, newest_;  // of open_
  std::unordered_map<Client, Answered, Hash> answered_;
  size_t prune_at_ = 64;
  Duration wait_{};
  uint32_t since_ = 0;
  Time began_{};
};

// How many of the oldest entries of the log may go, `most` at most: those before `from`.
// But `over` of them in any case: they are too many. (The oldest, whoever's they are. The
// others stay: they may be of a client that is waited for, too.)
template <typename Log>
uint64_t entries_to_trim(const Log& log, eversion_t from, uint64_t most, uint64_t over) {
  if (from == eversion_t::max()) return most;
  uint64_t n = 0;
  for (auto it = log.begin(); n < most && it != log.end() && it->version < from; ++it) ++n;
  return std::max(n, std::min(over, most));
}

// The entries of one PG's log that count for what an OSD may hold (OsdConfig::resent_entries):
// what the log has beyond its usual length, from an interval change on until it is trimmed,
// also if nobody is waited for any more. But not what it had before: an OSD that gets more
// PGs has shorter logs from then on, and all of them are too long at once.
class HeldCount {
 public:
  uint64_t held() const { return held_; }
  void begin(uint64_t length, uint64_t usual) {
    // (Of a log that another primary has held we cannot tell what is what: no more than as
    // much again as usual is taken for its own.)
    base_ = std::min(length - std::min(length, held_), 2 * usual);
    on_ = true;
    count(length, usual);
  }
  void count(uint64_t length, uint64_t usual) {
    base_ = std::max(usual, std::min(base_, length));
    held_ = on_ && length > base_ ? length - base_ : 0;
  }
  // We are not the primary.
  void end() { *this = {}; }

 private:
  uint64_t base_ = 0, held_ = 0;
  bool on_ = false;
};

// How many bytes of its log a PG may hold for clients, by the room in its store and its replicas'.
// The held part must not be what fills a store: from some 77% on writes stand still for room.
class HoldRoom {
 public:
  // Up to this fill for clients that send their writes again now; and for those that only might come,
  // which are the first to be let go.
  static constexpr double kSending = 0.75, kMaybe = 0.70;
  // What was let go is not held again before the store is below this.
  static constexpr double kAgain = 0.70;
  // A PG's share is a quarter of what is free for usual writes, divided by the PGs of the core
  // (room_share()). Of that so much is for the held part: 1/16 of what is free in all.
  static constexpr uint64_t kPart = 4;

  explicit HoldRoom(double up_to) : up_to_(up_to) {}
  // Now and then. full: Store::fullness(). share: the least of our own core and the replicas'. usual:
  // what a usual write takes, with less nothing is held. held: bytes that the PG holds now. known: false
  // if not all replicas have told us yet; one can be why something was let go.
  uint64_t look(double full, uint64_t share, uint64_t usual, uint64_t held, bool known = true) {
    const uint64_t room = share / kPart, may = full >= up_to_ || share < usual ? 0 : room;
    if (low_ && known && full < kAgain && room / 2 >= low_->room && may) low_.reset();
    if (low_) low_ = {std::min(low_->room, room), std::min(low_->may, may)};
    else if (held > may) low_ = {room, may};
    return low_ ? low_->may : may;
  }

 private:
  struct Low {
    uint64_t room, may;
  };
  double up_to_;
  std::optional<Low> low_;  // since something was let go: the least there was
};

// What an entry of a PG's log takes on the disk, about: the mean of those that were written lately.
class EntrySize {
 public:
  static constexpr uint64_t kBesideNames = 176;
  void add(uint64_t names) {
    bytes_ += kBesideNames + names;
    ++n_;
  }
  // The log has so many: what is no longer there is to count for less and less.
  void forget(uint64_t entries) {
    if (n_ > 2 * entries + 100) bytes_ /= 2, n_ /= 2;
  }
  void clear() { bytes_ = n_ = 0; }
  uint64_t mean() const { return n_ ? bytes_ / n_ : kBesideNames; }

 private:
  uint64_t bytes_ = 0, n_ = 0;
};

// The entries that all PGs of an OSD hold, on all its cores. A PG takes some at a time and gives back
// what it does not need every second, so that its writes do not all come here.
class HeldInAll {
 public:
  static constexpr uint64_t kAtOnce = 256;
  // How many of n it gets. The last quarter of the limit is only for PGs with a client that sends its
  // writes again now.
  static uint64_t most(uint64_t limit, bool sending) { return sending ? limit : limit - limit / 4; }
  uint64_t take(uint64_t n, uint64_t limit, bool sending) {
    uint64_t was = n_, got;
    do {
      got = std::min(n, most(limit, sending) - std::min(most(limit, sending), was));
    } while (got && !n_.compare_exchange_weak(was, was + got));
    return got;
  }
  void give(uint64_t n) { n_ -= n; }
  // Of `held`, what a PG with nobody who sends lets go when all have more than such PGs may.
  uint64_t too_many(uint64_t held, uint64_t limit) const {
    const uint64_t all = n_, may = most(limit, false);
    return all > may ? std::min(held, uint64_t(double(held) * double(all - may) / double(all)) + 1) : 0;
  }
  uint64_t all() const { return n_; }

 private:
  std::atomic<uint64_t> n_{0};
};

}  // namespace nvosd::osd
