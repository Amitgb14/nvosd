// Watch/notify (CEPH_OSD_OP_WATCH, NOTIFY, NOTIFY_ACK, LIST_WATCHERS), as
// Ceph's src/osd/Watch.cc does it on the wire.
//
// Watches are kept in memory only (Ceph also keeps them in the object):
// after an OSD restart, or a primary change, clients find their watch gone
// (ping or reconnect answers -ENOTCONN). librados only tells the application,
// which has to register it again; librbd does.
// A watch whose connection closed stays for its timeout, so that the
// client can reconnect it; one that is not pinged for its timeout is
// dropped, and so is a blocklisted client's. A notify waits for
// disconnected watches as well, and is sent to a watch again on each new
// connection until it is acked.
#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <utility>

#include "msg/msg_types.h"
#include "net/msgr2.h"
#include "osd/op_ctx.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"

namespace nvosd::osd {

class WatchRegistry {
 public:
  using Clock = std::chrono::steady_clock;
  // after(seconds, fn): run fn later on the reactor.
  explicit WatchRegistry(std::function<void(double, std::function<void()>)> after)
      : after_(std::move(after)) {}

  // Checks for WATCH ops before the message runs: the result of the op.
  int check(const hobject_t& oid, const entity_name_t& who, const ceph_osd_op& op) const;

  // Whether the message has only notify acks and pings of watches that are
  // connected: these touch no object, and somebody waits for them, so they go
  // ahead of ops that are held for a scrub. (Not a ping that would fail: a held
  // op may be the client's reconnect.) Unless the client asks for the order.
  bool may_overtake(const hobject_t& oid, const entity_name_t& who, const std::vector<OSDOp>& ops,
                    uint32_t flags) const;

  // After a message succeeded: its watch, unwatch, notify and ack effects.
  // answered: conn was open when the reply was sent on it, so its client may
  // have it, also if conn has closed since.
  void apply(const OpCtx& ctx, const entity_name_t& who, std::shared_ptr<net::Msgr2Conn> conn,
             bool answered);

  // The same for a message whose write is in the PG log already, so that its
  // ops do not run again: what they did to the client's watches.
  void apply_logged(const MOSDOp& m, const hobject_t& oid, uint32_t default_timeout,
                    std::shared_ptr<net::Msgr2Conn> conn, bool answered = false);
  // What a WATCH op registers, if it does.
  static std::optional<WatchConnect> registers(const ceph_osd_op& op, uint32_t default_timeout);

  // apply()'s steps, one effect each.
  // These three can come late: the message's write takes time to commit, and
  // the client can have a new connection by then, and have sent the same cookie
  // there. So a message changes nothing about a watch that a newer connection
  // has. And it registers and refreshes none if its own connection has closed
  // before the answer: the client watches again if it comes back.
  // (Not covered: the client has ended the watch on the newer connection. A late
  // WATCH on an older one that still looks open brings it back, until its timeout.)
  // conn: null if it is not a client's message.
  void unwatch(const hobject_t& oid, const entity_name_t& who, uint64_t cookie,
               const net::Msgr2Conn* conn = nullptr);
  void connect(const hobject_t& oid, const entity_name_t& who, const WatchConnect& wc,
               std::shared_ptr<net::Msgr2Conn> conn, bool answered = false);
  void seen(const hobject_t& oid, const entity_name_t& who, uint64_t cookie,
            const net::Msgr2Conn& conn, bool answered);
  void notify(const hobject_t& oid, const entity_name_t& who, const NotifyReq& nr,
              uint64_t version, std::shared_ptr<net::Msgr2Conn> conn);
  // Notifies wait for their watchers without the message they came with, so
  // they have a limit of their own, on each core: what they carry, with the
  // answers so far. No room for another: the notifier is refused (-EBUSY). No
  // room for an answer: that watcher counts as one that has not answered.
  static constexpr uint64_t kMostBytes = 64 << 20;
  static constexpr size_t kMostNotifies = 16384;
  bool room_for(uint64_t bytes) const {
    return notifies_.size() < kMostNotifies && notify_bytes_ + bytes <= kMostBytes;
  }
  uint64_t notify_bytes() const { return notify_bytes_; }
  void ack(const hobject_t& oid, const entity_name_t& who, const NotifyAck& a);

  void list(const hobject_t& oid, obj_list_watch_response_t* out) const;
  // The address a client that watches oid is listed with.
  std::optional<entity_addr_t> address_of(const hobject_t& oid, const entity_name_t& who) const;
  // Drop watches past their timeout (called periodically).
  // told_to_wait(conn, oid): the client keeps its pings for now, as we told it
  // to, and has acknowledged that. It counts as heard of while it is connected.
  using ToldToWait = std::function<bool(const net::Msgr2Conn&, const hobject_t&)>;
  void sweep(const ToldToWait& told_to_wait = nullptr);
  // The object is gone: watchers get nothing more (Ceph sends them an
  // error event; librados then re-watches and finds ENOENT).
  void object_removed(const hobject_t& oid);
  // Which objects a call is about: one PG's.
  using InPg = std::function<bool(const hobject_t&)>;
  // The map has new blocklist entries: drop the watches of those clients
  // (they cannot come back, so no notify may wait for them).
  void drop_blocklisted(const OSDMap& map, const InPg& in_pg);
  // We are no longer the PG's primary: forget its watches and notifies. No
  // answers: the notifiers' clients send them again to the new primary.
  void discard(const InPg& in_pg);
  // Whether to, in a new interval with this primary (-1: none). With none,
  // say while all of the PG's OSDs are marked down, nobody can have watched
  // or unwatched elsewhere: the watches stay, for when it is us again.
  static bool moved_away(int primary, int whoami) { return primary >= 0 && primary != whoami; }
  uint64_t next_notify_id() { return ++notify_seq_; }

 private:
  struct Watcher {
    std::weak_ptr<net::Msgr2Conn> conn;
    uint64_t conn_number = 0;  // kept when the connection is gone
    uint32_t timeout = 30;
    entity_addrvec_t addrs;  // the client's own, which it keeps when it reconnects
    // As listed to clients. librbd takes a lock's owner for alive if a watcher
    // has the lock's address (cls_get_request_origin gives the same one).
    entity_addr_t addr() const { return addrs.v.empty() ? entity_addr_t() : addrs.front(); }
    Clock::time_point last_seen;
    bool will_ping = false;
    bool closed_seen = false;  // sweep() found it disconnected
    bool connected() const {
      auto c = conn.lock();
      return c && !c->closed();
    }
    bool stale(Clock::time_point now) const {
      return now - last_seen > std::chrono::seconds(timeout);
    }
  };
  using Key = std::pair<uint64_t, entity_name_t>;  // cookie, client
  struct Notify {
    std::weak_ptr<net::Msgr2Conn> notifier;
    uint64_t cookie = 0;
    uint64_t notify_id = 0;
    uint64_t version = 0;
    uint64_t notifier_gid = 0;
    hobject_t oid;
    ceph::bufferlist payload;
    std::set<Key> pending;  // not acked yet, connected or not
    std::map<std::pair<uint64_t, uint64_t>, ceph::bufferlist> replies;  // (gid, cookie)
    uint64_t bytes = 0;  // of notify_bytes_
    bool done = false;
  };
  static ceph::bufferlist copy_of(const ceph::bufferlist& bl);
  void send_notify(net::Msgr2Conn& conn, const Key& k, const Notify& n);
  void complete(Notify& n, bool timed_out);
  void watcher_gone(const hobject_t& oid, const Key& k);

  std::function<void(double, std::function<void()>)> after_;
  std::map<hobject_t, std::map<Key, Watcher>> watches_;
  std::map<uint64_t, std::shared_ptr<Notify>> notifies_;
  uint64_t notify_seq_ = 0;
  uint64_t notify_bytes_ = 0;  // payloads and replies in notifies_
};

}  // namespace nvosd::osd
