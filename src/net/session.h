// Sessions between OSDs: messages from one OSD to another arrive once each and
// in order, whatever happens to the TCP connections that carry them. (As
// Ceph's lossless policy; docs/DESIGN.md, "Connections between OSDs".)
//
// A session goes one way, from the OSD that connects to the one that accepts,
// so two OSDs have one in each direction, for each core that sends, and two
// that connect to each other at the same moment do not meet. The sender keeps each
// message until the receiver acknowledges it. When the connection fails it
// makes a new one, the receiver says how far it got, and the sender goes on
// after that.
//
// The handshake is msgr2's (CLIENT_IDENT with a cookie, SESSION_RECONNECT,
// SESSION_RESET, ACK). kSessionFlag in the ident frames asks for a session,
// and grants it. An OSD of a build that does not know it ignores the flag and
// answers as before: that connection is lossy.
#pragma once

#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <tuple>

#include "msg/Message.h"
#include "msg/msg_types.h"

namespace nvosd::net {

class Msgr2Conn;

constexpr uint64_t kSessionFlag = 1ull << 62;  // CLIENT_IDENT's and SERVER_IDENT's flags

// The sender's half: what waits for a connection, and what was sent and is not
// acknowledged yet. On one reactor.
class OutSession {
 public:
  // slot: which of our senders this is (our core). A new session of a slot
  // replaces the last one at the receiver. offer: ask for a session; if not, or
  // if the peer does not know sessions, this is only the queue in front of a
  // lossy connection.
  OutSession(unsigned slot, bool offer);

  // On the connection, if there is one (attach), else when there is.
  void send(ceph::ref_t<Message> m);
  // c has done its handshake for this session: send what waits, and again what
  // the peer did not get.
  void attach(const std::shared_ptr<Msgr2Conn>& c);
  // Forget all messages. The next connection begins a new session.
  void renew();

  // Messages that the peer may not have.
  size_t held() const { return q_.size(); }
  ceph::ref_t<Message> last_held() const { return q_.empty() ? nullptr : q_.back(); }
  // Grows whenever the peer acknowledges some.
  uint64_t progress() const { return progress_; }

  // The peer does not know our session any more, so nobody can tell what it
  // got: all that was held is dropped. Called during a handshake.
  std::function<void()> on_lost;

 private:
  friend class Msgr2Conn;
  uint64_t first() const { return last_ - q_.size() + 1; }  // the seq of q_[0]
  // The peer has all up to seq. False: we never sent that.
  bool acked(uint64_t seq);

  const unsigned slot_;
  const bool offer_;
  uint64_t cookie_ = 0;       // ours, the slot in its top 16 bits
  uint64_t peer_cookie_ = 0;  // 0: the peer has not granted a session yet
  uint64_t features_ = 0;     // of the connection that began it
  entity_name_t peer_name_;
  std::deque<ceph::ref_t<Message>> q_;
  uint64_t last_ = 0;  // the seq of q_.back(), or of the last one acknowledged
  uint64_t progress_ = 0;
  std::weak_ptr<Msgr2Conn> conn_;
};

// The receiver's half: how far we got. Any core: a new connection may be
// served by another one than the last.
struct InSession {
  std::mutex m;  // held while a message is handed over, so that they keep their order
  uint64_t cookie = 0, my_cookie = 0;
  uint64_t global_seq = 0;  // the latest attempt to connect
  uint64_t in_seq = 0;
  uint64_t features = 0;
  const Msgr2Conn* owner = nullptr;  // the one connection that may add to it
  std::weak_ptr<Msgr2Conn> conn;     // that one
};

// All of an OSD's, for all its cores. Thread-safe.
class InSessions {
 public:
  struct Attempt {
    int osd;
    entity_addr_t addr;  // with its nonce: a restarted peer is another one
    uint64_t cookie;
    uint64_t global_seq;  // the sender counts its attempts, in all its sessions of a slot
  };
  enum class Result { kOk, kUnknown, kStale };
  // What a connection gets. in_seq, my_cookie, features: as they are now.
  struct Grant {
    Result result = Result::kStale;
    std::shared_ptr<InSession> session;
    uint64_t in_seq = 0, my_cookie = 0, features = 0;
  };
  // A new session, or the one that c's peer had: c takes it over, and the
  // connection that had it adds no more to it and is closed. kStale: the peer
  // has made a later attempt than this one.
  Grant open(const Attempt& a, uint64_t features, const std::shared_ptr<Msgr2Conn>& c);
  Grant resume(const Attempt& a, uint64_t my_cookie, const std::shared_ptr<Msgr2Conn>& c);

  // Forget the sessions of peers that are gone: without a connection for
  // kKeep, and current() is false for their OSD and address.
  using Clock = std::chrono::steady_clock;
  static constexpr auto kKeep = std::chrono::minutes(15);
  void trim(const std::function<bool(int osd, const entity_addr_t&)>& current,
            Clock::time_point now = Clock::now());
  size_t size() const;

 private:
  struct Entry {
    std::shared_ptr<InSession> s = std::make_shared<InSession>();
    Clock::time_point idle_since{};  // unset: it had a connection when trim last looked
  };
  using Key = std::tuple<int, entity_addr_t, unsigned>;  // osd, address, slot
  static Key key(const Attempt& a) { return {a.osd, a.addr, unsigned(a.cookie >> 48)}; }
  static Grant take(InSession& s, const Attempt& a, const std::shared_ptr<Msgr2Conn>& c);

  mutable std::mutex m_;
  std::map<Key, Entry> sessions_;
};

}  // namespace nvosd::net
