// msgr2 (protocol revision 1, with fallback to 0) on the per-core reactor:
// the server side (client and peer-OSD connections), and the client side
// for connections to peer OSDs. A connection is lossy (when it fails, what was
// queued on it is lost, and its owner resends what must be resent), unless it
// carries a session between two OSDs (net/session.h).
//
// Reuses Ceph's frame assembler and frame types (msg/async/frames_v2), its
// on-wire crypto and compression handlers, and cephx authorizer
// verification (AuthRegistry + rotating service keys from MonClient). The
// handshake order follows Ceph's ProtocolV2 exactly.
#pragma once

#include <atomic>

#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <string>

#include "auth/Auth.h"
#include "auth/AuthRegistry.h"
#include "auth/KeyRing.h"
#include "common/entity_name.h"
#include "msg/Connection.h"
#include "msg/Message.h"
#include "msg/async/compression_onwire.h"
#include "msg/async/crypto_onwire.h"
#include "msg/async/frames_v2.h"
#include "msg/msg_types.h"
#include "net/client_budget.h"
#include "net/session.h"
#include "net/tcp.h"
#include "rt/sync.h"
#include "rt/task.h"

struct OSDCap;
namespace nvosd::osd {
class ClientFence;
}

namespace nvosd::net {

class Msgr2Server;
class Msgr2Conn;

// Send-path cost (debugging, NVOSD_LAT): µs sums over `n` messages.
struct SendStats {
  uint64_t n = 0, writes = 0, rx = 0;
  double encode_us = 0, frame_us = 0, write_us = 0, decode_us = 0, handle_us = 0;
};
extern thread_local SendStats g_send_stats;
extern bool g_send_stats_on;

// Ceph code reads things from m->get_connection() (peer features, type,
// address; some replies go through it), so every message we decode gets
// one of these, standing for our connection.
class CephConnection : public Connection {
 public:
  CephConnection(CephContext* cct, std::weak_ptr<Msgr2Conn> c) : Connection(cct, nullptr), c_(c) {}
  bool is_connected() override;
  int send_msg(MessageRef&& m) override;
  void send_keepalive() override {}
  void mark_down() override;
  void mark_disposable() override {}
  void shutdown() override { mark_down(); }
  entity_addr_t get_peer_socket_addr() const override { return socket_addr_; }
  void set_socket_addr(const entity_addr_t& a) { socket_addr_ = a; }

 private:
  std::weak_ptr<Msgr2Conn> c_;
  entity_addr_t socket_addr_;
};

// A client's op is under way on its connection for as long as there is one of these:
// from when it is read until its answer is queued there, on the connection's core.
// Not until it is answered on the core of its PG: the answers of one round come over
// together, and the first of them must see that the others are to come.
class OpUnderWay {
 public:
  explicit OpUnderWay(std::shared_ptr<std::atomic<int>> n) : n_(std::move(n)) { n_->fetch_add(1, std::memory_order_relaxed); }
  ~OpUnderWay() { n_->fetch_sub(1, std::memory_order_relaxed); }
  OpUnderWay(const OpUnderWay&) = delete;
  OpUnderWay& operator=(const OpUnderWay&) = delete;
  // The only one of its connection now. (Any core; those received and not read are
  // not known here.)
  bool alone() const { return n_->load(std::memory_order_relaxed) == 1; }

 private:
  const std::shared_ptr<std::atomic<int>> n_;  // (the connection may go first)
};

class Msgr2Conn : public std::enable_shared_from_this<Msgr2Conn> {
 public:
  // client: we connected (to peer_type at peer_socket_addr); else accepted.
  // out: the session it is for, if any.
  Msgr2Conn(Msgr2Server& srv, int fd, const entity_addr_t& peer_socket_addr,
            bool client = false, int peer_type = -1, std::shared_ptr<OutSession> out = nullptr,
            uint64_t global_seq = 0);
  ~Msgr2Conn();

  // Server side: handshake, then read messages until the connection fails
  // or closes.
  rt::Task<void> run();
  // Client side: handshake (throws NetError); then start_reading().
  rt::Task<void> client_handshake();
  void start_reading();

  // Called once, when the connection closes or fails.
  void set_on_close(std::function<void()> f) { on_close_ = std::move(f); }

  // Queue a message; frames are written in order by one writer task.
  // Any thread: from another reactor's thread, the message is posted to
  // ours (messages from one thread keep their order). op: m is the answer to it.
  void send(ceph::ref_t<Message> m, std::shared_ptr<OpUnderWay> op = nullptr);
  void close();  // any thread, like send

  // One op of this (limited) connection is under way, and none is received that is not
  // read: its client waits for this one. On the connection's reactor.
  bool one_op() const { return ops_->load(std::memory_order_relaxed) == 1 && !more_received(); }
  // It carries a session: what is sent through its OutSession is not lost with it.
  bool lossless() const { return lossless_; }
  // It is limited by the server's ClientLimits (clients that connected to us).
  bool limited() const { return limited_; }
  bool closed() const { return closed_.load(std::memory_order_relaxed); }
  // The socket has taken all that was queued (limited connections). Any thread.
  bool all_sent() const { return !unsent_.load(std::memory_order_relaxed); }
  // From now on what is sent is on the socket when send() returns, as far as the
  // socket takes it, and not once the ready tasks have run: for other OSDs, which
  // then work while we go on (a write's copies, before our own commit). From another
  // core: in its queue at once. Call it on the connection's reactor.
  void write_at_once() { at_once_.store(true, std::memory_order_relaxed); }
  // Writes to the socket of queued frames so far (on the connection's reactor).
  uint64_t writes() const { return writes_; }
  // Higher for a later one, among all of this process. A client opens a new
  // connection only when it has given up the one before.
  uint64_t number() const { return number_; }
  // The OSD's: this client connection is in its fan-out table (only the
  // connection's own reactor touches it).
  bool fanout_registered = false;
  // The OSD's: what peer_caps() allows the client, parsed when its first op
  // arrives. Set by the connection's own reactor before it passes that op to
  // another core, and never changed: any core may read it.
  std::shared_ptr<const OSDCap> osd_caps;
  // The OSD's too, and set like osd_caps: is the client blocklisted?
  std::shared_ptr<const osd::ClientFence> fence;
  // The OSD's, any core: the newest map that it sent the client here (osd/map_share.h).
  std::atomic<uint32_t> map_sent{0};
  rt::Reactor& reactor() const { return *r_; }
  const entity_name_t& peer_name() const { return peer_name_; }
  const EntityName& peer_entity() const { return peer_entity_; }
  uint64_t peer_global_id() const { return peer_global_id_; }
  const AuthCapsInfo& peer_caps() const { return peer_caps_; }
  uint64_t features() const { return features_; }
  int con_mode() const { return auth_meta_.con_mode; }
  const entity_addr_t& peer_addr() const { return peer_socket_addr_; }
  // What the peer says its addresses are (accepted connections). A client's
  // (its IP as the monitors see it, port 0, and a random nonce) stay the same
  // when it reconnects: they are what Ceph shows and blocklists. Only the
  // peer's word, as in ceph-osd: access checks go by peer_addr().
  const entity_addrvec_t& peer_ident_addrs() const { return peer_ident_addrs_; }
  // The first of them, for watches, locks and object classes, as Ceph's
  // Connection::get_peer_addr(). Blank for a connection we made.
  entity_addr_t peer_ident_addr() const {
    return peer_ident_addrs_.v.empty() ? entity_addr_t() : peer_ident_addrs_.front();
  }

 private:
  using Tag = ceph::msgr::v2::Tag;
  struct RxFrame {
    Tag tag;
    ceph::msgr::v2::segment_bls_t segments;
    ClientBudget::Share share;  // a client's message
    bool too_long = false;      // its data was thrown away
  };

  rt::Task<ceph::bufferptr> read_bytes(size_t n, unsigned align = 8, unsigned skew = 0);
  rt::Task<void> write_bl(ceph::bufferlist bl);
  template <class F>
  rt::Task<void> write_frame(F& frame);
  // The bytes in all segments of the frame whose preamble is here; throws if they are too many.
  uint64_t check_length(Tag tag);
  [[noreturn]] void refuse_length(uint64_t bytes, const std::string& why);
  rt::Task<bool> read_too_long(ceph::bufferlist& preamble, uint64_t bytes, RxFrame& f);
  rt::Task<RxFrame> read_frame();
  // Close the connection if its handshake takes too long.
  void limit_handshake_time();
  void handshake_timed_out();

  rt::Task<void> banner_exchange();
  rt::Task<void> handshake();
  // Returns true when authentication finished (AUTH_DONE sent).
  rt::Task<bool> handle_auth(ceph::bufferlist& payload, bool more);
  rt::Task<void> send_bad_method(int r);
  rt::Task<void> read_loop();
  rt::Task<void> client_read();
  void handle_message(RxFrame& frame);
  rt::Task<void> flush();
  // Limited connections (see ClientLimits).
  rt::Task<void> wait_until_replies_are_read();
  bool too_much_queued() const;
  void queue_changed();
  uint64_t notifies_queued();
  rt::Task<void> watch_peer();
  void transmit(Message* m, uint64_t seq);

  // Sessions, accepting (in_). The peer's OSD number, if it is one and has
  // proved it, else -1.
  int peer_osd() const;
  rt::Task<void> run_posted_first();
  void ack_later(uint64_t bytes);
  void send_ack();
  // Fault injection: true if the connection was cut now.
  bool cut_now();

  friend class OutSession;
  friend struct Msgr2ConnTest;  // tests/net_test.cc: sends broken frames

  Msgr2Server& srv_;
  TcpStream stream_;
  entity_addr_t peer_socket_addr_;
  entity_addrvec_t peer_ident_addrs_;

  ceph::crypto::onwire::rxtx_t crypto_;
  ceph::compression::onwire::rxtx_t compression_;
  ceph::msgr::v2::FrameAssembler tx_asm_;
  ceph::msgr::v2::FrameAssembler rx_asm_;
  const bool data_crc_;  // rx_asm_ looks at the crcs of segments
  uint64_t peer_supported_features_ = 0;

  // Everything sent and received before authentication finished, signed by
  // both sides (AUTH_SIGNATURE).
  bool pre_auth_ = true;
  bool ready_ = false;  // the handshake is done
  ceph::bufferlist pre_auth_rx_, pre_auth_tx_;

  AuthConnectionMeta auth_meta_;
  int peer_type_ = -1;
  entity_name_t peer_name_;
  EntityName peer_entity_;
  uint64_t peer_global_id_ = 0;
  AuthCapsInfo peer_caps_;
  uint64_t features_ = 0;

  uint64_t in_seq_ = 0, out_seq_ = 0;
  const uint64_t global_seq_;  // of our attempt to connect
  const uint64_t number_;
  bool lossless_ = false;
  std::shared_ptr<OutSession> out_;
  std::shared_ptr<InSession> in_;
  // Received in in_, and not acknowledged yet.
  uint64_t unacked_ = 0, unacked_bytes_ = 0;
  bool ack_timer_ = false;
  ceph::bufferlist outq_;
  bool writing_ = false;
  uint64_t writes_ = 0;
  bool kick_queued_ = false;  // a deferred write_queued() is to come
  std::atomic<bool> at_once_{false};  // write_at_once(); send() reads it on any core
  // Ops of a limited connection that are read and not answered (OpUnderWay).
  const std::shared_ptr<std::atomic<int>> ops_ = std::make_shared<std::atomic<int>>(0);
  bool more_received() const { return stream_.unread() || in_message_; }
  bool more_to_answer() const;
  void kick(bool now = false);
  bool limited_ = false;
  bool in_message_ = false;                 // its preamble is here, the rest is not
  ClientBudget::Waiter share_wait_;
  std::unique_ptr<rt::Event> room_;         // reading waits for this: too much queued
  size_t counted_ = 0;                      // of outq_, in srv_.queued_
  std::atomic<bool> unsent_{false};         // outq_ was not empty then
  struct QueuedNotify {
    uint64_t end, bytes;  // end: by stream_.sent()
  };
  std::deque<QueuedNotify> notifies_;       // of a limited connection, not sent yet (or not looked at)
  uint64_t notify_bytes_ = 0;               // theirs
  void write_queued();
  bool write_some();
  rt::Reactor* r_;  // the reactor this connection runs on
  std::atomic<bool> closed_{false};
  bool client_ = false;
  ceph::ref_t<CephConnection> ceph_con_;  // made after the handshake
  std::function<void()> on_close_;
};

// What a client may cost us. For those that connected to us and are not
// daemons of the cluster (an OSD, a monitor or a manager, as their key says):
// what the cluster itself needs never waits for clients.
struct ClientLimits {
  // Messages received, until they are freed. Reading stops when it is used up.
  ClientBudget* budget = nullptr;
  // The most in one message, all of its segments together (0: what the format can
  // have). A longer one is not read: the connection is closed. But an op that is longer
  // only by its data comes without it, for an answer: see too_long().
  uint64_t message = 0;
  // When the log may name a refused message again (null: it names each): a client's, and
  // one of anybody else, so that no client keeps the refusal of a push out of the log.
  OnceIn *say_too_long = nullptr, *say_peer_too_long = nullptr;
  // Replies a client has not read. Reading from it stops when it has more than
  // `queued`; or more than `small`, and all clients of this core have more than
  // `all_queued` (0: no such limit). It is closed when a notify finds more than
  // `queued` of notifies: they do not come from its own requests.
  uint64_t queued = 64 << 20, small = 64 << 10, all_queued = 0;
  // Closed after so long without a byte taken by it though there are some to
  // send, or without one from it in the middle of a message.
  std::chrono::milliseconds stalled = std::chrono::seconds(60);
};
// The message keeps its share until it is freed; and op, if it is one, until
// answered(), or until it is freed (dropped, say). too_long: see below.
void hold_share(Message& m, ClientBudget::Share s, std::shared_ptr<OpUnderWay> op = nullptr, bool too_long = false);
// For Msgr2Conn::send(), with the answer. (Null if said before.)
std::shared_ptr<OpUnderWay> answered(Message& m);
// An op with more data than ClientLimits::message lets through. Its data has the right length,
// but not what the client sent: it is to be refused.
bool too_long(const Message& m);
// A message of a limited connection needs so many bytes besides its own size,
// until it is freed (the reply to a read). To say it again changes nothing.
void charge_more(Message& m, uint64_t bytes);

class Msgr2Server {
 public:
  using Handler =
      std::function<void(std::shared_ptr<Msgr2Conn>, ceph::ref_t<Message>)>;

  // keys: rotating service keys used to verify cephx authorizers (from
  // MonClient::rotating_secrets for this daemon's service).
  Msgr2Server(CephContext* cct, const KeyStore* keys, entity_name_t myname,
              entity_addrvec_t myaddrs, Handler handler);

  // Accept and serve connections, for as long as the listener lives. An
  // accept that fails (no file descriptors left, say) is tried again after
  // a pause: it must not take the daemon down. place, if set, takes each
  // accepted socket instead (to serve it on another reactor, with that
  // reactor's server's adopt()).
  using PlaceFn = std::function<void(int fd, const entity_addr_t& peer)>;
  rt::Task<void> serve(TcpListener& listener, PlaceFn place = nullptr);
  // Serve an accepted socket on the calling thread's reactor.
  void adopt(int fd, const entity_addr_t& peer);

  // Builds the cephx authorizer for connections we make (MonClient's).
  using AuthorizerFn = std::function<AuthAuthorizer*(int peer_type)>;
  void set_authorizer_fn(AuthorizerFn f) { authorizer_fn_ = std::move(f); }

  // Connect to a peer (an OSD) and finish the handshake. Throws NetError.
  // Messages it receives go to the handler, like accepted connections'.
  // port_mod/port_rem: see tcp_connect. session: begin or go on with it, if the
  // peer can; the caller then attaches the connection to it.
  rt::Task<std::shared_ptr<Msgr2Conn>> connect(const entity_addr_t& addr, int peer_type,
                                               unsigned port_mod = 0, unsigned port_rem = 0,
                                               std::shared_ptr<OutSession> session = nullptr);

  // Where the sessions of OSDs that connect to us are kept (shared by the
  // servers of all cores). Without it, we grant none.
  void set_sessions(InSessions* s) { sessions_ = s; }

  // Fault injection, for tests: cut a connection to or from an OSD, on
  // average, at every n-th frame read or write of frames, also in the
  // handshake (as Ceph's ms_inject_socket_failures). 0: never.
  void set_cut_one_in(uint32_t n) { cut_one_in_ = n; }

  // For the connections accepted from now on (message, all_queued: for all, at once).
  void set_client_limits(const ClientLimits& l) { limits_ = l; }
  const ClientLimits& client_limits() const { return limits_; }
  // Bytes that the clients of this server have yet to take.
  uint64_t clients_queued() const { return queued_; }

  CephContext* cct() const { return cct_; }
  const entity_name_t& myname() const { return myname_; }
  const entity_addrvec_t& myaddrs() const { return myaddrs_; }
  void set_myaddrs(entity_addrvec_t a) { myaddrs_ = std::move(a); }

 private:
  friend class Msgr2Conn;
  CephContext* cct_;
  const KeyStore* keys_;
  entity_name_t myname_;
  entity_addrvec_t myaddrs_;
  Handler handler_;
  AuthorizerFn authorizer_fn_;
  AuthRegistry auth_registry_;
  uint64_t global_seq_ = 0;
  uint64_t features_supported_;
  InSessions* sessions_ = nullptr;
  uint32_t cut_one_in_ = 0;
  ClientLimits limits_;
  uint64_t queued_ = 0;
};

}  // namespace nvosd::net
