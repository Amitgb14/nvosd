// msgr2 (protocol revision 1, with fallback to 0) on the per-core reactor:
// the server side (client and peer-OSD connections), and the client side
// for connections to peer OSDs. All sessions are lossy (no reconnect): when
// a connection fails, what was queued on it is lost and the owner (the OSD)
// resends what must be resent on a new connection.
//
// Reuses Ceph's frame assembler and frame types (msg/async/frames_v2), its
// on-wire crypto and compression handlers, and cephx authorizer
// verification (AuthRegistry + rotating service keys from MonClient). The
// handshake order follows Ceph's ProtocolV2 exactly.
#pragma once

#include <atomic>

#include <cstdint>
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
#include "net/tcp.h"
#include "rt/task.h"

struct OSDCap;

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

class Msgr2Conn : public std::enable_shared_from_this<Msgr2Conn> {
 public:
  // client: we connected (to peer_type at peer_socket_addr); else accepted.
  Msgr2Conn(Msgr2Server& srv, int fd, const entity_addr_t& peer_socket_addr,
            bool client = false, int peer_type = -1);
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
  // ours (messages from one thread keep their order).
  void send(ceph::ref_t<Message> m);
  void close();  // any thread, like send

  bool closed() const { return closed_.load(std::memory_order_relaxed); }
  // The OSD's: this client connection is in its fan-out table (only the
  // connection's own reactor touches it).
  bool fanout_registered = false;
  // The OSD's: what peer_caps() allows the client, parsed when its first op
  // arrives. Set by the connection's own reactor before it passes that op to
  // another core, and never changed: any core may read it.
  std::shared_ptr<const OSDCap> osd_caps;
  rt::Reactor& reactor() const { return *r_; }
  const entity_name_t& peer_name() const { return peer_name_; }
  const EntityName& peer_entity() const { return peer_entity_; }
  uint64_t peer_global_id() const { return peer_global_id_; }
  const AuthCapsInfo& peer_caps() const { return peer_caps_; }
  uint64_t features() const { return features_; }
  int con_mode() const { return auth_meta_.con_mode; }
  const entity_addr_t& peer_addr() const { return peer_socket_addr_; }
  // What the peer says its addresses are (accepted connections). A client's
  // stay the same when it reconnects, and are what Ceph blocklists.
  const entity_addrvec_t& peer_ident_addrs() const { return peer_ident_addrs_; }

 private:
  using Tag = ceph::msgr::v2::Tag;
  struct RxFrame {
    Tag tag;
    ceph::msgr::v2::segment_bls_t segments;
  };

  rt::Task<ceph::bufferptr> read_bytes(size_t n, unsigned align = 8);
  rt::Task<void> write_bl(ceph::bufferlist bl);
  template <class F>
  rt::Task<void> write_frame(F& frame);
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
  void handle_message(ceph::msgr::v2::segment_bls_t& segments);
  rt::Task<void> flush();

  friend struct Msgr2ConnTest;  // tests/net_test.cc: sends broken frames

  Msgr2Server& srv_;
  TcpStream stream_;
  entity_addr_t peer_socket_addr_;
  entity_addrvec_t peer_ident_addrs_;

  ceph::crypto::onwire::rxtx_t crypto_;
  ceph::compression::onwire::rxtx_t compression_;
  ceph::msgr::v2::FrameAssembler tx_asm_;
  ceph::msgr::v2::FrameAssembler rx_asm_;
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
  ceph::bufferlist outq_;
  bool writing_ = false;
  void kick();
  rt::Reactor* r_;  // the reactor this connection runs on
  std::atomic<bool> closed_{false};
  bool client_ = false;
  ceph::ref_t<CephConnection> ceph_con_;  // made after the handshake
  std::function<void()> on_close_;
};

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
  // port_mod/port_rem: see tcp_connect.
  rt::Task<std::shared_ptr<Msgr2Conn>> connect(const entity_addr_t& addr, int peer_type,
                                               unsigned port_mod = 0, unsigned port_rem = 0);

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
};

}  // namespace nvosd::net
