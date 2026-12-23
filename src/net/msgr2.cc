#include "net/msgr2.h"

#include <chrono>
#include <cstring>
#include <iostream>

#include "auth/AuthAuthorizeHandler.h"
#include "common/ceph_strings.h"
#include "common/dout.h"
#include "compressor/Compressor.h"
#include "include/ceph_features.h"
#include "include/msgr.h"
#include "msg/Message.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << "nvosd msgr2 " << peer_socket_addr_ << " "

namespace nvosd::net {

using namespace ceph::msgr::v2;

thread_local SendStats g_send_stats;
bool g_send_stats_on = getenv("NVOSD_LAT") != nullptr;

namespace {
inline double us_since(std::chrono::steady_clock::time_point t) {
  return std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - t).count();
}
[[noreturn]] void protocol_error(const std::string& what) {
  throw NetError("protocol error: " + what);
}

// What a peer may send us before it has authenticated, in all: we keep it
// for the signatures. (Tickets and authorizers are a few KB.)
constexpr uint64_t kMaxPreAuthBytes = 1 << 20;

// We never negotiate compression, but any peer can set a frame's
// "compressed" flag, and Ceph's frame code asserts that there is a receive
// handler for it. This one refuses: the frame is an error, which closes the
// connection.
class NoCompression final : public Compressor {
 public:
  NoCompression() : Compressor(COMP_ALG_NONE, "none") {}
  int compress(const ceph::bufferlist&, ceph::bufferlist&, std::optional<int32_t>&) override {
    return -EOPNOTSUPP;
  }
  int decompress(const ceph::bufferlist&, ceph::bufferlist&, std::optional<int32_t>) override {
    return -EOPNOTSUPP;
  }
  int decompress(ceph::bufferlist::const_iterator&, size_t, ceph::bufferlist&,
                 std::optional<int32_t>) override {
    return -EOPNOTSUPP;
  }
};
}  // namespace

// ------------------------------------------------------- CephConnection

bool CephConnection::is_connected() {
  auto c = c_.lock();
  return c && !c->closed();
}

int CephConnection::send_msg(MessageRef&& m) {
  auto c = c_.lock();
  if (!c || c->closed()) return -ENOTCONN;
  c->send(std::move(m));
  return 0;
}

void CephConnection::mark_down() {
  if (auto c = c_.lock()) c->close();
}

// ---------------------------------------------------------------- server

Msgr2Server::Msgr2Server(CephContext* cct, const KeyStore* keys,
                         entity_name_t myname, entity_addrvec_t myaddrs,
                         Handler handler)
    : cct_(cct),
      keys_(keys),
      myname_(myname),
      myaddrs_(std::move(myaddrs)),
      handler_(std::move(handler)),
      auth_registry_(cct),
      features_supported_(CEPH_FEATURES_ALL) {
  auth_registry_.refresh_config();
}

rt::Task<void> Msgr2Server::serve(TcpListener& listener, PlaceFn place) {
  auto open = listener.open();
  bool failing = false;
  while (*open) {
    int fd = -1;
    std::string error;
    try {
      fd = co_await listener.accept();
    } catch (const std::exception& e) {
      error = e.what();
    }
    if (fd < 0) {
      if (!*open) co_return;
      if (!std::exchange(failing, true))
        std::cerr << "nvosd msgr2: " << error << "; trying again" << std::endl;
      co_await rt::Reactor::current().sleep_for(std::chrono::milliseconds(100));
      continue;
    }
    if (std::exchange(failing, false))
      std::cerr << "nvosd msgr2: accepting connections again" << std::endl;
    sockaddr_storage ss{};
    socklen_t len = sizeof ss;
    getpeername(fd, reinterpret_cast<sockaddr*>(&ss), &len);
    entity_addr_t peer;
    peer.set_sockaddr(reinterpret_cast<sockaddr*>(&ss));
    peer.set_type(entity_addr_t::TYPE_MSGR2);
    if (place) place(fd, peer);
    else adopt(fd, peer);
  }
}

void Msgr2Server::adopt(int fd, const entity_addr_t& peer) {
  std::shared_ptr<Msgr2Conn> conn;
  try {
    conn = std::make_shared<Msgr2Conn>(*this, fd, peer);
  } catch (const std::exception& e) {  // no memory, or no epoll watch: fd is closed
    std::cerr << "nvosd msgr2: cannot serve " << peer << ": " << e.what() << std::endl;
    return;
  }
  rt::spawn([](std::shared_ptr<Msgr2Conn> c) -> rt::Task<void> {
    co_await c->run();
  }(conn));
}

// ------------------------------------------------------------ connection

rt::Task<std::shared_ptr<Msgr2Conn>> Msgr2Server::connect(const entity_addr_t& addr,
                                                         int peer_type, unsigned port_mod,
                                                         unsigned port_rem) {
  int fd = co_await tcp_connect(rt::Reactor::current(), addr.get_sockaddr(),
                                addr.get_sockaddr_len(), port_mod, port_rem);
  auto conn = std::make_shared<Msgr2Conn>(*this, fd, addr, true, peer_type);
  try {
    co_await conn->client_handshake();
  } catch (...) {
    conn->close();
    throw;
  }
  co_return conn;
}

Msgr2Conn::Msgr2Conn(Msgr2Server& srv, int fd, const entity_addr_t& peer, bool client,
                     int peer_type)
    : srv_(srv),
      stream_(rt::Reactor::current(), fd),
      peer_socket_addr_(peer),
      tx_asm_(&crypto_, false, srv.cct_->_conf->ms_crc_data, &compression_),
      rx_asm_(&crypto_, false, srv.cct_->_conf->ms_crc_data, &compression_),
      peer_type_(peer_type),
      r_(&rt::Reactor::current()),
      client_(client) {
  compression_.rx = std::make_unique<ceph::compression::onwire::RxHandler>(
      srv.cct_, std::make_shared<NoCompression>());
}

Msgr2Conn::~Msgr2Conn() = default;

void Msgr2Conn::close() {
  // (No reactor on this thread: the reactors are stopped, at exit.)
  if (auto* cur = rt::Reactor::current_or_null(); cur && cur != r_) {
    r_->post([self = shared_from_this()] { self->close(); });
    return;
  }
  if (closed_) return;
  closed_ = true;
  stream_.close();
  if (auto f = std::move(on_close_)) f();
}

rt::Task<ceph::bufferptr> Msgr2Conn::read_bytes(size_t n, unsigned align) {
  if (pre_auth_ && pre_auth_rx_.length() + n > kMaxPreAuthBytes)
    protocol_error("too much data before authentication");
  auto bp = co_await stream_.read_ptr(n, align);
  if (pre_auth_) pre_auth_rx_.append(bp);
  co_return bp;
}

rt::Task<void> Msgr2Conn::write_bl(ceph::bufferlist bl) {
  if (pre_auth_) pre_auth_tx_.append(bl);
  co_await stream_.write_all(bl);
}

template <class F>
rt::Task<void> Msgr2Conn::write_frame(F& frame) {
  co_await write_bl(frame.get_buffer(tx_asm_));
}

rt::Task<Msgr2Conn::RxFrame> Msgr2Conn::read_frame() {
  for (;;) {
    ceph::bufferlist preamble;
    preamble.push_back(co_await read_bytes(rx_asm_.get_preamble_onwire_len()));
    Tag tag = rx_asm_.disassemble_preamble(preamble);
    RxFrame f{tag, {}};
    for (size_t i = 0; i < rx_asm_.get_num_segments(); ++i) {
      f.segments.emplace_back();
      if (uint32_t len = rx_asm_.get_segment_onwire_len(i); len > 0)
        f.segments.back().push_back(
            co_await read_bytes(len, rx_asm_.get_segment_align(i)));
    }
    ceph::bufferlist epilogue;
    if (uint32_t len = rx_asm_.get_epilogue_onwire_len(); len > 0)
      epilogue.push_back(co_await read_bytes(len));
    if (rx_asm_.disassemble_segments(preamble, f.segments.data(), epilogue))
      co_return f;
    // The sender aborted this frame (late_flags); read the next one.
  }
}

rt::Task<void> Msgr2Conn::banner_exchange() {
  using ceph::encode;
  ceph::bufferlist payload;
  encode((uint64_t)CEPH_MSGR2_SUPPORTED_FEATURES, payload, 0);
  encode((uint64_t)CEPH_MSGR2_REQUIRED_FEATURES, payload, 0);
  ceph::bufferlist banner;
  banner.append(CEPH_BANNER_V2_PREFIX, std::strlen(CEPH_BANNER_V2_PREFIX));
  encode((uint16_t)payload.length(), banner, 0);
  banner.claim_append(payload);
  co_await write_bl(std::move(banner));

  const size_t prefix_len = std::strlen(CEPH_BANNER_V2_PREFIX);
  auto head = co_await read_bytes(prefix_len + sizeof(ceph_le16));
  if (std::memcmp(head.c_str(), CEPH_BANNER_V2_PREFIX, prefix_len) != 0) {
    if (std::memcmp(head.c_str(), CEPH_BANNER, std::strlen(CEPH_BANNER)) == 0)
      protocol_error("peer speaks msgr v1, not supported");
    protocol_error("bad banner");
  }
  uint16_t plen;
  std::memcpy(&plen, head.c_str() + prefix_len, sizeof plen);
  plen = le16toh(plen);
  ceph::bufferlist pbl;
  pbl.push_back(co_await read_bytes(plen));
  uint64_t peer_supported, peer_required;
  auto it = pbl.cbegin();
  ceph::decode(peer_supported, it);
  ceph::decode(peer_required, it);
  if ((CEPH_MSGR2_REQUIRED_FEATURES & peer_supported) != CEPH_MSGR2_REQUIRED_FEATURES ||
      (CEPH_MSGR2_SUPPORTED_FEATURES & peer_required) != peer_required)
    protocol_error("msgr2 feature mismatch");
  peer_supported_features_ = peer_supported;
  bool rev1 = HAVE_MSGR2_FEATURE(peer_supported, REVISION_1);
  tx_asm_.set_is_rev1(rev1);
  rx_asm_.set_is_rev1(rev1);

  auto hello = HelloFrame::Encode(srv_.myname_.type(), peer_socket_addr_);
  co_await write_frame(hello);
}

rt::Task<void> Msgr2Conn::send_bad_method(int r) {
  std::vector<uint32_t> methods, modes;
  srv_.auth_registry_.get_supported_methods(peer_type_, &methods);
  srv_.auth_registry_.get_supported_modes(peer_type_, auth_meta_.auth_method, &modes);
  auto f = AuthBadMethodFrame::Encode(auth_meta_.auth_method, r, methods, modes);
  co_await write_frame(f);
}

rt::Task<bool> Msgr2Conn::handle_auth(ceph::bufferlist& payload, bool more) {
  auto* cct = srv_.cct_;
  int r = -EACCES;
  ceph::bufferlist reply;
  if (payload.length() == 0) {
    co_await send_bad_method(-EACCES);
    co_return false;
  }
  auth_meta_.auth_mode = payload[0];
  if (auth_meta_.auth_mode < AUTH_MODE_AUTHORIZER ||
      auth_meta_.auth_mode > AUTH_MODE_AUTHORIZER_MAX) {
    co_await send_bad_method(-EACCES);
    co_return false;
  }
  AuthAuthorizeHandler* ah =
      srv_.auth_registry_.get_handler(peer_type_, auth_meta_.auth_method);
  if (!ah) {
    co_await send_bad_method(-EOPNOTSUPP);
    co_return false;
  }
  bool was_challenge = (bool)auth_meta_.authorizer_challenge;
  bool valid = ah->verify_authorizer(
      cct, *srv_.keys_, payload, auth_meta_.get_connection_secret_length(),
      &reply, &peer_entity_, &peer_global_id_, &peer_caps_,
      &auth_meta_.session_key, &auth_meta_.connection_secret,
      &auth_meta_.authorizer_challenge);
  if (valid) {
    auto done = AuthDoneFrame::Encode(peer_global_id_, auth_meta_.con_mode, reply);
    co_await write_frame(done);
    // finish_auth: switch on the negotiated mode, sign what we received.
    bool rev1 = HAVE_MSGR2_FEATURE(peer_supported_features_, REVISION_1);
    crypto_ = ceph::crypto::onwire::rxtx_t::create_handler_pair(
        cct, auth_meta_, /*new_nonce_format=*/rev1, /*crossed=*/true);
    auto sig = auth_meta_.session_key.empty()
                   ? sha256_digest_t()
                   : auth_meta_.session_key.hmac_sha256(cct, pre_auth_rx_);
    auto sig_frame = AuthSignatureFrame::Encode(sig);
    pre_auth_ = false;
    pre_auth_rx_.clear();
    co_await write_frame(sig_frame);
    co_return true;
  }
  if (!more && !was_challenge && auth_meta_.authorizer_challenge) {
    auto f = AuthReplyMoreFrame::Encode(reply);
    co_await write_frame(f);
    co_return false;
  }
  ldout(cct, 1) << "bad authorizer from " << peer_entity_ << dendl;
  auth_meta_.authorizer_challenge.reset();
  co_await send_bad_method(r);
  co_return false;
}

rt::Task<void> Msgr2Conn::handshake() {
  auto* cct = srv_.cct_;
  co_await banner_exchange();

  enum { HELLO, AUTH, AUTH_MORE, SIGN, COMPRESSION, SESSION } state = HELLO;
  for (;;) {
    RxFrame f = co_await read_frame();
    auto& payload = f.segments.back();
    switch (f.tag) {
      case Tag::HELLO: {
        if (state != HELLO) protocol_error("unexpected HELLO");
        auto hello = HelloFrame::Decode(payload);
        peer_type_ = hello.entity_type();
        state = AUTH;
        break;
      }
      case Tag::AUTH_REQUEST: {
        if (state != AUTH) protocol_error("unexpected AUTH_REQUEST");
        auto req = AuthRequestFrame::Decode(payload);
        auth_meta_.auth_method = req.method();
        auth_meta_.con_mode = srv_.auth_registry_.pick_mode(
            peer_type_, auth_meta_.auth_method, req.preferred_modes());
        if (auth_meta_.con_mode == CEPH_CON_MODE_UNKNOWN) {
          co_await send_bad_method(-EOPNOTSUPP);
          break;
        }
        bool done = co_await handle_auth(req.auth_payload(), false);
        state = done ? SIGN : (auth_meta_.authorizer_challenge ? AUTH_MORE : AUTH);
        break;
      }
      case Tag::AUTH_REQUEST_MORE: {
        if (state != AUTH_MORE) protocol_error("unexpected AUTH_REQUEST_MORE");
        auto req = AuthRequestMoreFrame::Decode(payload);
        bool done = co_await handle_auth(req.auth_payload(), true);
        state = done ? SIGN : AUTH;
        break;
      }
      case Tag::AUTH_SIGNATURE: {
        if (state != SIGN) protocol_error("unexpected AUTH_SIGNATURE");
        auto sig = AuthSignatureFrame::Decode(payload);
        auto expect = auth_meta_.session_key.empty()
                          ? sha256_digest_t()
                          : auth_meta_.session_key.hmac_sha256(cct, pre_auth_tx_);
        if (sig.signature() != expect) protocol_error("pre-auth signature mismatch");
        pre_auth_tx_.clear();
        state = HAVE_MSGR2_FEATURE(peer_supported_features_, COMPRESSION)
                    ? COMPRESSION : SESSION;
        break;
      }
      case Tag::COMPRESSION_REQUEST: {
        if (state != COMPRESSION) protocol_error("unexpected COMPRESSION_REQUEST");
        // No on-wire compression: it costs latency on the hot path.
        auto done = CompressionDoneFrame::Encode(false, Compressor::COMP_ALG_NONE);
        co_await write_frame(done);
        state = SESSION;
        break;
      }
      case Tag::CLIENT_IDENT: {
        if (state != SESSION) protocol_error("unexpected CLIENT_IDENT");
        auto ident = ClientIdentFrame::Decode(payload);
        if (ident.addrs().empty() || ident.addrs().front() == entity_addr_t())
          protocol_error("client ident without address");
        peer_ident_addrs_ = ident.addrs();
        // Clients are known by this number (watches, locks, fan-out acks): it
        // must be the ticket's, and a client's key makes nothing but a client.
        if (peer_type_ == CEPH_ENTITY_TYPE_CLIENT) {
          if (uint64_t(ident.gid()) != peer_global_id_)
            protocol_error("client " + std::to_string(ident.gid()) + " has the ticket of client " +
                           std::to_string(peer_global_id_));
        } else if (auth_meta_.auth_method == CEPH_AUTH_CEPHX && peer_entity_.is_client()) {
          protocol_error("a client's ticket from a peer that says it is no client");
        }
        peer_name_ = entity_name_t(peer_type_, ident.gid());
        uint64_t missing = msgr2_required & ~ident.supported_features();
        if (missing) {
          auto f2 = IdentMissingFeaturesFrame::Encode(missing);
          co_await write_frame(f2);
          protocol_error("client misses required features");
        }
        features_ = ident.supported_features() & srv_.features_supported_;
        // Clients are lossy: no session cookie, no reconnect.
        auto server_ident = ServerIdentFrame::Encode(
            srv_.myaddrs_, srv_.myname_.num(), ++srv_.global_seq_,
            srv_.features_supported_, msgr2_required,
            (uint64_t)CEPH_MSG_CONNECT_LOSSY, (uint64_t)0);
        co_await write_frame(server_ident);
        ldout(cct, 5) << "ready: " << peer_name_ << " " << peer_entity_
                      << " mode " << ceph_con_mode_name(auth_meta_.con_mode)
                      << dendl;
        co_return;
      }
      case Tag::SESSION_RECONNECT:
        protocol_error("reconnect on a lossy server connection");
      default:
        protocol_error("unexpected frame in handshake: " +
                       std::to_string(static_cast<int>(f.tag)));
    }
  }
}

rt::Task<void> Msgr2Conn::client_handshake() {
  auto* cct = srv_.cct_;
  limit_handshake_time();
  co_await banner_exchange();
  RxFrame f = co_await read_frame();
  if (f.tag != Tag::HELLO) protocol_error("expected HELLO");
  {
    auto hello = HelloFrame::Decode(f.segments.back());
    if (hello.entity_type() != peer_type_) protocol_error("peer is not the expected type");
  }

  // Authenticate with a cephx authorizer for the peer's service.
  if (!srv_.authorizer_fn_) throw NetError("no authorizer source");
  auth_meta_.authorizer.reset(srv_.authorizer_fn_(peer_type_));
  if (!auth_meta_.authorizer) throw NetError("cannot build an authorizer");
  auth_meta_.auth_method = auth_meta_.authorizer->protocol;
  std::vector<uint32_t> modes;
  srv_.auth_registry_.get_supported_modes(peer_type_, auth_meta_.auth_method, &modes);
  {
    auto req = AuthRequestFrame::Encode(auth_meta_.auth_method, modes,
                                        auth_meta_.authorizer->bl);
    co_await write_frame(req);
  }
  for (;;) {
    f = co_await read_frame();
    auto& payload = f.segments.back();
    if (f.tag == Tag::AUTH_REPLY_MORE) {
      auto more = AuthReplyMoreFrame::Decode(payload);
      auth_meta_.authorizer->add_challenge(cct, more.auth_payload());
      auto req = AuthRequestMoreFrame::Encode(auth_meta_.authorizer->bl);
      co_await write_frame(req);
    } else if (f.tag == Tag::AUTH_DONE) {
      auto done = AuthDoneFrame::Decode(payload);
      auth_meta_.con_mode = done.con_mode();
      auto p = done.auth_payload().cbegin();
      if (!auth_meta_.authorizer->verify_reply(p, &auth_meta_.connection_secret))
        protocol_error("authorizer reply does not verify");
      auth_meta_.session_key = auth_meta_.authorizer->session_key;
      break;
    } else if (f.tag == Tag::AUTH_BAD_METHOD) {
      throw NetError("peer refused our authorizer");
    } else {
      protocol_error("unexpected frame during auth");
    }
  }
  bool rev1 = HAVE_MSGR2_FEATURE(peer_supported_features_, REVISION_1);
  crypto_ = ceph::crypto::onwire::rxtx_t::create_handler_pair(
      cct, auth_meta_, /*new_nonce_format=*/rev1, /*crossed=*/false);
  {
    auto sig = auth_meta_.session_key.empty()
                   ? sha256_digest_t()
                   : auth_meta_.session_key.hmac_sha256(cct, pre_auth_rx_);
    pre_auth_ = false;
    pre_auth_rx_.clear();
    auto sig_frame = AuthSignatureFrame::Encode(sig);
    co_await write_frame(sig_frame);
  }
  f = co_await read_frame();
  if (f.tag != Tag::AUTH_SIGNATURE) protocol_error("expected AUTH_SIGNATURE");
  {
    auto sig = AuthSignatureFrame::Decode(f.segments.back());
    auto expect = auth_meta_.session_key.empty()
                      ? sha256_digest_t()
                      : auth_meta_.session_key.hmac_sha256(cct, pre_auth_tx_);
    if (sig.signature() != expect) protocol_error("pre-auth signature mismatch");
    pre_auth_tx_.clear();
  }
  if (HAVE_MSGR2_FEATURE(peer_supported_features_, COMPRESSION)) {
    auto req = CompressionRequestFrame::Encode(false, std::vector<uint32_t>());
    co_await write_frame(req);
    f = co_await read_frame();
    if (f.tag != Tag::COMPRESSION_DONE) protocol_error("expected COMPRESSION_DONE");
  }
  {
    auto ident = ClientIdentFrame::Encode(
        srv_.myaddrs_, peer_socket_addr_, srv_.myname_.num(), ++srv_.global_seq_,
        srv_.features_supported_, msgr2_required, (uint64_t)CEPH_MSG_CONNECT_LOSSY,
        (uint64_t)0);
    co_await write_frame(ident);
  }
  f = co_await read_frame();
  if (f.tag == Tag::IDENT_MISSING_FEATURES) protocol_error("peer misses required features");
  if (f.tag != Tag::SERVER_IDENT) protocol_error("expected SERVER_IDENT");
  auto sident = ServerIdentFrame::Decode(f.segments.back());
  peer_name_ = entity_name_t(peer_type_, sident.gid());
  features_ = sident.supported_features() & srv_.features_supported_;
  ready_ = true;
  ldout(cct, 5) << "connected to " << peer_name_ << " mode "
                << ceph_con_mode_name(auth_meta_.con_mode) << dendl;
}

void Msgr2Conn::limit_handshake_time() {
  const std::chrono::seconds limit(srv_.cct_->_conf->ms_connection_ready_timeout);
  if (limit.count() == 0) return;
  rt::spawn([](std::weak_ptr<Msgr2Conn> w, rt::Reactor& r, std::chrono::seconds limit)
                -> rt::Task<void> {
    co_await r.sleep_for(limit);
    if (auto c = w.lock(); c && !c->ready_ && !c->closed()) {
      c->handshake_timed_out();
    }
  }(weak_from_this(), *r_, limit));
}

void Msgr2Conn::handshake_timed_out() {
  ldout(srv_.cct_, 1) << "closing: handshake timed out" << dendl;
  close();
}

void Msgr2Conn::start_reading() { rt::spawn(client_read()); }

rt::Task<void> Msgr2Conn::client_read() {
  auto self = shared_from_this();
  try {
    co_await read_loop();
  } catch (const std::exception& e) {
    ldout(srv_.cct_, 1) << "closing: " << e.what() << dendl;
  }
  close();
}

void Msgr2Conn::handle_message(segment_bls_t& segments) {
  static const long long stall_us = getenv("NVOSD_STALL_US") ? atoll(getenv("NVOSD_STALL_US")) : 0;
  auto t0 = std::chrono::steady_clock::now();
  utime_t recv_stamp = ceph_clock_now();
  auto cpu_now = [] {
    timespec ts;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return ts.tv_sec * 1000000LL + ts.tv_nsec / 1000;
  };
  long long c0 = stall_us ? cpu_now() : 0;
  int type = -1;
  auto note = [&](const char* stage) {
    if (!stall_us) return;
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0).count();
    if (us >= stall_us)
      fprintf(stderr, "message stall %lld us (cpu %lld us): %s type 0x%x from %s\n", (long long)us,
              cpu_now() - c0, stage, type,
              (std::string(ceph_entity_type_name(peer_name_.type())) + "." + std::to_string(peer_name_.num())).c_str());
  };
  // header() below is a cast of this segment, whatever its length.
  if (segments.empty() || segments[0].length() != sizeof(ceph_msg_header2))
    protocol_error("bad message header length");
  auto frame = MessageFrame::Decode(segments);
  ceph_msg_header2 h2 = frame.header();
  ceph_msg_header header{h2.seq, h2.tid, h2.type, h2.priority, h2.version,
                         ceph_le32(frame.front_len()),
                         ceph_le32(frame.middle_len()),
                         ceph_le32(frame.data_len()), h2.data_off,
                         peer_name_, h2.compat_version, h2.reserved,
                         ceph_le32(0)};
  ceph_msg_footer footer{ceph_le32(0), ceph_le32(0), ceph_le32(0),
                         ceph_le64(0), h2.flags};
  type = h2.type;
  Message* raw = decode_message(srv_.cct_, 0, header, footer, frame.front(),
                                frame.middle(), frame.data(), nullptr);
  note("decode");
  if (g_send_stats_on) {
    g_send_stats.rx++;
    g_send_stats.decode_us += us_since(t0);
  }
  t0 = std::chrono::steady_clock::now();
  if (stall_us) c0 = cpu_now();
  if (!raw) protocol_error("cannot decode message type " + std::to_string(h2.type));
  auto m = ceph::ref_t<Message>(raw, false);
  if (m->get_seq() <= in_seq_) return;  // old message, drop
  if (!ceph_con_) {
    ceph_con_ = ceph::make_ref<CephConnection>(srv_.cct_, weak_from_this());
    ceph_con_->set_peer_type(peer_name_.type());
    ceph_con_->set_peer_id(peer_name_.num());
    ceph_con_->set_features(features_);
    ceph_con_->set_socket_addr(peer_socket_addr_);
    ceph_con_->set_peer_addr(peer_socket_addr_);
  }
  m->set_connection(ceph_con_);
  m->set_recv_stamp(recv_stamp);
  in_seq_ = m->get_seq();
  auto th = std::chrono::steady_clock::now();
  srv_.handler_(shared_from_this(), std::move(m));
  if (g_send_stats_on) g_send_stats.handle_us += us_since(th);
  note("handle");
}

rt::Task<void> Msgr2Conn::read_loop() {
  for (;;) {
    RxFrame f = co_await read_frame();
    switch (f.tag) {
      case Tag::MESSAGE:
        handle_message(f.segments);
        break;
      case Tag::KEEPALIVE2: {
        auto ka = KeepAliveFrame::Decode(f.segments.back());
        auto ack = KeepAliveFrameAck::Encode(ka.timestamp());
        outq_.claim_append(ack.get_buffer(tx_asm_));
        kick();
        break;
      }
      case Tag::ACK:
      case Tag::KEEPALIVE2_ACK:
        break;  // lossy: nothing to retransmit
      default:
        protocol_error("unexpected frame: " + std::to_string(static_cast<int>(f.tag)));
    }
  }
}

rt::Task<void> Msgr2Conn::run() {
  auto self = shared_from_this();
  try {
    limit_handshake_time();
    co_await handshake();
    ready_ = true;
    co_await read_loop();
  } catch (const std::exception& e) {
    ldout(srv_.cct_, 1) << "closing: " << e.what() << dendl;
  }
  close();
}

void Msgr2Conn::send(ceph::ref_t<Message> m) {
  if (closed_) return;
  if (auto* cur = rt::Reactor::current_or_null(); cur && cur != r_) {
    r_->post([self = shared_from_this(), m = std::move(m)]() mutable { self->send(std::move(m)); });
    return;
  }
  auto t0 = std::chrono::steady_clock::now();
  m->set_seq(++out_seq_);
  m->encode(features_, 0);
  if (g_send_stats_on) {
    g_send_stats.n++;
    g_send_stats.encode_us += us_since(t0);
    t0 = std::chrono::steady_clock::now();
  }
  auto& h = m->get_header();
  auto& ft = m->get_footer();
  ceph_msg_header2 h2{h.seq, h.tid, h.type, h.priority, h.version,
                      ceph_le32(0), h.data_off, ceph_le64(in_seq_),
                      ft.flags, h.compat_version, h.reserved};
  auto frame = MessageFrame::Encode(h2, m->get_payload(), m->get_middle(),
                                    m->get_data());
  outq_.claim_append(frame.get_buffer(tx_asm_));
  if (g_send_stats_on) {
    g_send_stats.frame_us += us_since(t0);
    t0 = std::chrono::steady_clock::now();
  }
  kick();
  if (g_send_stats_on) g_send_stats.write_us += us_since(t0);
}

// Send queued frames: straight from the caller while the socket takes them
// (the usual case), else by the flush task once it is writable again.
void Msgr2Conn::kick() {
  if (writing_ || closed_) return;
  try {
    if (g_send_stats_on) g_send_stats.writes++;
    if (stream_.try_write(outq_)) return;
  } catch (const std::exception& e) {
    ldout(srv_.cct_, 1) << "write failed: " << e.what() << dendl;
    close();
    return;
  }
  rt::spawn(flush());
}

rt::Task<void> Msgr2Conn::flush() {
  auto self = shared_from_this();
  writing_ = true;
  try {
    while (outq_.length() && !closed_) {
      ceph::bufferlist bl;
      bl.swap(outq_);
      if (g_send_stats_on) g_send_stats.writes++;
      co_await stream_.write_all(bl);
    }
  } catch (const std::exception& e) {
    ldout(srv_.cct_, 1) << "write failed: " << e.what() << dendl;
    close();
  }
  writing_ = false;
}

}  // namespace nvosd::net
