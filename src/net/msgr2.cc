#include "net/msgr2.h"

#include <array>
#include <charconv>
#include <chrono>
#include <cstring>
#include <iostream>
#include <random>

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>

#include "auth/AuthAuthorizeHandler.h"
#include "common/ceph_strings.h"
#include "common/dout.h"
#include "compressor/Compressor.h"
#include "include/ceph_features.h"
#include "include/msgr.h"
#include "include/stringify.h"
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

// A session's receiver acknowledges this many messages or bytes at once, or
// after kAckDelay what there is: an ACK frame per message would cost a write of
// a replica more than it is worth. The sender keeps what is not acknowledged.
constexpr uint64_t kAckMessages = 64, kAckBytes = 1 << 20;
constexpr auto kAckDelay = std::chrono::milliseconds(100);

// What a peer may send us before it has authenticated, in all: we keep it
// for the signatures. (Tickets and authorizers are a few KB.)
constexpr uint64_t kMaxPreAuthBytes = 1 << 20;

// Every frame after authentication that is not a message is much smaller.
constexpr uint64_t kMaxControlFrame = 4096;

// The most in all segments of a message together, whoever sends it. An OSD's push has
// an object whole, with its omap and all its clones, so this is what the length of one
// segment can say, less what is added to it on the wire (that sum has 32 bits, too).
constexpr uint64_t kMaxMessage = UINT32_MAX - 4096;
// In secure mode, the most in one segment on the wire. It is read into one buffer, and
// decrypted by one call of OpenSSL, whose length is an int. (What it does with a
// negative one depends on the CPU: some of its AES-GCM routines refuse it, others write
// past the end of the buffer. So whoever reads a segment into several buffers must keep
// this limit for each of them.)
constexpr uint32_t kMaxSecureSegment = INT32_MAX;

// The data of an op that is too long is read in pieces of this size, into one buffer.
constexpr uint32_t kDiscardPiece = 256 << 10;

// A client's message holds its share until it is freed, wherever that is.
struct ShareHook final : Message::CompletionHook {
  ShareHook(Message* m, ClientBudget::Share s, std::shared_ptr<OpUnderWay> o)
      : CompletionHook(m), share(std::move(s)), op(std::move(o)) {}
  void finish(int) override {}
  ClientBudget::Share share;
  uint64_t more = 0;  // of it: charge_more()
  std::shared_ptr<OpUnderWay> op;  // null: not an op, or answered
  bool too_long = false;
};

// A peer whose host is gone, or the network to it, closes nothing. Only this
// tells when we have nothing to send.
void find_dead_peer(int fd) {
  const int on = 1, idle = 60, every = 10, times = 3;
  setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &on, sizeof on);
  setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof idle);
  setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &every, sizeof every);
  setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &times, sizeof times);
}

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

void hold_share(Message& m, ClientBudget::Share s, std::shared_ptr<OpUnderWay> op, bool too_long) {
  auto* h = new ShareHook(&m, std::move(s), std::move(op));
  h->too_long = too_long;
  m.set_completion_hook(h);
}

std::shared_ptr<OpUnderWay> answered(Message& m) {
  // (Only we set these hooks.)
  auto* h = static_cast<ShareHook*>(m.get_completion_hook());
  return h ? std::exchange(h->op, nullptr) : nullptr;
}

bool too_long(const Message& m) {
  // (Only we set these hooks.)
  auto* h = static_cast<const ShareHook*>(const_cast<Message&>(m).get_completion_hook());
  return h && h->too_long;
}

void charge_more(Message& m, uint64_t bytes) {
  // (Only we set these hooks.)
  auto* h = static_cast<ShareHook*>(m.get_completion_hook());
  if (!h || bytes <= h->more) return;
  h->share.grow(bytes - h->more);
  h->more = bytes;
}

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
  find_dead_peer(fd);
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
                                                         unsigned port_rem,
                                                         std::shared_ptr<OutSession> session) {
  // Now, not when we identify ourselves: an attempt that was given up, but
  // whose handshake is still under way, must not pass for a later one.
  const uint64_t global_seq = ++global_seq_;
  int fd = co_await tcp_connect(rt::Reactor::current(), addr.get_sockaddr(),
                                addr.get_sockaddr_len(), port_mod, port_rem);
  auto conn = std::make_shared<Msgr2Conn>(*this, fd, addr, true, peer_type, std::move(session),
                                          global_seq);
  try {
    co_await conn->client_handshake();
  } catch (...) {
    conn->close();
    throw;
  }
  co_return conn;
}

Msgr2Conn::Msgr2Conn(Msgr2Server& srv, int fd, const entity_addr_t& peer, bool client,
                     int peer_type, std::shared_ptr<OutSession> out, uint64_t global_seq)
    : srv_(srv),
      stream_(rt::Reactor::current(), fd),
      peer_socket_addr_(peer),
      tx_asm_(&crypto_, false, srv.cct_->_conf->ms_crc_data, &compression_),
      rx_asm_(&crypto_, false, srv.cct_->_conf->ms_crc_data, &compression_),
      data_crc_(srv.cct_->_conf->ms_crc_data),
      peer_type_(peer_type),
      global_seq_(global_seq),
      number_([] {
        static std::atomic<uint64_t> last{0};
        return ++last;
      }()),
      out_(std::move(out)),
      r_(&rt::Reactor::current()),
      client_(client) {
  compression_.rx = std::make_unique<ceph::compression::onwire::RxHandler>(
      srv.cct_, std::make_shared<NoCompression>());
}

Msgr2Conn::~Msgr2Conn() = default;

void Msgr2Conn::close() {
  // (No reactor on this thread: the reactors are stopped, at exit.)
  if (auto* cur = rt::Reactor::current_or_null(); cur && cur != r_) {
    r_->post_batched([self = shared_from_this()] { self->close(); });
    return;
  }
  if (closed_) return;
  // What was sent before goes out first, as it would have at once.
  if (kick_queued_) {
    kick_queued_ = false;  // (write_queued() may close)
    write_queued();
  }
  closed_ = true;
  stream_.close();
  outq_.clear();
  queue_changed();
  share_wait_.cancel();
  if (room_) room_->set_if_on_reactor();
  if (auto f = std::move(on_close_)) f();
}

rt::Task<ceph::bufferptr> Msgr2Conn::read_bytes(size_t n, unsigned align, unsigned skew) {
  if (pre_auth_ && pre_auth_rx_.length() + n > kMaxPreAuthBytes)
    protocol_error("too much data before authentication");
  auto bp = co_await stream_.read_ptr(n, align, skew);
  if (pre_auth_) pre_auth_rx_.append(bp);
  co_return bp;
}

rt::Task<void> Msgr2Conn::write_bl(ceph::bufferlist bl) {
  if (cut_now()) throw NetError("cut (injected)");
  if (pre_auth_) pre_auth_tx_.append(bl);
  co_await stream_.write_all(bl);
}

template <class F>
rt::Task<void> Msgr2Conn::write_frame(F& frame) {
  co_await write_bl(frame.get_buffer(tx_asm_));
}

// How far into segment i of another OSD's message what should lie aligned begins.
// The data of a replicated write usually starts with the length of its first
// write: what follows it goes to the disk from here, if it lies aligned
// (Store::commit()). It is copied if something else comes first (the name of an
// xattr that the same transaction sets or removes before), and in an encrypted
// frame, whose type cannot be read yet.
static unsigned data_skew(const ceph::msgr::v2::segment_bls_t& segments, size_t i, uint32_t len) {
  constexpr size_t kData = 3;  // (after the header, front and middle)
  constexpr unsigned kLength = sizeof(ceph_le32);
  if (i != kData || len < kLength + CEPH_PAGE_SIZE || segments[0].length() < sizeof(ceph_msg_header2)) return 0;
  ceph_msg_header2 h;
  segments[0].begin().copy(sizeof h, reinterpret_cast<char*>(&h));
  return h.type == MSG_OSD_REPOP ? kLength : 0;
}

rt::Task<Msgr2Conn::RxFrame> Msgr2Conn::read_frame() {
  for (;;) {
    if (cut_now()) throw NetError("cut (injected)");
    ceph::bufferlist preamble;
    preamble.push_back(co_await read_bytes(rx_asm_.get_preamble_onwire_len()));
    Tag tag = rx_asm_.disassemble_preamble(preamble);
    RxFrame f{tag, {}, {}};
    const uint64_t bytes = check_length(tag);  // before there is a buffer for it
    if (tag == Tag::MESSAGE && limited_ && srv_.limits_.message && bytes > srv_.limits_.message) {
      if (co_await read_too_long(preamble, bytes, f)) co_return f;
      continue;
    }
    if (limited_) {
      if (tag == Tag::MESSAGE) {
        f.share = srv_.limits_.budget->try_take(bytes);
        if (!f.share) f.share = co_await srv_.limits_.budget->wait(share_wait_, bytes);
        if (closed_) throw NetError("connection closed");
      }
      in_message_ = true;
    }
    for (size_t i = 0; i < rx_asm_.get_num_segments(); ++i) {
      f.segments.emplace_back();
      if (uint32_t len = rx_asm_.get_segment_onwire_len(i); len > 0)
        f.segments.back().push_back(
            co_await read_bytes(len, rx_asm_.get_segment_align(i),
                                tag == Tag::MESSAGE && peer_entity_.is_osd() ? data_skew(f.segments, i, len) : 0));
    }
    ceph::bufferlist epilogue;
    if (uint32_t len = rx_asm_.get_epilogue_onwire_len(); len > 0)
      epilogue.push_back(co_await read_bytes(len));
    in_message_ = false;
    if (rx_asm_.disassemble_segments(preamble, f.segments.data(), epilogue))
      co_return f;
    // The sender aborted this frame (late_flags); read the next one.
  }
}

// An op with more data than a message may have (check_length()): all but the data is kept.
// The data is read, so that the connection goes on after it and the op can be answered, and
// checked as always, but in one small buffer: the op's data is that buffer many times over.
// So it has its length, can be decoded as any other, and takes no memory. False: the
// sender aborted the frame. What is no op is refused as soon as its header is here.
rt::Task<bool> Msgr2Conn::read_too_long(ceph::bufferlist& preamble, uint64_t bytes, RxFrame& f) {
  constexpr size_t kData = 3;  // (after the header, front and middle)
  constexpr uint32_t kHeader = sizeof(ceph_msg_header2);
  static_assert(kHeader <= FRAME_PREAMBLE_INLINE_SIZE);  // all of it is in the preamble of a secure frame
  static_assert(kDiscardPiece % CRYPTO_BLOCK_SIZE == 0);
  auto* rx = crypto_.rx.get();
  auto check_crc = [this](uint32_t crc, uint32_t expected) {
    if (data_crc_ && crc != expected) protocol_error("bad crc in a message that is too long");
  };
  // (As for any other frame: see NoCompression.)
  if (reinterpret_cast<const preamble_block_t*>(preamble.c_str())->flags & FRAME_EARLY_DATA_COMPRESSED)
    protocol_error("a compressed message that is too long");
  in_message_ = true;
  f.segments.resize(kData + 1);
  if (rx) {
    preamble.splice(sizeof(preamble_block_t), kHeader, &f.segments[0]);
  } else {
    auto p = co_await read_bytes(kHeader + FRAME_CRC_SIZE);
    ceph_le32 crc;
    std::memcpy(&crc, p.c_str() + kHeader, sizeof crc);
    p.set_length(kHeader);
    f.segments[0].push_back(std::move(p));
    check_crc(f.segments[0].crc32c(-1), crc);
  }
  ceph_msg_header2 h;
  f.segments[0].begin().copy(kHeader, reinterpret_cast<char*>(&h));
  if (h.type != CEPH_MSG_OSD_OP) refuse_length(bytes, "more than the " + std::to_string(srv_.limits_.message) + " it may have");

  const uint32_t data = rx_asm_.get_segment_logical_len(kData);
  const uint64_t kept = bytes - data + std::min(data, kDiscardPiece);
  in_message_ = false;  // (while it waits for its share, nothing is due from the peer)
  f.share = srv_.limits_.budget->try_take(kept);
  if (!f.share) f.share = co_await srv_.limits_.budget->wait(share_wait_, kept);
  if (closed_) throw NetError("connection closed");
  in_message_ = true;

  std::array<uint32_t, kData + 1> crcs;
  crcs.fill(-1);
  if (rx) rx->reset_rx_handler();
  for (size_t i = 1; i < kData; ++i) {
    const uint32_t len = rx_asm_.get_segment_onwire_len(i), logical = rx_asm_.get_segment_logical_len(i);
    if (len == 0) continue;
    auto& bl = f.segments[i];
    bl.push_back(co_await read_bytes(len, rx_asm_.get_segment_align(i)));
    if (rx) {
      rx->authenticated_decrypt_update(bl);
      if (len > logical) bl.splice(logical, len - logical);
    } else {
      crcs[i] = bl.crc32c(-1);
    }
  }
  const uint32_t onwire = rx_asm_.get_segment_onwire_len(kData);
  ceph::bufferptr piece = ceph::buffer::create_aligned(std::min(onwire, kDiscardPiece), CEPH_PAGE_SIZE);
  for (uint32_t left = onwire; left > 0;) {
    const uint32_t n = std::min(left, kDiscardPiece);
    co_await stream_.read_exact(piece.c_str(), n);
    if (rx) {
      ceph::bufferlist bl;
      bl.append(piece, 0, n);
      rx->authenticated_decrypt_update(bl);
    } else if (data_crc_) {
      crcs[kData] = ceph_crc32c(crcs[kData], reinterpret_cast<const unsigned char*>(piece.c_str()), n);
    }
    left -= n;
    // (It can be 4 GiB, and several clients can send such ops at once. yield() would come back in the same
    // pass: while any of them has data here, no timer, no disk I/O and no other connection would get its turn.)
    co_await r_->yield_idle(rt::Clock::duration::zero());
    if (closed_) throw NetError("connection closed");  // (what was read ahead is still in stream_)
  }
  for (uint32_t left = data; left > 0;) {
    const uint32_t n = std::min(left, kDiscardPiece);
    f.segments[kData].append(piece, 0, n);
    left -= n;
  }

  ceph::bufferlist epilogue;
  epilogue.push_back(co_await read_bytes(rx_asm_.get_epilogue_onwire_len()));
  in_message_ = false;
  __u8 status;
  if (rx) {
    rx->authenticated_decrypt_update_final(epilogue);
    status = reinterpret_cast<const epilogue_secure_rev1_block_t*>(epilogue.c_str())->late_status;
  } else {
    auto* e = reinterpret_cast<const epilogue_crc_rev1_block_t*>(epilogue.c_str());
    for (size_t i = 1; i <= kData; ++i) check_crc(crcs[i], e->crc_values[i - 1]);
    status = e->late_status;
  }
  status &= FRAME_LATE_STATUS_ABORTED_MASK;
  if (status != FRAME_LATE_STATUS_COMPLETE && status != FRAME_LATE_STATUS_ABORTED) protocol_error("bad late_status");
  f.too_long = true;
  co_return status == FRAME_LATE_STATUS_COMPLETE;
}

uint64_t Msgr2Conn::check_length(Tag tag) {
  uint64_t bytes = 0, longest = 0;
  for (size_t i = 0; i < rx_asm_.get_num_segments(); ++i) {
    const uint64_t n = rx_asm_.get_segment_logical_len(i);
    bytes += n;
    longest = std::max(longest, n);
  }
  // (Ceph's frame code adds the padding and the crc or tag to a length in 32 bits. For one
  // close to 4 GiB that is next to nothing: nothing would be read for it, by read_bytes()
  // neither counted nor refused, and in secure mode an assert ends the process.)
  if (pre_auth_) {
    if (bytes > kMaxPreAuthBytes) protocol_error("too much data before authentication");
    return bytes;
  }
  if (tag != Tag::MESSAGE || !ready_) {
    if (longest > kMaxControlFrame)
      protocol_error("a frame of type " + std::to_string(static_cast<int>(tag)) + " that is too large");
    return bytes;
  }
  uint64_t most = kMaxMessage;
  if (limited_ && srv_.limits_.message) most = std::min(most, srv_.limits_.message);
  std::string why;
  // An op may have too much data: that is read and thrown away (read_too_long()). All else
  // of it must be within the limit. (librados sends such a frame: msgr2.1, all four segments.)
  const size_t n = rx_asm_.get_num_segments();
  const uint64_t data = n == 4 ? rx_asm_.get_segment_logical_len(3) : 0;
  const bool only_data = bytes > most && most < kMaxMessage && bytes <= kMaxMessage && bytes - data <= most &&
                         rx_asm_.get_is_rev1() && rx_asm_.get_segment_logical_len(0) == sizeof(ceph_msg_header2);
  if (bytes > most && !only_data) {
    why = "more than the " + std::to_string(most) + " it may have";
  } else if (crypto_.rx) {
    // (No sum wraps around any more.)
    for (size_t i = 0; i < n - only_data; ++i)
      if (rx_asm_.get_segment_onwire_len(i) > kMaxSecureSegment)
        why = "with more in one segment than can be decrypted, " + std::to_string(kMaxSecureSegment);
  }
  if (!why.empty()) refuse_length(bytes, why);
  return bytes;
}

void Msgr2Conn::refuse_length(uint64_t bytes, const std::string& why) {
  const std::string what = "a message of " + std::to_string(bytes) + " bytes from " + stringify(peer_name_) + " (" +
                           stringify(peer_entity_) + ") at " + stringify(peer_socket_addr_) + ", " + why;
  if (auto* say = limited_ ? srv_.limits_.say_too_long : srv_.limits_.say_peer_too_long; !say || say->due(rt::Clock::now()))
    lderr(srv_.cct_) << "closing the connection: " << what << dendl;
  protocol_error(what);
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
        // Clients are lossy: no session cookie, no reconnect. So are OSDs
        // that do not ask for a session of our kind.
        uint64_t flags = CEPH_MSG_CONNECT_LOSSY, cookie = 0;
        if (const int osd = peer_osd();
            (ident.flags() & kSessionFlag) && ident.cookie() && osd >= 0 && osd == ident.gid()) {
          // What it sends is for the OSD that was at this address, not for the
          // one that has started there since.
          if (!srv_.myaddrs_.contains(ident.target_addr()))
            protocol_error("session for " + stringify(ident.target_addr()) + ", not us");
          auto g = srv_.sessions_->open(
              {osd, ident.addrs().front(), ident.cookie(), ident.global_seq()}, features_,
              shared_from_this());
          if (g.result != InSessions::Result::kOk) protocol_error("the peer has connected again since");
          co_await run_posted_first();
          in_ = std::move(g.session);
          lossless_ = true;
          flags = kSessionFlag;
          cookie = g.my_cookie;
        }
        auto server_ident = ServerIdentFrame::Encode(
            srv_.myaddrs_, srv_.myname_.num(), ++srv_.global_seq_,
            srv_.features_supported_, msgr2_required, flags, cookie);
        co_await write_frame(server_ident);
        ldout(cct, 5) << "ready: " << peer_name_ << " " << peer_entity_
                      << " mode " << ceph_con_mode_name(auth_meta_.con_mode)
                      << dendl;
        co_return;
      }
      case Tag::SESSION_RECONNECT: {
        if (state != SESSION) protocol_error("unexpected SESSION_RECONNECT");
        const int osd = peer_osd();
        if (osd < 0) protocol_error("reconnect on a lossy server connection");
        auto rec = ReconnectFrame::Decode(payload);
        if (rec.addrs().empty()) protocol_error("reconnect without address");
        auto g = srv_.sessions_->resume(
            {osd, rec.addrs().front(), rec.client_cookie(), rec.global_seq()}, rec.server_cookie(),
            shared_from_this());
        if (g.result == InSessions::Result::kStale)
          protocol_error("the peer has connected again since");
        if (g.result == InSessions::Result::kUnknown) {
          ldout(cct, 1) << "osd." << osd << " goes on with a session we do not have" << dendl;
          auto reset = ResetFrame::Encode(true);
          co_await write_frame(reset);
          break;  // it begins a new one
        }
        co_await run_posted_first();
        in_ = std::move(g.session);
        in_seq_ = g.in_seq;
        lossless_ = true;
        peer_ident_addrs_ = rec.addrs();
        peer_name_ = entity_name_t::OSD(osd);
        features_ = g.features;
        auto ok = ReconnectOkFrame::Encode(g.in_seq);
        co_await write_frame(ok);
        ldout(cct, 5) << "session of osd." << osd << " goes on after message " << g.in_seq << dendl;
        co_return;
      }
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
  if (out_ && out_->peer_cookie_) {  // go on with the session
    auto rec = ReconnectFrame::Encode(srv_.myaddrs_, out_->cookie_, out_->peer_cookie_, global_seq_,
                                      (uint64_t)0, (uint64_t)0);
    co_await write_frame(rec);
    f = co_await read_frame();
    if (f.tag == Tag::SESSION_RECONNECT_OK) {
      const uint64_t got = ReconnectOkFrame::Decode(f.segments.back()).msg_seq();
      if (got + 1 < out_->first() || !out_->acked(got)) protocol_error("bad sequence in RECONNECT_OK");
      peer_name_ = out_->peer_name_;
      features_ = out_->features_;
      lossless_ = ready_ = true;
      ldout(cct, 5) << "connected to " << peer_name_ << " again, " << out_->held()
                    << " messages to send again" << dendl;
      co_return;
    }
    if (f.tag != Tag::SESSION_RESET) protocol_error("expected SESSION_RECONNECT_OK");
    ldout(cct, 1) << "the peer does not know our session, " << out_->held() << " messages dropped"
                  << dendl;
    out_->renew();
    if (out_->on_lost) out_->on_lost();
  }
  const bool offer = out_ && out_->offer_;
  {
    auto ident = ClientIdentFrame::Encode(
        srv_.myaddrs_, peer_socket_addr_, srv_.myname_.num(), global_seq_,
        srv_.features_supported_, msgr2_required,
        (uint64_t)CEPH_MSG_CONNECT_LOSSY | (offer ? kSessionFlag : 0),
        offer ? out_->cookie_ : (uint64_t)0);
    co_await write_frame(ident);
  }
  f = co_await read_frame();
  if (f.tag == Tag::IDENT_MISSING_FEATURES) protocol_error("peer misses required features");
  if (f.tag != Tag::SERVER_IDENT) protocol_error("expected SERVER_IDENT");
  auto sident = ServerIdentFrame::Decode(f.segments.back());
  peer_name_ = entity_name_t(peer_type_, sident.gid());
  features_ = sident.supported_features() & srv_.features_supported_;
  if (offer && (sident.flags() & kSessionFlag) && sident.cookie()) {
    out_->peer_cookie_ = sident.cookie();
    out_->peer_name_ = peer_name_;
    out_->features_ = features_;
    lossless_ = true;
  }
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

void Msgr2Conn::handle_message(RxFrame& f) {
  auto& segments = f.segments;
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
  auto m = ceph::ref_t<Message>(raw, false);
  if (m && f.share)
    hold_share(*m, std::move(f.share), type == CEPH_MSG_OSD_OP ? std::make_shared<OpUnderWay>(ops_) : nullptr, f.too_long);
  if (!m && !in_) protocol_error("cannot decode message type " + std::to_string(h2.type));
  if (h2.seq <= in_seq_) return;  // old message, drop
  // A session: held until the handler has it, so that a later connection's
  // messages, on another core maybe, come after it.
  std::unique_lock<std::mutex> turn;
  if (in_) {
    turn = std::unique_lock(in_->m);
    if (in_->owner != this) throw NetError("the peer has connected again since");
    if (h2.seq != in_->in_seq + 1)
      protocol_error("message " + std::to_string(h2.seq) + " after " + std::to_string(in_->in_seq));
    in_->in_seq = in_seq_ = h2.seq;
    if (!m) {
      // It would be the same the next time, and hold up all that follow.
      lderr(srv_.cct_) << "dropped a message of type " << h2.type << " from " << peer_name_
                       << " that does not decode" << dendl;
      turn.unlock();
      ack_later(0);
      return;
    }
  }
  if (!ceph_con_) {
    ceph_con_ = ceph::make_ref<CephConnection>(srv_.cct_, weak_from_this());
    ceph_con_->set_peer_type(peer_name_.type());
    ceph_con_->set_peer_id(peer_name_.num());
    ceph_con_->set_features(features_);
    ceph_con_->set_socket_addr(peer_socket_addr_);
    ceph_con_->set_peer_addrs(client_ ? entity_addrvec_t(peer_socket_addr_) : peer_ident_addrs_);
  }
  m->set_connection(ceph_con_);
  m->set_recv_stamp(recv_stamp);
  in_seq_ = h2.seq;
  const uint64_t bytes = frame.front_len() + frame.middle_len() + frame.data_len();
  auto th = std::chrono::steady_clock::now();
  srv_.handler_(shared_from_this(), std::move(m));
  if (in_) {
    turn.unlock();
    ack_later(bytes);
  }
  if (g_send_stats_on) g_send_stats.handle_us += us_since(th);
  note("handle");
}

rt::Task<void> Msgr2Conn::read_loop() {
  for (;;) {
    if (too_much_queued()) co_await wait_until_replies_are_read();
    RxFrame f = co_await read_frame();
    switch (f.tag) {
      case Tag::MESSAGE:
        handle_message(f);
        break;
      case Tag::KEEPALIVE2: {
        auto ka = KeepAliveFrame::Decode(f.segments.back());
        auto ack = KeepAliveFrameAck::Encode(ka.timestamp());
        outq_.claim_append(ack.get_buffer(tx_asm_));
        kick();
        break;
      }
      case Tag::ACK:
        // (Lossy: nothing to retransmit.)
        if (out_ && lossless_ && !out_->acked(AckFrame::Decode(f.segments.back()).seq()))
          protocol_error("ACK of a message that was not sent");
        break;
      case Tag::KEEPALIVE2_ACK:
        break;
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
    // The entity is what its key proves; anybody can say that they are an OSD.
    limited_ = srv_.limits_.budget && !peer_entity_.is_osd() && !peer_entity_.is_mon() &&
               !peer_entity_.is_mgr();
    if (limited_) rt::spawn(watch_peer());
    co_await read_loop();
  } catch (const std::exception& e) {
    ldout(srv_.cct_, 1) << "closing: " << e.what() << dendl;
  }
  close();
}

void Msgr2Conn::send(ceph::ref_t<Message> m, std::shared_ptr<OpUnderWay> op) {
  if (closed_) return;
  if (auto* cur = rt::Reactor::current_or_null(); cur && cur != r_) {
    // The answer to a client's only op does not wait for a batch: nothing else comes for it.
    const bool now = at_once_.load(std::memory_order_relaxed) || (op && op->alone());
    auto send = [self = shared_from_this(), m = std::move(m), op = std::move(op)]() mutable {
      self->send(std::move(m), std::move(op));
    };
    if (now) r_->post(std::move(send));  // (after what was batched before)
    else r_->post_batched(std::move(send));
    return;
  }
  op.reset();  // now, and not where it was answered: see OpUnderWay
  transmit(m.get(), ++out_seq_);
}

void Msgr2Conn::transmit(Message* m, uint64_t seq) {
  // (Only what it did not ask for: replies can be many, when it asks for many.)
  const bool notify = limited_ && m->get_type() == CEPH_MSG_WATCH_NOTIFY;
  if (notify && notifies_queued() > srv_.limits_.queued) {
    ldout(srv_.cct_, 1) << "closing: a watcher that does not read, " << notify_bytes_
                        << " bytes of notifies to send" << dendl;
    close();
    return;
  }
  auto t0 = std::chrono::steady_clock::now();
  m->set_seq(seq);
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
  const uint64_t before = outq_.length();
  outq_.claim_append(frame.get_buffer(tx_asm_));
  if (notify) {
    notifies_.push_back({stream_.sent() + outq_.length(), outq_.length() - before});
    notify_bytes_ += notifies_.back().bytes;
  }
  if (g_send_stats_on) g_send_stats.frame_us += us_since(t0);
  kick(m->get_type() == CEPH_MSG_OSD_OPREPLY && !more_to_answer());
}

// Is there an op of this client that we have yet to answer, or one that is here and
// not read yet? If not, nothing will come soon that could go with a reply.
bool Msgr2Conn::more_to_answer() const {
  return ops_->load(std::memory_order_relaxed) > 0 || more_received();
}

// Send queued frames once the tasks ready in this pass of the reactor have
// run (or after ReactorOptions::defer_us): what they queue for this connection
// goes out in one write. now: at once, as to other OSDs (write_at_once()), and
// on another thread, as at exit.
void Msgr2Conn::kick(bool now) {
  if (closed_) return;
  // Counted now, not when written: the limits on what clients have queued
  // look at it before the next message is read, in this round.
  queue_changed();
  if (writing_) return;
  if (now || at_once_.load(std::memory_order_relaxed) || rt::Reactor::current_or_null() != r_) {
    write_queued();
    return;
  }
  if (std::exchange(kick_queued_, true)) return;
  r_->defer([self = shared_from_this()] {
    self->kick_queued_ = false;
    if (self->outq_.length()) self->write_queued();  // (else written meanwhile)
  });
}

// What the socket takes of them now. True: all of it.
bool Msgr2Conn::write_some() {
  ++writes_;
  if (!g_send_stats_on) return stream_.try_write(outq_);
  g_send_stats.writes++;
  const auto t0 = std::chrono::steady_clock::now();
  const bool all = stream_.try_write(outq_);
  g_send_stats.write_us += us_since(t0);
  return all;
}

// Straight from here while the socket takes them (the usual case), else by
// the flush task once it is writable again.
void Msgr2Conn::write_queued() {
  if (closed_) return;
  if (writing_) {
    queue_changed();
    return;
  }
  if (cut_now()) {
    close();
    return;
  }
  try {
    const bool all = write_some();
    queue_changed();
    if (all) return;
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
      if (cut_now()) {
        close();
        break;
      }
      // (More can join the queue while this waits. What is written is freed at
      // once.)
      co_await stream_.wait_writable();
      if (closed_) break;
      write_some();
      queue_changed();
    }
  } catch (const std::exception& e) {
    ldout(srv_.cct_, 1) << "write failed: " << e.what() << dendl;
    close();
  }
  writing_ = false;
}

// --------------------------------------------------- limits for clients

bool Msgr2Conn::too_much_queued() const {
  if (!limited_) return false;
  const auto& l = srv_.limits_;
  const uint64_t n = outq_.length();
  return n > l.queued || (n > l.small && l.all_queued && srv_.queued_ > l.all_queued);
}

// Bytes of notifies in outq_.
uint64_t Msgr2Conn::notifies_queued() {
  while (!notifies_.empty() && notifies_.front().end <= stream_.sent()) {
    notify_bytes_ -= notifies_.front().bytes;
    notifies_.pop_front();
  }
  return notify_bytes_;
}

// outq_ has more or less than when it was last counted. (It is empty nearly
// always when a message has been sent, then there is nothing to count.)
void Msgr2Conn::queue_changed() {
  if (!limited_) return;
  const size_t n = outq_.length();
  srv_.queued_ += n;
  srv_.queued_ -= std::exchange(counted_, n);
  unsent_.store(n != 0, std::memory_order_relaxed);
  if (room_ && !too_much_queued()) room_->set_if_on_reactor();
}

rt::Task<void> Msgr2Conn::wait_until_replies_are_read() {
  ldout(srv_.cct_, 10) << "not reading: " << outq_.length() << " bytes to send" << dendl;
  while (!closed_ && too_much_queued()) {
    room_ = std::make_unique<rt::Event>();
    co_await room_->wait();
    room_.reset();
  }
}

// Close the connection to a peer that is gone or stuck. A connection that is
// not read from would not notice.
rt::Task<void> Msgr2Conn::watch_peer() {
  std::weak_ptr<Msgr2Conn> w = weak_from_this();
  auto& r = *r_;
  const auto limit = srv_.limits_.stalled;
  uint64_t received = 0, taken = 0;
  auto moved = rt::Clock::now();
  for (;;) {
    co_await r.sleep_for(limit / 30);
    auto c = w.lock();
    if (!c || c->closed_) co_return;
    if (c->stream_.hung_up() && (c->share_wait_.waits() || c->room_)) {
      ldout(c->srv_.cct_, 1) << "closing: the peer has closed the connection" << dendl;
      c->close();
      co_return;
    }
    // While we do not read, the end of its stream may be behind data that has no room here, and we
    // never learn that it has closed: its place in the line would hold up all those behind it. But if
    // it gets something then, its kernel answers with a reset. An ACK says nothing new to a client.
    // One at a time: without an answer its machine is gone, and find_dead_peer() asks nothing
    // while something is under way.
    const bool waits = c->share_wait_.waits(), under_way = waits && c->stream_.acked() < c->stream_.sent();
    const bool sending = c->outq_.length() || under_way, receiving = c->in_message_;
    if (waits && !sending) c->send_ack();
    const auto now = rt::Clock::now();
    if (!(sending || receiving) || (sending && c->stream_.acked() != taken) ||
        (receiving && c->stream_.received() != received))
      moved = now;
    received = c->stream_.received();
    // Not what the socket took: it takes more only when a third of its buffer
    // is free, and a slow reader needs long for that.
    taken = c->stream_.acked();
    if (now - moved > limit) {
      ldout(c->srv_.cct_, 1) << "closing: nothing " << (sending ? "taken, " : "received, ")
                             << c->outq_.length() << " bytes to send" << dendl;
      c->close();
      co_return;
    }
  }
}

// -------------------------------------------------------------- sessions

int Msgr2Conn::peer_osd() const {
  if (!srv_.sessions_ || peer_type_ != CEPH_ENTITY_TYPE_OSD || !peer_entity_.is_osd()) return -1;
  int id = -1;
  const std::string& s = peer_entity_.get_id();
  auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), id);
  return ec == std::errc() && end == s.data() + s.size() ? id : -1;
}

// Another core may have served the peer's last connection, and have post()ed
// its messages to this one. We have the session now, so no more of them come;
// but they run later in the reactor's pass than what we would read right away.
// So wait until those posted before now have run. (yield() is too short: it
// comes back in the same pass.) What this core in turn posts to a third one
// goes behind theirs in any case.
rt::Task<void> Msgr2Conn::run_posted_first() {
  struct Posted {
    rt::Reactor& r;
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) {
      r.post([h] { h.resume(); });
    }
    void await_resume() const noexcept {}
  };
  co_await Posted{*r_};
}

void Msgr2Conn::ack_later(uint64_t bytes) {
  ++unacked_;
  unacked_bytes_ += bytes;
  if (unacked_ >= kAckMessages || unacked_bytes_ >= kAckBytes) {
    send_ack();
    return;
  }
  if (std::exchange(ack_timer_, true)) return;
  rt::spawn([](std::weak_ptr<Msgr2Conn> w, rt::Reactor& r) -> rt::Task<void> {
    co_await r.sleep_for(kAckDelay);
    if (auto c = w.lock()) {
      c->ack_timer_ = false;
      if (c->unacked_) c->send_ack();
    }
  }(weak_from_this(), *r_));
}

void Msgr2Conn::send_ack() {
  unacked_ = unacked_bytes_ = 0;
  if (closed_) return;
  auto ack = AckFrame::Encode(in_seq_);
  outq_.claim_append(ack.get_buffer(tx_asm_));
  kick();
}

// Cut in the middle of a frame half of the time, and always with a reset, so
// that what the sockets still hold is lost too.
bool Msgr2Conn::cut_now() {
  if (!srv_.cut_one_in_ || peer_type_ != CEPH_ENTITY_TYPE_OSD || closed_) return false;
  static thread_local std::minstd_rand rng(std::random_device{}());
  if (rng() % srv_.cut_one_in_) return false;
  if (ready_ && !writing_ && outq_.length() > 1 && rng() % 2) {
    ceph::bufferlist part;
    outq_.splice(0, 1 + rng() % (outq_.length() - 1), &part);
    try {
      stream_.try_write(part);
    } catch (const std::exception&) {
    }
  }
  std::cerr << "cut the connection " << (client_ ? "to " : "from ") << peer_name_ << " at "
            << peer_socket_addr_ << (ready_ ? "" : ", in its handshake") << " (injected)" << std::endl;
  stream_.abort();
  return true;
}

}  // namespace nvosd::net
