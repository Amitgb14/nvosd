#include "net/tcp.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>
#include <vector>

namespace nvosd::net {

namespace {
[[noreturn]] void fail(const std::string& what, int err) {
  throw NetError(what + ": " + std::strerror(err));
}
}  // namespace

TcpStream::TcpStream(rt::Reactor& r, int fd)
    : r_(r), fd_(fd), w_(&r.watch(fd)), rbuf_(new char[kRbufSize]) {}

TcpStream::~TcpStream() { close(); }

void TcpStream::close() {
  if (fd_ >= 0) {
    r_.unwatch(fd_);
    ::close(fd_);
    fd_ = -1;
  }
}

rt::Task<void> TcpStream::fill() {
  if (rstart_ == rend_) rstart_ = rend_ = 0;
  for (;;) {
    if (fd_ < 0) throw NetError("connection closed");
    ssize_t k = ::recv(fd_, rbuf_.get() + rend_, kRbufSize - rend_, 0);
    if (k > 0) {
      rend_ += k;
      co_return;
    }
    if (k == 0) throw NetError("peer closed the connection");
    if (errno == EAGAIN) {
      co_await w_->readable();
    } else if (errno != EINTR) {
      fail("recv", errno);
    }
  }
}

rt::Task<void> TcpStream::read_exact(char* p, size_t n) {
  while (n > 0) {
    size_t have = rend_ - rstart_;
    if (have > 0) {
      size_t k = std::min(have, n);
      std::memcpy(p, rbuf_.get() + rstart_, k);
      rstart_ += k;
      p += k;
      n -= k;
      continue;
    }
    if (n >= kRbufSize / 2) {
      // Large read: straight into the destination, no copy.
      if (fd_ < 0) throw NetError("connection closed");
      ssize_t k = ::recv(fd_, p, n, 0);
      if (k > 0) {
        p += k;
        n -= k;
      } else if (k == 0) {
        throw NetError("peer closed the connection");
      } else if (errno == EAGAIN) {
        co_await w_->readable();
      } else if (errno != EINTR) {
        fail("recv", errno);
      }
      continue;
    }
    co_await fill();
  }
}

rt::Task<ceph::bufferptr> TcpStream::read_ptr(size_t n, unsigned align) {
  ceph::bufferptr bp = ceph::buffer::create_aligned(n, std::max(align, 8u));
  co_await read_exact(bp.c_str(), n);
  co_return bp;
}

rt::Task<void> TcpStream::write_all(const ceph::bufferlist& bl) {
  std::vector<iovec> iov;
  iov.reserve(bl.get_num_buffers());
  for (const auto& b : bl.buffers()) {
    if (b.length()) iov.push_back({const_cast<char*>(b.c_str()), b.length()});
  }
  size_t i = 0;
  while (i < iov.size()) {
    if (fd_ < 0) throw NetError("connection closed");
    msghdr mh{};
    mh.msg_iov = &iov[i];
    mh.msg_iovlen = std::min<size_t>(iov.size() - i, IOV_MAX);
    ssize_t k = ::sendmsg(fd_, &mh, MSG_NOSIGNAL);
    if (k < 0) {
      if (errno == EAGAIN) {
        co_await w_->writable();
        continue;
      }
      if (errno == EINTR) continue;
      fail("sendmsg", errno);
    }
    size_t left = k;
    while (left > 0 && i < iov.size()) {
      if (left >= iov[i].iov_len) {
        left -= iov[i].iov_len;
        ++i;
      } else {
        iov[i].iov_base = static_cast<char*>(iov[i].iov_base) + left;
        iov[i].iov_len -= left;
        left = 0;
      }
    }
  }
}

bool TcpStream::try_write(ceph::bufferlist& bl) {
  while (bl.length()) {
    if (fd_ < 0) throw NetError("connection closed");
    iovec iov[64];
    int n = 0;
    for (const auto& b : bl.buffers()) {
      if (!b.length()) continue;
      iov[n++] = {const_cast<char*>(b.c_str()), b.length()};
      if (n == 64) break;
    }
    msghdr mh{};
    mh.msg_iov = iov;
    mh.msg_iovlen = n;
    ssize_t k = ::sendmsg(fd_, &mh, MSG_NOSIGNAL);
    if (k < 0) {
      if (errno == EAGAIN) return false;
      if (errno == EINTR) continue;
      fail("sendmsg", errno);
    }
    bl.splice(0, k);
  }
  return true;
}

rt::Task<int> tcp_connect(rt::Reactor& r, const sockaddr* addr, socklen_t len) {
  int fd = ::socket(addr->sa_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) fail("socket", errno);
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  if (::connect(fd, addr, len) < 0) {
    if (errno != EINPROGRESS) {
      int e = errno;
      ::close(fd);
      fail("connect", e);
    }
    auto& w = r.watch(fd);
    co_await w.writable();
    r.unwatch(fd);
    int err = 0;
    socklen_t elen = sizeof err;
    getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen);
    if (err) {
      ::close(fd);
      fail("connect", err);
    }
  }
  co_return fd;
}

TcpListener::TcpListener(rt::Reactor& r, const std::string& host, int port) : r_(r) {
  sockaddr_storage ss{};
  socklen_t len;
  auto* s4 = reinterpret_cast<sockaddr_in*>(&ss);
  auto* s6 = reinterpret_cast<sockaddr_in6*>(&ss);
  if (inet_pton(AF_INET, host.c_str(), &s4->sin_addr) == 1) {
    s4->sin_family = AF_INET;
    s4->sin_port = htons(port);
    len = sizeof *s4;
  } else if (inet_pton(AF_INET6, host.c_str(), &s6->sin6_addr) == 1) {
    s6->sin6_family = AF_INET6;
    s6->sin6_port = htons(port);
    len = sizeof *s6;
  } else {
    throw NetError("not an IP address: " + host);
  }
  fd_ = ::socket(ss.ss_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd_ < 0) fail("socket", errno);
  int one = 1;
  setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  if (::bind(fd_, reinterpret_cast<sockaddr*>(&ss), len) < 0) {
    int e = errno;
    ::close(fd_);
    fail("bind " + host + ":" + std::to_string(port), e);
  }
  if (::listen(fd_, 1024) < 0) fail("listen", errno);
  getsockname(fd_, reinterpret_cast<sockaddr*>(&ss), &len);
  port_ = ntohs(ss.ss_family == AF_INET ? s4->sin_port : s6->sin6_port);
  w_ = &r_.watch(fd_);
}

TcpListener::~TcpListener() {
  r_.unwatch(fd_);
  ::close(fd_);
}

rt::Task<int> TcpListener::accept() {
  for (;;) {
    int fd = ::accept4(fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (fd >= 0) {
      int one = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
      co_return fd;
    }
    if (errno == EAGAIN) {
      co_await w_->readable();
    } else if (errno != EINTR && errno != ECONNABORTED) {
      fail("accept", errno);
    }
  }
}

}  // namespace nvosd::net
