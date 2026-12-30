// Non-blocking TCP on the reactor. Errors and EOF throw NetError.
#pragma once

#include <sys/socket.h>
#include <sys/uio.h>

#include <cstddef>
#include <memory>
#include <stdexcept>
#include <string>

#include "include/buffer.h"
#include "rt/reactor.h"
#include "rt/task.h"

namespace nvosd::net {

struct NetError : std::runtime_error {
  using std::runtime_error::runtime_error;
};

class TcpStream {
 public:
  // Owns fd, also when it throws.
  TcpStream(rt::Reactor& r, int fd);
  ~TcpStream();
  TcpStream(const TcpStream&) = delete;
  TcpStream& operator=(const TcpStream&) = delete;

  int fd() const { return fd_; }

  // Read exactly n bytes into p. Small reads are served from a receive
  // buffer, so one frame usually costs one recv() call.
  rt::Task<void> read_exact(char* p, size_t n);
  // Read exactly n bytes into a new aligned buffer: byte `skew` (less than
  // align) of what is read lies aligned.
  rt::Task<ceph::bufferptr> read_ptr(size_t n, unsigned align = 8, unsigned skew = 0);
  // Write every byte of bl (writev, no copy).
  rt::Task<void> write_all(const ceph::bufferlist& bl);
  // Write what the socket takes now (no waiting); the written bytes leave
  // bl. Returns true when bl is empty. Throws NetError on a broken socket.
  bool try_write(ceph::bufferlist& bl);
  // After try_write() returned false: until the socket takes more.
  rt::Task<void> wait_writable();
  // Bytes since the start, both ways.
  uint64_t received() const { return received_; }
  // Received, and not taken by a read yet.
  size_t unread() const { return rend_ - rstart_; }
  uint64_t sent() const { return sent_; }
  // Of those sent, what the peer's machine has taken. (It stops when the peer
  // does not read and its receive buffer is full.)
  uint64_t acked() const;
  // The peer has closed or reset the connection, though there may be more to
  // read: for those who do not read now.
  bool hung_up() const;
  void close();
  // Close with a reset (RST): what is under way in either direction is lost.
  void abort();

 private:
  rt::Task<void> fill();  // at least one more byte into the receive buffer

  rt::Reactor& r_;
  int fd_;
  rt::FdWatch* w_ = nullptr;
  std::unique_ptr<char[]> rbuf_;
  size_t rstart_ = 0, rend_ = 0;
  uint64_t received_ = 0, sent_ = 0;
  static constexpr size_t kRbufSize = 64 * 1024;
};

// The core (of cores) that serves a connection from port. By port / 2: Linux
// gives connect() even ports (bind() the odd ones), so port % cores would
// leave the odd cores without clients, and with 2 cores put them all on one.
inline unsigned port_core(unsigned port, unsigned cores) { return cores <= 1 ? 0 : (port / 2) % cores; }

// Connect to addr (non-blocking, on the reactor); returns a non-blocking fd
// with TCP_NODELAY set. Throws NetError.
// port_mod > 1: connect from a local port p with port_core(p, port_mod) ==
// port_rem (the accepting OSD serves the connection on port_core(p, its cores)).
rt::Task<int> tcp_connect(rt::Reactor& r, const sockaddr* addr, socklen_t len,
                          unsigned port_mod = 0, unsigned port_rem = 0);

class TcpListener {
 public:
  // Listen on host:port (IPv4 or IPv6 literal); port 0 picks a free port.
  TcpListener(rt::Reactor& r, const std::string& host, int port);
  ~TcpListener();
  int port() const { return port_; }
  // Accept one connection; returns a non-blocking fd with TCP_NODELAY set.
  // Throws NetError (out of file descriptors or memory, for one): the
  // listener is still good, and a later call may succeed.
  // Returns -1 if the listener is destroyed meanwhile.
  rt::Task<int> accept();
  // False once the listener is destroyed (outlives it).
  std::shared_ptr<const bool> open() const { return open_; }

 private:
  rt::Reactor& r_;
  int fd_;
  int port_;
  rt::FdWatch* w_;
  // Cleared by the destructor, for an accept() it leaves waiting.
  std::shared_ptr<bool> open_ = std::make_shared<bool>(true);
};

}  // namespace nvosd::net
