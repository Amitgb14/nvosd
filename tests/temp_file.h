// A file for a test's store that goes with the process, however that ends (a
// failed test, an abort, SIGKILL, the child of a death test): it has no name.
#pragma once

#include <stdlib.h>
#include <unistd.h>

#include <string>

class TempFile {
 public:
  TempFile() {
    char p[] = "/var/tmp/nvosd-test-XXXXXX";  // (not /tmp: that may not do O_DIRECT)
    fd_ = mkstemp(p);
    if (fd_ < 0) return;
    unlink(p);
    path_ = "/proc/" + std::to_string(getpid()) + "/fd/" + std::to_string(fd_);
  }
  ~TempFile() {
    if (fd_ >= 0) close(fd_);
  }
  TempFile(const TempFile&) = delete;
  TempFile& operator=(const TempFile&) = delete;
  // Opens the file, as a name does, also in other processes while this one
  // lives. It takes no suffix: a second file is a second TempFile. Empty: there
  // is no file.
  const std::string& path() const { return path_; }

 private:
  int fd_;
  std::string path_;
};
