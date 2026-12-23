// Whether the OSDMap has us up, and our boot and mark-down requests to the
// monitors. Apart from the OSD so that it can be tested by itself. Core 0.
#pragma once

#include <chrono>
#include <utility>

#include "rt/reactor.h"
#include "rt/task.h"

namespace nvosd::osd {

class BootState {
 public:
  enum class Change { kNone, kUp, kDown };

  // A new map, which has us up (at our addresses) or not.
  Change on_map(bool up) {
    if (up == up_) return Change::kNone;
    up_ = up;
    boot_sent_ = false;  // answered, or to be sent again
    return up ? Change::kUp : Change::kDown;
  }
  // Not up and not asked yet: at start, and when wrongly marked down. Never
  // once we are leaving: the map would have us up with no process behind it.
  bool should_boot() const { return !up_ && !boot_sent_ && !leaving_; }
  void boot_sent() { boot_sent_ = true; }
  // The monitors answered the mark-down: done, or refused (nodown, or too
  // few OSDs up).
  void mark_down_answered() { answered_ = true; }
  bool leaving() const { return leaving_; }

  // Shutting down: no boot from here on. Asks the monitors, through
  // send_mark_down, to mark us down, and waits for the map that does or for
  // their answer. A boot still on its way is waited for first: it would
  // have us up after we are gone. False if that took longer than timeout.
  template <class F>
  rt::Task<bool> leave(rt::Reactor& r, rt::Clock::duration timeout, F send_mark_down) {
    leaving_ = true;
    const auto deadline = rt::Clock::now() + timeout;
    bool sent = false;
    while (up_ || boot_sent_) {
      if (up_ && !sent) {
        sent = true;
        send_mark_down();
      }
      if (sent && answered_) break;
      if (rt::Clock::now() >= deadline) co_return false;
      co_await r.sleep_for(std::chrono::milliseconds(10));
    }
    co_return true;
  }

 private:
  bool up_ = false;
  bool boot_sent_ = false;  // and not up since
  bool leaving_ = false;
  bool answered_ = false;
};

}  // namespace nvosd::osd
