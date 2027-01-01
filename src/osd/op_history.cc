#include "osd/op_history.h"

#include <sstream>

#include "include/rados.h"

namespace nvosd::osd {

namespace {
double seconds(OpEvents::Clock::duration d) { return std::chrono::duration<double>(d).count(); }
utime_t real_time(OpEvents::Time t, OpEvents::Time now, utime_t real) {
  const auto ago = std::chrono::duration_cast<std::chrono::nanoseconds>(now - t).count();
  const int64_t ns = int64_t(real.to_nsec()) - ago;
  return ns < 0 ? utime_t() : utime_t(time_t(ns / 1000000000), int(ns % 1000000000));
}

std::string describe(const KeptOp& op) {
  std::ostringstream s;
  s << (op.replica ? "osd_repop(" : "osd_op(") << op.reqid << " " << op.pgid << " " << op.oid;
  if (!op.replica) {
    s << " [";
    for (size_t i = 0; i < op.parts.size(); ++i) {
      const auto& p = op.parts[i];
      s << (i ? "," : "") << ceph_osd_op_name(p.op);
      if (p.off || p.len) s << " " << p.off << "~" << p.len;
    }
    if (op.more_parts) s << ",... " << op.more_parts << " more";
    s << "]";
  }
  s << " e" << op.epoch << ")";
  return s.str();
}

struct Line {
  OpEvents::Time at;
  std::string text;
};
std::vector<Line> lines(const KeptOp& op) {
  std::vector<Line> out;
  for (size_t i = 0; i < op.events.n; ++i) {
    if (i + 1 == op.events.n && op.events.more)
      out.push_back({op.events.events[i].at, "(" + std::to_string(op.events.more) + " events left out)"});
    out.push_back({op.events.events[i].at, event_name(op.events.events[i])});
  }
  if (op.store) {
    using T = store::CommitTrack;
    const T& s = *op.store;
    auto add = [&](T::Time t, std::string what) {
      if (t != T::Time{}) out.push_back({t, std::move(what)});
    };
    add(s.began, "store: commit began");
    for (int c = 0; c < T::kCauses; ++c)
      add(s.waits[c].from, std::string("store: waiting, ") + T::name(T::Cause(c)));
    add(s.applied, "store: applied");
    add(s.written, "store: written");
    add(s.durable, "store: durable");
    std::stable_sort(out.begin(), out.end(), [](const Line& a, const Line& b) { return a.at < b.at; });
  }
  return out;
}

void dump_tags(const store::CommitTrack& t, ceph::Formatter* f) {
  using T = store::CommitTrack;
  auto tag = [&](const char* name, uint64_t count) {
    f->open_object_section("tag");
    f->dump_string("tag", name);
    f->dump_unsigned("count", count);
  };
  for (int c = 0; c < T::kCauses; ++c)
    if (const auto& w = t.waits[c]; w.n) {
      tag(T::name(T::Cause(c)), w.n);
      f->dump_float("duration", double(w.ns) / 1e9);
      f->close_section();
    }
  if (t.split) {
    tag("split", t.split);
    f->dump_unsigned("pieces", t.pieces);
    f->close_section();
  }
  if (t.clones) tag("clone", 1), f->close_section();
  if (t.beside_ckpt) tag("ckpt_running", 1), f->close_section();
}
}  // namespace

void dump_op(const KeptOp& op, OpEvents::Time now, utime_t real, bool in_flight, ceph::Formatter* f) {
  if (!op.events.on()) return;
  f->dump_string("description", describe(op));
  f->dump_stream("initiated_at") << real_time(op.events.from(), now, real);
  const double age = std::max(0.0, seconds(now - op.events.from()));
  f->dump_float("age", age);
  f->dump_float("duration", in_flight ? age : seconds(op.took()));
  f->dump_bool("continuous", false);
  f->open_object_section("type_data");
  f->dump_string("flag_point", event_name(op.events.last()));
  if (!op.replica) {
    f->open_object_section("client_info");
    f->dump_stream("client") << op.reqid.name;
    f->dump_stream("client_addr") << op.addr;
    f->dump_unsigned("tid", op.reqid.tid);
    f->close_section();
  }
  f->open_array_section("events");
  OpEvents::Time before = op.events.from();
  for (auto& l : lines(op)) {
    f->open_object_section("event");
    f->dump_string("event", l.text);
    f->dump_stream("time") << real_time(l.at, now, real);
    f->dump_float("duration", seconds(l.at - before));
    f->close_section();
    before = l.at;
  }
  f->close_section();
  f->open_array_section("tags");
  if (op.store) dump_tags(*op.store, f);
  f->close_section();
  f->close_section();
}

void dump_ops(const std::vector<KeptOpRef>& ops, HistoryDump how, const HistoryOptions& o, OpEvents::Time now,
              utime_t real, ceph::Formatter* f) {
  const auto whole = [](std::chrono::nanoseconds d) { return std::chrono::duration_cast<std::chrono::seconds>(d).count(); };
  const bool in_flight = how == HistoryDump::kInFlight;
  f->open_object_section(in_flight ? "ops_in_flight" : how == HistoryDump::kSlow ? "OpHistory slow ops" : "op_history");
  if (how == HistoryDump::kSlow) {
    f->dump_int("num to keep", int64_t(o.slow_size));
    f->dump_float("threshold to keep", seconds(o.slow));
  } else if (!in_flight) {
    f->dump_int("size", int64_t(o.size));
    f->dump_int("duration", whole(o.duration));
  }
  f->open_array_section(how == HistoryDump::kSlow ? "Ops" : "ops");
  for (auto& op : ops) {
    f->open_object_section(how == HistoryDump::kSlow ? "Op" : "op");
    dump_op(*op, now, real, in_flight, f);
    f->close_section();
  }
  f->close_section();
  if (in_flight) f->dump_int("num_ops", int64_t(ops.size()));
  f->close_section();
}

}  // namespace nvosd::osd
