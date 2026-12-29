// Client fan-out (M5): the replicas of a write ack the client directly,
// saving the replica -> primary -> client hop. Only our client asks for it;
// stock clients see Ceph's protocol unchanged.
//
//   client -> primary   MOSDOp with kOpFanout, sent at an epoch in the PG's
//                       current interval (else the primary answers the
//                       usual way, without kOpFanout).
//   primary -> replicas MOSDRepOp with kRepAckClient in acks_wanted.
//   replica -> client   on commit: MOSDOpReply, flags ONDISK | kOpFanout,
//                       tid = the client's tid, the write's log version,
//                       on the client's own
//                       connection to the replica (found by its global id).
//   replica -> primary  MOSDRepOpReply as usual; ack_type has kRepAckClient
//                       when the client ack was sent.
//   primary -> client   on local commit: MOSDOpReply, flags ACK | kOpFanout,
//                       the same version, and the request's retry attempt.
//                       If a replica could not ack the client, also the
//                       usual reply (ACK | ONDISK) once all have committed.
//
// The client completes a write on the usual reply, or on the primary's
// fan-out reply plus one fan-out ack from every other OSD in the acting set
// (computed from its map at the epoch it sent at). The primary's must answer
// the latest attempt, and the acks must have its version: others are left
// from an earlier attempt or interval, and do not count. The primary still holds
// the object until every replica committed, as before: what others read is
// on every replica.
#pragma once

#include <cstdint>

namespace nvosd::net {
constexpr uint32_t kOpFanout = 0x80000000u;  // MOSDOp and MOSDOpReply flags
constexpr uint8_t kRepAckClient = 0x80;      // MOSDRepOp acks_wanted, MOSDRepOpReply ack_type
// MOSDRepOpReply ack_type, no part of the fan-out: a PG log is written there or waits, so the
// room that the reply tells may be more soon (osd/peer_room.h). Older builds do not look at it.
constexpr uint8_t kRepBehindLog = 0x40;
// The same: the store there is so full that less, or nothing, is held for clients that may send
// writes again (HoldRoom in osd/resent.h).
constexpr uint8_t kRepFilling = 0x20, kRepFilled = 0x10;
}  // namespace nvosd::net
