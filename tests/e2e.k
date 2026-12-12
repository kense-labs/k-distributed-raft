import std;
import distributed_raft from "..";
import os;
fn elect(path: const u8[:], n: distributed_raft::Node&, other: const u8[:], peer: distributed_raft::Node&) {
    var r = distributed_raft::Request { .. }; var reply = distributed_raft::Reply { .. };
    for j in 2 { assert(distributed_raft::record_tick(path, n, 3, r) == 0 && r.term == 0); }
    assert(distributed_raft::record_tick(path, n, 3, r) == 0 && n.role == 1 && r.term == n.term);
    assert(distributed_raft::receive(other, peer, r, true, reply) == 0 && reply.ok);
    assert(distributed_raft::record_reply(path, n, reply, true) == 0 && n.role == 2);
}
fn send(path: const u8[:], n: distributed_raft::Node&, other: const u8[:], peer: distributed_raft::Node&, code: i64) {
    var r = distributed_raft::Request { .. }; var reply = distributed_raft::Reply { .. };
    assert(distributed_raft::prepare(n, peer.id, r) == 0);
    print("send ", n.id, "->", peer.id, " prev=", r.prev, " expected=", code, " peer-term=", peer.term); flush_stdout();
    assert(distributed_raft::receive(other, peer, r, false, reply) == code);
    assert(distributed_raft::record_reply(path, n, reply, false) == code);
}
fn append(path: const u8[:], n: distributed_raft::Node&, data: const u8[:]) {
    assert(distributed_raft::record_proposal(path, n, data) == 0);
}
fn replay(path: const u8[:], n: distributed_raft::Node&) {
    var fresh = distributed_raft::Node { .. }; var e = distributed_raft::Entry { .. };
    assert(distributed_raft::restore(path, n.id, 3, fresh) && fresh.role == 0 && fresh.committed == 2 && fresh.count == 2);
    assert(distributed_raft::take(fresh, e) == 0 && e.term == 1 && e.data[..] == "a\0b");
    assert(distributed_raft::take(fresh, e) == 0 && e.term == 2 && e.data[..] == "replacement");
    assert(distributed_raft::take(fresh, e) == 7 && fresh.applied == 2);
}
fn main() {
    var dir = str(""); assert(temp_dir(dir)); let prefix = str(dir, "/raft-", random_seed());
    let x = str(prefix, "-1"); let y = str(prefix, "-2"); let z = str(prefix, "-3");
    defer { delete_file(x); delete_file(y); delete_file(z); }
    var a = distributed_raft::Node { 1, 3, .. }; var b = distributed_raft::Node { 2, 3, .. }; var c = distributed_raft::Node { 3, 3, .. };
    elect(x, a, y, b);
    assert(distributed_raft::restore(y, 2, 3, b) && b.voted == 1);
    var vote = distributed_raft::Request { 3, 1, .. }; var reply = distributed_raft::Reply { .. };
    assert(distributed_raft::receive(y, b, vote, true, reply) == 3 && !reply.ok);
    append(x, a, "a\0b"); assert(a.committed == 0);
    send(x, a, y, b, 0); assert(a.committed == 1 && b.committed == 0);
    append(x, a, "isolated"); assert(a.committed == 1);
    var late = distributed_raft::Request { .. }; assert(distributed_raft::prepare(a, 2, late) == 0);
    elect(y, b, z, c); assert(b.term == 2);
    send(y, b, z, c, 4); send(y, b, z, c, 0);
    assert(c.count == 1 && b.committed == 0);
    append(y, b, "replacement"); send(y, b, z, c, 0); assert(b.committed == 2);
    assert(distributed_raft::receive(y, b, late, false, reply) == 2 && !reply.ok && reply.term == 2);
    assert(distributed_raft::record_reply(x, a, reply, false) == 5 && a.role == 0);
    send(y, b, x, a, 0); send(y, b, z, c, 0);
    var heartbeat = distributed_raft::Request { .. }; assert(distributed_raft::prepare(b, 1, heartbeat) == 0);
    for j in 2 { assert(distributed_raft::receive(x, a, heartbeat, false, reply) == 0 && a.count == 2 && a.committed == 2); }
    var conflict = distributed_raft::Request { 2, 2, 1, 1, 2, distributed_raft::Entry { 1, "lost" } };
    assert(distributed_raft::receive(x, a, conflict, false, reply) == 9 && !reply.ok && a.log[2].data[..] == "replacement");
    var bad = heartbeat; bad.prev = 65;
    assert(distributed_raft::apply_entry(a, bad, reply) == 1 && distributed_raft::raft_diagnostic(1) == "invalid input");
    var isolated = distributed_raft::Node { 3, 3, .. }; reply = distributed_raft::Reply { 7, 8, false, 0 };
    assert(distributed_raft::receive("", isolated, vote, true, reply) == 1);
    assert(distributed_raft::receive("", isolated, heartbeat, false, reply) == 8 && isolated.term == 0 && reply.sender == 7);
    replay(x, a); replay(y, b); replay(z, c);
    var bytes = str(""); assert(read_file(x, bytes)); bytes[10] = bytes[10] ^ 1;
    assert(write_file_atomic(x, bytes) && !distributed_raft::restore(x, 1, 3, a) && a.committed == 2);
    assert(!distributed_raft::publish(x, a, a));
    print("K0788 election, partition, repair, restart and replay OK");
    print("E2E OK");
}
