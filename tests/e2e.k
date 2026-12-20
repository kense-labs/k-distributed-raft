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
    resize();
    learner_replay();
    chunks();
    snapshot_replay();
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
    var bad = heartbeat; bad.prev = -1;
    assert(distributed_raft::apply_entry(a, bad, reply) == 1 && distributed_raft::raft_diagnostic(1) == "invalid input");
    var isolated = distributed_raft::Node { 3, 3, .. }; reply = distributed_raft::Reply { 7, 8, false, 0 };
    assert(distributed_raft::receive("", isolated, vote, true, reply) == 1);
    assert(distributed_raft::receive("", isolated, heartbeat, false, reply) == 8 && isolated.term == 0 && reply.sender == 7);
    replay(x, a); replay(y, b); replay(z, c);
    var bytes = str(""); assert(read_file(x, bytes)); bytes[10] = bytes[10] ^ 1;
    assert(write_file_atomic(x, bytes) && !distributed_raft::restore(x, 1, 3, a) && a.committed == 2);
    assert(!distributed_raft::publish(x, a, a));
    for rc in 11 { assert(distributed_raft::raft_diagnostic(rc).len > 0); }
    var bad_prev = distributed_raft::Request { 2, 2, 1, 2, 1, distributed_raft::Entry { 1, "x" } };
    assert(distributed_raft::apply_entry(a, bad_prev, reply) == 1);
    var conflict2 = distributed_raft::Request { 2, 2, 0, 0, 2, distributed_raft::Entry { 1, "diff" } };
    assert(distributed_raft::apply_entry(a, conflict2, reply) == 9);
    assert(!distributed_raft::publish(str(prefix, "-absent"), a, a));
    print("K0788 election, partition, repair, restart and replay OK");
    print("E2E OK");
}

fn snapshot_replay() {
    var dir = str(""); assert(temp_dir(dir)); let prefix = str(dir, "/raft-snapshot-", random_seed());
    let x = str(prefix, "-1"); let y = str(prefix, "-2"); let z = str(prefix, "-3");
    defer { delete_file(x); delete_file(y); delete_file(z); }
    var a = distributed_raft::Node { 1, 3, .. }; var b = distributed_raft::Node { 2, 3, .. }; var c = distributed_raft::Node { 3, 3, .. };
    elect(x, a, y, b);
    var state = str(""); var e = distributed_raft::Entry { .. };
    var first = str(""); var packet = str(""); var ack = distributed_raft::Reply { .. };
    for i in 130 {
        var data = str(""); data.push(i as u8);
        append(x, a, data); send(x, a, y, b, 0);
        assert(a.committed == i + 1 && distributed_raft::take(a, e) == 0 && e.data[..] == data[..]); state.append(data);
        if i == 63 || i == 127 {
            send(x, a, y, b, 0);
            assert(distributed_raft::record_proposal(x, a, "full") == 6 && a.count == i + 1);
            assert(distributed_raft::checkpoint(x, a, i, state) == 1);
            assert(distributed_raft::checkpoint("", a, i + 1, state) == 8 && a.base == i - 63);
            assert(distributed_raft::checkpoint(x, a, i + 1, state) == 0);
            assert(a.count == a.base && a.base == i + 1 && a.image[..] == state[..]);
            assert(distributed_raft::snapshot(a, packet) == 0);
            if i == 63 { first.append(packet); }
            assert(distributed_raft::receive_snapshot(y, b, packet, ack) == 0 && ack.ok && b.base == i + 1);
            assert(distributed_raft::restore(y, 2, 3, b) && b.applied == b.base && b.image[..] == state[..]);
        }
    }
    var r = distributed_raft::Request { .. };
    assert(distributed_raft::prepare(a, 3, r) == 10);
    var damaged = str(packet); damaged[30] = damaged[30] ^ 1;
    assert(distributed_raft::receive_snapshot(z, c, damaged, ack) == 1 && c.base == 0 && !file_exists(z));
    assert(distributed_raft::receive_snapshot("", c, packet, ack) == 8 && c.base == 0);
    for j in 2 { assert(distributed_raft::receive_snapshot(z, c, packet, ack) == 0 && ack.ok && ack.index == 128); }
    assert(distributed_raft::record_reply(x, a, ack, false) == 0 && a.next[3] == 129);
    assert(distributed_raft::receive_snapshot(z, c, first, ack) == 10 && !ack.ok && c.base == 128);
    send(x, a, z, c, 0); send(x, a, z, c, 0); send(x, a, y, b, 0);
    for id in 1..4 {
        let path = if id == 1 { x[..] } else if id == 2 { y[..] } else { z[..] };
        var fresh = distributed_raft::Node { .. };
        assert(distributed_raft::restore(path, id, 3, fresh) && fresh.base == 128 && fresh.applied == 128 && fresh.committed == 130);
        var result = str(fresh.image); for j in 2 { assert(distributed_raft::take(fresh, e) == 0); result.append(e.data); }
        assert(result == state && distributed_raft::take(fresh, e) == 7);
    }
    print("K0788 checkpoint 64/128, lagging replica installed snapshot and recovered 130 entries");
}

fn chunks() {
    var dir = str(""); assert(temp_dir(dir)); let prefix = str(dir, "/krs-", random_seed());
    let x = str(prefix, "-1"); let y = str(prefix, "-2"); let z = str(prefix, "-3"); let file = str(prefix, "-partial");
    defer { delete_file(x); delete_file(y); delete_file(z); delete_file(file); }
    var a = distributed_raft::Node { 1, 3, .. }; var b = distributed_raft::Node { 2, 3, .. }; var c = distributed_raft::Node { 3, 3, .. };
    elect(x, a, y, b); append(x, a, "set"); send(x, a, y, b, 0);
    var e = distributed_raft::Entry { .. }; assert(distributed_raft::take(a, e) == 0);
    var image = str(""); for i in 98304 { image.push((i % 251) as u8); }
    assert(distributed_raft::checkpoint("/nonexistent_raft_dir/snap", a, 1, image) == 8);
    assert(distributed_raft::checkpoint(x, a, 1, image) == 0 && a.external == image.len && a.image.len == 0);
    let side = str(x, ".snapshot-1-", a.digest); let other = str(z, ".snapshot-1-", a.digest);
    defer { delete_file(side); delete_file(other); }
    var msg = str(""); assert(distributed_raft::snapshot(a, msg) == 1);
    assert(distributed_raft::snapshot_packet(x, a, msg) == 0 && msg.len == image.len + 34);
    var t = distributed_raft::Transfer { .. }; var frame = str(""); var ack = distributed_raft::Reply { sender: 7, .. };
    assert(distributed_raft::make_chunk(msg, 4096, 4096, frame) == 0);
    assert(distributed_raft::accept_chunk(t, frame) == 4 && t.header.len == 0);
    for i in 24 {
        assert(distributed_raft::make_chunk(msg, i * 4096, 4096, frame) == 0);
        var broken = str(frame); broken[54] = broken[54] ^ 1;
        assert(distributed_raft::accept_chunk(t, broken) == 1 && t.data.len == i * 4096);
        assert(distributed_raft::accept_chunk(t, frame) == 0 && distributed_raft::accept_chunk(t, frame) == 0 && t.data.len == (i + 1) * 4096);
        if i == 7 {
            assert(distributed_raft::finish_transfer(z, c, t, ack) == 4 && ack.sender == 7 && !file_exists(z));
            assert(distributed_raft::save_transfer(file, t)); distributed_raft::reset_transfer(t);
            assert(distributed_raft::resume_transfer(file, t) && t.data.len == 32768);
            assert(append_file(file, "x") && !distributed_raft::resume_transfer(file, t) && t.data.len == 32768);
        }
    }
    assert(distributed_raft::finish_transfer("", c, t, ack) == 8 && c.base == 0 && ack.sender == 7);
    for j in 2 { assert(distributed_raft::finish_transfer(z, c, t, ack) == 0 && ack.index == 1 && ack.ok); }
    assert(distributed_raft::record_reply(x, a, ack, false) == 0);
    assert(distributed_raft::restore(z, 3, 3, c) && c.applied == 1 && c.external == image.len);
    var restored = str(""); assert(distributed_raft::read_image(z, c, restored) && restored == image);
    append(x, a, "tail"); send(x, a, z, c, 0); send(x, a, z, c, 0);
    assert(distributed_raft::restore(z, 3, 3, c) && distributed_raft::take(c, e) == 0 && e.data[..] == "tail");
    assert(distributed_raft::checkpoint(z, c, 2, "small") == 0 && !file_exists(other));
    assert(distributed_raft::restore(z, 3, 3, c) && c.image[..] == "small" && c.external == 0);
    image[1] = 9; assert(write_file_atomic(side, image));
    assert(!distributed_raft::restore(x, 1, 3, c) && c.id == 3 && c.image[..] == "small");
    print("K0788 98304-byte snapshot resumed at 32768, verified before install and suffix replay");
}

fn learner_replay() {
    var dir = str(""); assert(temp_dir(dir)); let prefix = str(dir, "/learn-", random_seed());
    let x = str(prefix, "-1"); let y = str(prefix, "-2"); let z = str(prefix, "-7");
    defer { delete_file(x); delete_file(y); delete_file(z); }
    var a = distributed_raft::Node { 1, 3, .. }; var b = distributed_raft::Node { 2, 3, .. }; var l = distributed_raft::Node { .. };
    elect(x, a, y, b);
    append(x, a, "first"); send(x, a, y, b, 0);
    var e = distributed_raft::Entry { .. }; assert(distributed_raft::take(a, e) == 0);
    assert(distributed_raft::checkpoint(x, a, 1, "first") == 0);
    assert(distributed_raft::record_learner("", a, 7, true) == 8 && !distributed_raft::learner(a, 7));
    assert(distributed_raft::record_learner(x, a, 7, true) == 0);
    assert(distributed_raft::new_learner(7, 3, l));
    var r = distributed_raft::Request { .. }; var ack = distributed_raft::Reply { .. };
    assert(distributed_raft::prepare(a, 7, r) == 10);
    var packet = str(""); assert(distributed_raft::snapshot_packet(x, a, packet) == 0);
    assert(distributed_raft::receive_snapshot(z, l, packet, ack) == 0 && l.base == 1);
    assert(distributed_raft::record_reply(x, a, ack, false) == 0 && distributed_raft::caught_up(a, 7));
    append(x, a, "second"); send(x, a, z, l, 0);
    assert(l.count == 2 && a.committed == 1 && !distributed_raft::caught_up(a, 7));
    send(x, a, y, b, 0); send(x, a, z, l, 0);
    assert(distributed_raft::caught_up(a, 7) && l.committed == 2);
    assert(distributed_raft::restore(z, 7, 3, l) && l.image[..] == "first" && distributed_raft::learner(l, 7));
    assert(distributed_raft::take(l, e) == 0 && e.data[..] == "second");
    assert(distributed_raft::record_tick(z, l, 1, r) == 5 && l.term == 1);
    let ballot = distributed_raft::Request { 2, 2, 2, 1, .. };
    assert(distributed_raft::receive(z, l, ballot, true, ack) == 1 && l.voted == 0);
    assert(distributed_raft::restore(x, 1, 3, a) && distributed_raft::learner(a, 7));
    elect(x, a, y, b); assert(a.next[7] == 1 && !distributed_raft::caught_up(a, 7));
    assert(distributed_raft::record_learner(x, a, 7, false) == 0);
    assert(distributed_raft::restore(x, 1, 3, a) && !distributed_raft::learner(a, 7));
    assert(distributed_raft::record_learner(x, a, 7, true) == 1);
    assert(distributed_raft::record_reply(x, a, ack, false) == 1);
    print("K0788 learner snapshot, suffix, quorum exclusion, restart and retirement OK");
}

fn resize() {
    var dir = str(""); assert(temp_dir(dir)); let prefix = str(dir, "/resize-", random_seed());
    let x = str(prefix, "-1"); let y = str(prefix, "-2"); let z = str(prefix, "-3"); let w = str(prefix, "-4");
    defer { delete_file(x); delete_file(y); delete_file(z); delete_file(w); }
    var a = distributed_raft::Node { 1, 3, .. }; var b = distributed_raft::Node { 2, 3, .. };
    var c = distributed_raft::Node { 3, 3, .. }; var d = distributed_raft::Node { .. };
    assert(distributed_raft::new_learner(4, 3, d));
    elect(x, a, y, b);
    append(x, a, "start"); send(x, a, y, b, 0);
    assert(distributed_raft::record_learner(x, a, 4, true) == 0);
    assert(distributed_raft::record_config(x, a, 4) == 5);
    send(x, a, w, d, 0);
    assert(distributed_raft::record_config("", a, 4) == 8 && a.count == 1);
    assert(distributed_raft::record_config(x, a, 4) == 0);
    send(x, a, y, b, 0); assert(a.committed == 1 && distributed_raft::record_config(x, a, 4) == 5);
    var rollback = b; var ack = distributed_raft::Reply { .. };
    let replace = distributed_raft::Request { 3, 2, 1, 1, 1, distributed_raft::Entry { 2, "replace" } };
    assert(distributed_raft::apply_entry(rollback, replace, ack) == 0 && !distributed_raft::member(rollback, 4));
    send(x, a, w, d, 0); assert(a.committed == 2 && distributed_raft::member(d, 4));
    send(x, a, y, b, 0); send(x, a, w, d, 0);
    assert(distributed_raft::restore(x, 1, 3, a) && distributed_raft::active(a).target == 4);
    var req = distributed_raft::Request { .. };
    assert(distributed_raft::record_tick(x, a, 1, req) == 0);
    assert(distributed_raft::receive(y, b, req, true, ack) == 0);
    assert(distributed_raft::record_reply(x, a, ack, true) == 0 && a.role == 1);
    assert(distributed_raft::receive(w, d, req, true, ack) == 0);
    assert(distributed_raft::record_reply(x, a, ack, true) == 0 && a.role == 2);
    append(x, a, "resume"); send(x, a, y, b, 0); send(x, a, w, d, 0);
    assert(distributed_raft::record_config(x, a, 3) == 5);
    assert(distributed_raft::record_config(x, a, 4) == 0);
    send(x, a, y, b, 0); assert(a.committed == 3);
    send(x, a, w, d, 0); assert(a.committed == 4 && distributed_raft::active(a).old == 4);
    var e = distributed_raft::Entry { .. };
    for j in 4 {
        assert(distributed_raft::take(a, e) == 0);
        if j == 1 || j == 3 { assert(e.config != 0 && e.data.len == 0); }
    }
    assert(distributed_raft::checkpoint(x, a, 4, "start-resume") == 0);
    var packet = str(""); var frame = str(""); var transfer = distributed_raft::Transfer { .. };
    assert(distributed_raft::snapshot_packet(x, a, packet) == 0);
    assert(distributed_raft::make_chunk(packet, 0, 100, frame) == 0 && distributed_raft::accept_chunk(transfer, frame) == 0);
    assert(distributed_raft::finish_transfer(z, c, transfer, ack) == 0);
    assert(distributed_raft::restore(z, 3, 3, c) && distributed_raft::active(c).old == 4 && c.base == 4);
    assert(distributed_raft::record_reply(x, a, ack, false) == 0);
    assert(distributed_raft::record_config(x, a, 3) == 0);
    send(x, a, y, b, 0); assert(a.committed == 4);
    send(x, a, w, d, 0); assert(a.committed == 5);
    assert(distributed_raft::record_config(x, a, 3) == 0);
    assert(distributed_raft::record_learner(x, a, 4, false) == 1);
    send(x, a, w, d, 0); assert(a.committed == 5 && distributed_raft::learner(d, 4));
    send(x, a, y, b, 0); assert(a.committed == 6);
    send(x, a, w, d, 0);
    assert(distributed_raft::restore(w, 4, 3, d) && d.committed == 6 && distributed_raft::campaign(d, req) == 5);
    assert(distributed_raft::record_learner(x, a, 4, false) == 0);
    assert(distributed_raft::restore(x, 1, 3, a) && distributed_raft::active(a).old == 3 && a.committed == 6);
    print("K0788 joint 3->4->3, restart, rollback, snapshot and demotion OK");
}
