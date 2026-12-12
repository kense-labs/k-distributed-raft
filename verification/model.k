import std;
import distributed_raft from "..";
fn law(index: i64, expected: bool, actual: bool, post: bool) {
    print(index, " ", if expected { 1 } else { 0 }, " ", if actual { 1 } else { 0 }, " ", if post { 1 } else { 0 });
}
fn main() {
    // Independent majority thresholds for three to seven voters.
    let needed = [2, 3, 3, 4, 4]; var num = 0;
    for size in 3..8 {
        for bits in (1 << (size - 1)) {
            for current in 2 {
                var leader = distributed_raft::Node { 1, size, 3, 1, 1, 0, .. };
                leader.role = 2; leader.leader = 1; leader.log[1] = distributed_raft::Entry { 2 + current, "x" };
                leader.matched[1] = 1;
                var safe = true;
                for i in (size - 1) {
                    let term = if (bits & (1 << i)) != 0 { 3 } else { 2 };
                    let ack = distributed_raft::Reply { i + 2, term, true, 1 };
                    let rc = distributed_raft::acknowledge(leader, ack);
                    let again = distributed_raft::acknowledge(leader, ack);
                    if rc != again || rc != (if term == 3 { 0 } else { 2 }) { safe = false; }
                }
                let want = current == 1 && 1 + popcount(bits as u64) >= needed[size - 3];
                law(num, want, leader.committed == 1, safe && leader.count == 1 && leader.term == 3 && leader.role == 2 && leader.log[1].data[..] == "x"); num += 1;
            }
        }
    }
    for old in 3 { for term in 1..4 { for commit in 4 { for mode in 8 {
        var follower = distributed_raft::Node { 2, 3, 2, 2, 2, old, .. };
        follower.log[1] = distributed_raft::Entry { 1, "a" }; follower.log[2] = distributed_raft::Entry { 1, "b" };
        var req = distributed_raft::Request { 1, term, 1, 1, commit, .. };
        if mode == 1 { req.entry = distributed_raft::Entry { 1, "b" }; }
        if mode == 2 { req.entry = distributed_raft::Entry { 1, "other" }; }
        if mode == 3 { req.entry = distributed_raft::Entry { term, "new" }; }
        if mode == 4 { req.prev = 3; }
        if mode == 5 { req.prev = 2; req.prev_term = term; }
        if mode == 6 { req.sender = 4; }
        if mode == 7 { req.prev = 0; req.prev_term = 0; req.entry = distributed_raft::Entry { term, "new" }; }
        var answer = distributed_raft::Reply { .. }; let rc = distributed_raft::apply_entry(follower, req, answer);
        let allowed = term >= 2 && (mode == 0 || mode == 1 || (mode == 3 && old <= 1) || (mode == 7 && old == 0));
        let bound = if mode == 0 || mode == 7 { 1 } else { 2 };
        var expected = old;
        if allowed && commit > old && bound > old { expected = if commit <= bound { commit } else { bound }; }
        let changed = allowed && (mode == 3 || mode == 7);
        let next = if term == 3 && mode != 6 { 3 } else { 2 };
        let data_ok = if changed { follower.log[bound].data[..] == "new" && follower.log[bound].term == term && follower.count == bound }
            else { follower.log[1].data[..] == "a" && follower.log[2].data[..] == "b" && follower.count == 2 };
        law(num, allowed, rc == 0, answer.ok == allowed && follower.term == next && follower.voted == (if next == 3 { 0 } else { 2 }) && follower.committed == expected && data_ok); num += 1;
    } } } }
    for candidate in 1..4 { for t in 1..4 { for last in 3 { for prev in 4 {
        var s = distributed_raft::Node { 3, 3, 2, prev, 1, 0, .. }; s.log[1] = distributed_raft::Entry { 1, "x" };
        var r = distributed_raft::Request { candidate, t, last, if last == 0 { 0 } else { 1 }, .. };
        var a = distributed_raft::Reply { .. }; let code = distributed_raft::vote(s, r, a);
        let win = candidate != 3 && t >= 2 && last > 0 && (t > 2 || prev == 0 || prev == candidate);
        let advanced = candidate != 3 && t == 3;
        let final_vote = if win { candidate } else if advanced { 0 } else { prev };
        law(num, win, code == 0, a.ok == win && s.term == (if advanced { 3 } else { 2 }) && s.voted == final_vote && s.committed == 0); num += 1;
    } } } }
    for i in 432 { snapshot_case(i); }
    for i in 120 { compact_case(i); }
    for i in 384 { chunk_case(i); }
    for i in 512 { learner_case(i); }
    for i in 1024 { joint_case(i); }
}
fn snapshot_case(i: i64) {
    let idx = 1 + i % 4; let commit = i / 4 % 3; let applied = if i / 12 % 2 == 0 { 0 } else { commit };
    let term = 1 + i / 24 % 3; let last = if i / 72 % 2 == 0 { 1 } else { term };
    let mode = i / 144;
    var source = distributed_raft::Node { 1, 3, term, 1, idx, idx, .. };
    source.base = idx; source.applied = idx; source.role = 2; source.leader = 1; source.image = "s\0"; source.log[0].term = last;
    var msg = str(""); assert(distributed_raft::snapshot(source, msg) == 0);
    if mode == 1 { msg[30] = 1; }
    if mode == 2 { msg.pop(); }
    var follower = distributed_raft::Node { 2, 3, 2, 2, 3, commit, .. }; follower.applied = applied;
    for j in 3 { follower.log[j + 1] = distributed_raft::Entry { 1, str(j) }; }
    var ack = distributed_raft::Reply { .. };
    let rc = distributed_raft::install(follower, msg, ack);
    let accepted = mode == 0 && term >= 2 && (last == 1 || idx > commit);
    let changed = accepted && idx > applied;
    let expected = if changed { idx } else { 0 };
    let length = if changed && (last != 1 || idx > 3) { idx } else { 3 };
    let highest = if changed && idx > commit { idx } else { commit };
    var safe = follower.base == expected && follower.count == length && follower.committed == highest && follower.applied == (if changed { idx } else { applied });
    safe = safe && follower.image[..] == (if changed { "s\0" } else { "" }) && follower.log[0].term == (if changed { last } else { 0 });
    safe = safe && follower.term == (if mode == 0 && term == 3 { 3 } else { 2 }) && ack.ok == accepted;
    if accepted { safe = safe && ack.index == idx && ack.sender == 2 && ack.term == term; }
    for j in (length - expected) {
        if follower.log[j + 1].term != 1 || follower.log[j + 1].data[..] != str(j + expected)[..] { safe = false; }
    }
    law(644 + i, accepted, rc == 0, safe);
}
fn compact_case(i: i64) {
    let applied = i % 4; let pos = i / 4 % 5; let base = (i / 20 % 3) * 100;
    var n = distributed_raft::Node { 2, 3, 3, 1, base + 3, base + 3, .. };
    n.base = base; n.applied = base + applied;
    if base > 0 { n.log[0].term = 1; n.image = "old"; }
    for j in 3 { n.log[j + 1] = distributed_raft::Entry { j + 1, str(j) }; }
    var image = str("snapshot"); if i >= 60 { for j in 16377 { image.push(0); } }
    let valid = pos == applied && pos != 0 && i < 60;
    let rc = distributed_raft::compact(n, base + pos, image);
    let offset = if valid { pos } else { 0 };
    var safe = n.base == base + offset && n.applied == base + applied && n.count == base + 3 && n.committed == n.count;
    safe = safe && n.image[..] == (if valid { "snapshot" } else if base == 0 { "" } else { "old" });
    for j in (3 - offset) {
        if n.log[j + 1].term != j + offset + 1 || n.log[j + 1].data[..] != str(offset + j)[..] { safe = false; }
    }
    law(1076 + i, valid, rc == 0, safe);
}

// Prefixes of 0, 2, 4 and 6 bytes, all starts and two lengths. The oracle
// below only compares byte intervals; it does not call the delivery code.
fn chunk_case(i: i64) {
    let prefix = i % 4 * 2; let offset = i / 4 % 6; let width = 1 + i / 24 % 2; let mode = i / 48;
    let image = "a\0bcde"; let end = if offset + width > 6 { 6 } else { offset + width };
    var node = distributed_raft::Node { 1, 3, 3, 1, 9, 9, .. };
    node.applied = 9; node.base = 9; node.log[0].term = 2; node.image = image; node.role = 2; node.leader = 1;
    var packet = str(""); var frame = str(""); var t = distributed_raft::Transfer { .. };
    assert(distributed_raft::snapshot(node, packet) == 0);
    if prefix > 0 {
        assert(distributed_raft::make_chunk(packet, 0, prefix, frame) == 0 && distributed_raft::accept_chunk(t, frame) == 0);
    }
    let prior = str(t.header);
    assert(distributed_raft::make_chunk(packet, offset, width, frame) == 0);
    if mode == 1 { frame[54] = frame[54] ^ 1; }
    if mode == 2 { frame.pop(); }
    if mode >= 3 {
        for j in 4 { frame.pop(); }
        if mode == 3 { frame[8] = 4; }
        if mode == 4 { frame[46] = 7; }
        if mode == 5 { frame[34] = 0; }
        if mode == 6 { frame[54] = frame[54] ^ 1; }
        if mode == 7 { frame[18] = 10; }
        distributed_raft::seal(frame);
    }
    let replay = end <= prefix;
    let append = offset == prefix;
    let want = (mode == 0 && (replay || append)) || (mode == 6 && append && end < 6) || (mode == 7 && prefix == 0 && offset == 0);
    let rc = distributed_raft::accept_chunk(t, frame);
    var expected = str(image[..prefix]);
    if want && append {
        expected.append(image[offset..end]);
        if mode == 6 { expected[offset] = expected[offset] ^ 1; }
    }
    let good = t.data == expected && (if want { t.header[..] == frame[..46] } else { t.header[..] == prior[..] });
    law(1196 + i, want, rc == 0, good);
}

fn learner_case(i: i64) {
    let voters = 3 + i % 4; let bits = (i / 4) % 64; let current = i / 256;
    let needed = [2, 3, 3, 4];
    var n = distributed_raft::Node { 1, voters, 3, 1, 1, 0, .. };
    n.role = 2; n.leader = 1; n.log[1] = distributed_raft::Entry { 2 + current, "data" }; n.matched[1] = 1;
    var safe = true;
    for id in 2..8 {
        let nonvoter = id > voters;
        let rc = distributed_raft::change_learner(n, id, true);
        safe = safe && rc == (if nonvoter { 0 } else { 1 });
        if nonvoter {
            var l = distributed_raft::Node { .. }; var r = distributed_raft::Request { .. };
            safe = safe && distributed_raft::new_learner(id, voters, l) && distributed_raft::campaign(l, r) == 5 && l.term == 0;
            safe = safe && distributed_raft::prepare(n, id, r) == 0;
            var answer = distributed_raft::Reply { .. };
            safe = safe && distributed_raft::vote(l, r, answer) == 1 && l.voted == 0;
            safe = safe && distributed_raft::apply_entry(l, r, answer) == 0 && answer.ok && l.count == 1 && l.committed == 0;
            var candidate = distributed_raft::Node { 1, voters, .. };
            safe = safe && distributed_raft::change_learner(candidate, id, true) == 0 && distributed_raft::campaign(candidate, r) == 0;
            let fake = distributed_raft::Reply { id, 1, true, 0 };
            safe = safe && distributed_raft::tally(candidate, fake) == 1 && !candidate.votes[id] && candidate.role == 1;
        }
    }
    let eligible = bits & ((1 << (voters - 1)) - 1);
    let want = current == 1 && 1 + popcount(eligible as u64) >= needed[voters - 3];
    for j in 6 {
        let id = 7 - j;
        if (bits & (1 << (id - 2))) == 0 { continue; }
        let ack = distributed_raft::Reply { id, 3, true, 1 };
        for repeat in 2 { safe = safe && distributed_raft::acknowledge(n, ack) == 0; }
        safe = safe && n.matched[id] == 1;
        if id > voters { safe = safe && n.committed == 0; }
    }
    for id in (voters + 1)..8 {
        let seen = (bits & (1 << (id - 2))) != 0;
        safe = safe && distributed_raft::caught_up(n, id) == (want && seen);
        safe = safe && distributed_raft::change_learner(n, id, false) == 0 && n.matched[id] == 0 && n.next[id] == 0;
        let late = distributed_raft::Reply { id, 4, true, 1 };
        safe = safe && distributed_raft::acknowledge(n, late) == 1 && n.term == 3 && distributed_raft::change_learner(n, id, true) == 1;
    }
    law(1580 + i, want, n.committed == 1, safe && n.role == 2 && n.learners == 0);
}

fn joint_case(i: i64) {
    let floor = 3 + i % 4; let up = (i / 4) % 2 == 0; let signals = i / 8;
    let old = if up { floor } else { floor + 1 }; let target = if up { floor + 1 } else { floor };
    let required = [2, 3, 3, 4, 4];
    let small = popcount((signals & ((1 << floor) - 1)) as u64);
    let large = popcount((signals & ((1 << (floor + 1)) - 1)) as u64);
    let want = small >= required[floor - 3] && large >= required[floor - 2];
    var n = distributed_raft::Node { 1, 3, 2, 1, 1, 1, .. };
    n.base = 1; n.applied = 1; n.log[0] = distributed_raft::Entry { 2, "", old };
    n.role = 2; n.leader = 1; n.learners = 120;
    n.matched[floor + 1] = 1;
    assert(distributed_raft::reconfigure(n, target) == 0);
    let g = distributed_raft::active(n);
    var safe = g.old == old && g.target == target && distributed_raft::valid(n);
    safe = safe && distributed_raft::reconfigure(n, target) == 5 && n.count == 2;
    var disk = str(""); var recovered = distributed_raft::Node { .. };
    safe = safe && distributed_raft::encode(n, disk) && distributed_raft::decode(disk, 1, 3, recovered);
    let restored = distributed_raft::active(recovered);
    safe = safe && restored.old == old && restored.target == target && recovered.role == 0;
    for j in 7 {
        let yes = (signals & (1 << j)) != 0;
        recovered.votes[j + 1] = yes;
        recovered.matched[j + 1] = if yes { 2 } else { 1 };
    }
    safe = safe && distributed_raft::quorum(recovered, 0) == want;
    let ok = distributed_raft::quorum(recovered, 2);
    if (signals & 1) != 0 {
        var req = distributed_raft::Request { .. };
        assert(distributed_raft::campaign(recovered, req) == 0);
        for j in floor {
            let id = j + 2;
            let yes = (signals & (1 << (id - 1))) != 0;
            let ballot = distributed_raft::Reply { id, 3, yes, 0 };
            if recovered.role == 1 { assert(distributed_raft::tally(recovered, ballot) == 0); }
            let ack = distributed_raft::Reply { id, 2, true, if yes { 2 } else { 1 } };
            assert(distributed_raft::acknowledge(n, ack) == 0);
        }
        safe = safe && (recovered.role == 2) == want && (n.committed == 2) == want;
        if want {
            safe = safe && distributed_raft::reconfigure(n, target) == 0 && n.count == 3;
            let final = distributed_raft::active(n);
            safe = safe && final.old == target && final.target == target;
        }
    }
    law(2092 + i, want, ok, safe);
}
