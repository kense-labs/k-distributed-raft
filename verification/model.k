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
}
