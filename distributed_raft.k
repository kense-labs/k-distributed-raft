namespace distributed_raft;
import std;
import os;
import .internal.ballot_crc;

// Stable membership, consecutive IDs 1..voters. Slot zero is the log origin.
struct Entry { term: i64 = 0, data: u8[..256] = "" }
struct Node {
    id:    i64     = 0, voters: i64 = 0, term: i64 = 0, voted: i64 = 0,
    count: i64     = 0, committed: i64 = 0, log: Entry[65] = [default<Entry>(); 65],
    role:  i64     = 0, leader: i64 = 0, elapsed: i64 = 0, applied: i64 = 0,
    votes: bool[8] = [false; 8], matched: i64[8] = [0; 8], next: i64[8] = [0; 8],
}
struct Request { sender: i64 = 0, term: i64 = 0, prev: i64 = 0, prev_term: i64 = 0, commit: i64 = 0, entry: Entry = Entry { .. } }
struct Reply { sender: i64 = 0, term: i64 = 0, ok: bool = false, index: i64 = 0 }
fn raft_diagnostic(code: i64) -> const u8[:] {
    if code == 0 { return "ok"; } if code == 1 { return "invalid input"; }
    if code == 2 { return "stale term"; } if code == 3 { return "vote refused"; }
    if code == 4 { return "log mismatch"; } if code == 5 { return "not active in this role"; }
    if code == 6 { return "log full"; } if code == 7 { return "nothing committed to apply"; }
    if code == 8 { return "storage failed"; } return "inconsistent entry";
}
fn member(n: const Node&, id: i64) -> bool { return n.voters >= 3 && n.voters <= 7 && id >= 1 && id <= n.voters; }
fn valid(n: const Node&) -> bool {
    if !member(n, n.id) || n.term < 0 || n.count < 0 || n.count > 64 || n.committed < 0 || n.committed > n.count || n.applied < 0 || n.applied > n.committed { return false; }
    if n.voted < 0 || n.voted > n.voters || (n.term == 0 && n.voted != 0) || n.log[0].term != 0 || n.role < 0 || n.role > 2 { return false; }
    for j in n.count {
        let t = n.log[j + 1].term; if t < 1 || t > n.term || t < n.log[j].term { return false; }
    }
    return true;
}
fn peer(n: const Node&, id: i64) -> bool { return member(n, id) && id != n.id; }
fn follow(n: Node&, term: i64) {
    if term > n.term { n.voted = 0; n.term = term; }
    n.role = 0; n.leader = 0; n.votes = [false; 8]; n.matched = [0; 8]; n.next = [0; 8];
}
fn campaign(n: Node&, req: Request&) -> i64 {
    if !valid(n) || n.term == 9223372036854775807 { return 1; }
    if n.role == 2 { return 5; }
    follow(n, n.term + 1); n.role = 1; n.elapsed = 0; n.voted = n.id; n.votes[n.id] = true;
    req = Request { n.id, n.term, n.count, n.log[n.count].term, .. }; return 0;
}
// Caller supplies a randomized election timeout in logical ticks.
fn tick(n: Node&, timeout: i64, req: Request&) -> i64 {
    if !valid(n) || timeout < 1 || timeout > 1000000 || n.elapsed < 0 || n.elapsed >= 1000000 { return 1; }
    if n.role == 2 { return 5; }
    if n.elapsed + 1 >= timeout { return campaign(n, req); }
    n.elapsed += 1; return 0;
}
fn request_valid(n: const Node&, r: const Request&) -> bool {
    return valid(n) && peer(n, r.sender) && r.term > 0 && r.prev >= 0 && r.prev <= 64 && r.prev_term >= 0 && r.prev_term <= r.term && ((r.prev == 0) == (r.prev_term == 0));
}
fn vote(n: Node&, r: const Request&, reply: Reply&) -> i64 {
    if !request_valid(n, r) { return 1; }
    if r.term > n.term { follow(n, r.term); }
    reply = Reply { n.id, n.term, false, 0 };
    if r.term < n.term { return 2; }
    let last = n.log[n.count].term;
    if (n.voted != 0 && n.voted != r.sender) || r.prev_term < last || (r.prev_term == last && r.prev < n.count) { return 3; }
    n.voted = r.sender; n.elapsed = 0; reply.ok = true; return 0;
}
fn tally(n: Node&, r: const Reply&) -> i64 {
    if !valid(n) || !peer(n, r.sender) || r.term < 1 { return 1; }
    if r.term > n.term { follow(n, r.term); return 5; }
    if r.term < n.term { return 2; }
    if n.role != 1 { return 5; }
    if r.ok { n.votes[r.sender] = true; }
    var yes = 0; for i in n.voters { if n.votes[i + 1] { yes += 1; } }
    if yes * 2 > n.voters {
        n.role = 2; n.leader = n.id; n.matched[n.id] = n.count;
        for i in n.voters { n.next[i + 1] = n.count + 1; }
    }
    return 0;
}
fn propose(n: Node&, data: const u8[:]) -> i64 {
    if !valid(n) || data.len > 256 { return 1; }
    if n.role != 2 || n.leader != n.id || n.term == 0 { return 5; }
    if n.count == 64 { return 6; }
    n.count += 1; n.log[n.count] = Entry { n.term, data }; n.matched[n.id] = n.count; return 0;
}
fn prepare(n: const Node&, target: i64, r: Request&) -> i64 {
    if !valid(n) || !peer(n, target) { return 1; }
    if n.role != 2 { return 5; }
    let p = n.next[target] - 1; if p < 0 || p > n.count { return 1; }
    r = Request { n.id, n.term, p, n.log[p].term, n.committed, .. };
    if p < n.count { r.entry = n.log[p + 1]; } return 0;
}
// Empty entry term denotes a heartbeat, which only confirms the matching prefix.
fn apply_entry(n: Node&, r: const Request&, reply: Reply&) -> i64 {
    if !request_valid(n, r) || r.commit < 0 || r.commit > 64 || r.entry.term < 0 || r.entry.term > r.term { return 1; }
    if r.entry.term == 0 { if r.entry.data.len != 0 { return 1; } }
    else if r.prev == 64 || r.entry.term < r.prev_term { return 1; }
    if r.term > n.term { follow(n, r.term); }
    reply = Reply { n.id, n.term, false, r.prev };
    if r.term < n.term { return 2; }
    if n.role == 2 || (n.leader != 0 && n.leader != r.sender) { return 9; }
    follow(n, r.term); n.leader = r.sender; n.elapsed = 0;
    if r.prev > n.count || n.log[r.prev].term != r.prev_term { return 4; }
    var confirmed = r.prev;
    if r.entry.term != 0 {
        confirmed += 1;
        if confirmed <= n.count && n.log[confirmed].term == r.entry.term {
            if n.log[confirmed].data[..] != r.entry.data[..] { return 9; }
        } else {
            if confirmed <= n.committed { return 9; }
            for j in confirmed..n.count { n.log[j + 1] = Entry { .. }; }
            n.count = confirmed; n.log[confirmed] = r.entry;
        }
    }
    let upto = if r.commit < confirmed { r.commit } else { confirmed };
    if upto > n.committed { n.committed = upto; }
    reply.ok = true; reply.index = confirmed; return 0;
}
fn acknowledge(n: Node&, r: const Reply&) -> i64 {
    if !valid(n) || !peer(n, r.sender) || r.term < 1 || r.index < 0 || r.index > 64 { return 1; }
    if r.term > n.term { follow(n, r.term); return 5; }
    if r.term < n.term { return 2; }
    if n.role != 2 { return 5; }
    if r.index > n.count { return 1; }
    let id = r.sender;
    if !r.ok {
        if r.index == n.next[id] - 1 && r.index > n.matched[id] { n.next[id] -= 1; }
        return 4;
    }
    if r.index > n.matched[id] { n.matched[id] = r.index; n.next[id] = r.index + 1; }
    for j in (n.count - n.committed) {
        let pos = n.count - j;
        if n.log[pos].term != n.term { continue; }
        var votes = 0; for k in n.voters { if n.matched[k + 1] >= pos { votes += 1; } }
        if votes * 2 > n.voters { n.committed = pos; break; }
    }
    return 0;
}
fn take(n: Node&, out: Entry&) -> i64 {
    if !valid(n) { return 1; }
    if n.applied == n.committed { return 7; }
    n.applied += 1; out = n.log[n.applied]; return 0;
}

fn put64(buf: u8[>..]&, v: i64) {
    for i in 8 { buf.push(((v >> (8 * i)) & 255) as u8); }
}
fn get64(data: const u8[:], pos: i64) -> i64 {
    if pos < 0 || pos > data.len - 8 || data[pos + 7] > 127 { return -1; }
    var x = 0; for i in 8 { x |= (data[pos + i] as i64) << (8 * i); } return x;
}
fn encode(n: const Node&, out: u8[>..]&) -> bool {
    if !valid(n) { return false; }
    var b = str("KRF1"); b.push(n.id as u8); b.push(n.voters as u8); put64(b, n.term);
    b.push(n.voted as u8); b.push(n.committed as u8); b.push(n.count as u8);
    for i in n.count {
        let e = n.log[i + 1]; put64(b, e.term); b.push((e.data.len / 256) as u8); b.push((e.data.len % 256) as u8); b.append(e.data);
    }
    let check = ballot_crc::checksum(b);
    for j in 4 { b.push(((check >> (8 * j)) & 255) as u8); }
    out.clear(); out.append(b); return true;
}
// Applications rebuild from the committed prefix on restart.
fn decode(data: const u8[:], id: i64, voters: i64, n: Node&) -> bool {
    if data.len < 21 || data.len > 17045 || data[..4] != "KRF1" || data[4] != id || data[5] != voters || data[16] > 64 { return false; }
    let end = data.len - 4; var crc: u32 = 0;
    for j in 4 { crc |= (data[end + j] as u32) << (8 * j); }
    if !ballot_crc::verify(data[..end], crc) { return false; }
    var state = Node { id, voters, get64(data, 6), data[14], data[16], data[15], .. };
    var p = 17;
    for i in state.count {
        if p + 10 > end { return false; }
        let t = get64(data, p); let size = (data[p + 8] as i64) * 256 + data[p + 9]; p += 10;
        if size > 256 || p + size > end { return false; }
        state.log[i + 1] = Entry { t, data[p..p + size] }; p += size;
    }
    if p != end || !valid(state) { return false; }
    n = state; return true;
}
fn restore(path: const u8[:], id: i64, voters: i64, out: Node&) -> bool {
    if path.len == 0 || contains(path, 0) || stat_kind(path, false) != 1 || stat_size(path, false) > 17045 { return false; }
    var data = str(""); return read_file(path, data) && decode(data, id, voters, out);
}
// Exactly one writer owns each private path. Persist before exposing a reply.
fn publish(path: const u8[:], n: Node&, staged: const Node&) -> bool {
    if path.len == 0 || contains(path, 0) || !valid(n) || !valid(staged) || n.id != staged.id || n.voters != staged.voters { return false; }
    if staged.term < n.term || staged.committed < n.committed || (staged.term == n.term && n.voted != 0 && n.voted != staged.voted) { return false; }
    for i in n.committed {
        if n.log[i + 1].term != staged.log[i + 1].term || n.log[i + 1].data[..] != staged.log[i + 1].data[..] { return false; }
    }
    var old = str(""); var data = str("");
    if !encode(n, old) || !encode(staged, data) { return false; }
    if stat_kind(path, false) != 0 {
        var disk = str("");
        if stat_kind(path, false) != 1 || stat_size(path, false) != old.len || !read_file(path, disk) || disk != old { return false; }
    } else if n.term != 0 || n.count != 0 { return false; }
    if !write_file_atomic(path, data) { return false; }
    n = staged; return true;
}
fn receive(path: const u8[:], n: Node&, r: const Request&, ballot: bool, reply: Reply&) -> i64 {
    var staged = n; var answer = Reply { .. };
    let rc = if ballot { vote(staged, r, answer) } else { apply_entry(staged, r, answer) };
    if rc == 1 { return rc; }
    if !publish(path, n, staged) { return 8; }
    reply = answer; return rc;
}
fn record_reply(path: const u8[:], n: Node&, reply: const Reply&, ballot: bool) -> i64 {
    var staged = n;
    let rc = if ballot { tally(staged, reply) } else { acknowledge(staged, reply) };
    if rc == 1 { return rc; }
    if !publish(path, n, staged) { return 8; }
    return rc;
}
fn record_tick(path: const u8[:], n: Node&, timeout: i64, req: Request&) -> i64 {
    var staged = n; var pending = Request { .. }; let rc = tick(staged, timeout, pending);
    if rc != 0 { return rc; }
    if pending.term == 0 { n.elapsed = staged.elapsed; req = pending; return 0; }
    if !publish(path, n, staged) { return 8; }
    req = pending; return 0;
}
fn record_proposal(path: const u8[:], n: Node&, data: const u8[:]) -> i64 {
    var staged = n; let rc = propose(staged, data);
    if rc != 0 { return rc; }
    return if publish(path, n, staged) { 0 } else { 8 };
}
