namespace distributed_raft;
import std;
import os;
import .internal.ballot_crc;

// Initial voters, consecutive IDs 1..voters. Slot zero holds the snapshot boundary term. All protocol indices are absolute.
struct Entry { term: i64 = 0, data: u8[..256] = "", config: i64 = 0 }
struct Node {
    id:       i64     = 0, voters: i64 = 0, term: i64 = 0, voted: i64 = 0,
    count:    i64     = 0, committed: i64 = 0, log: Entry[65] = [default<Entry>(); 65],
    role:     i64     = 0, leader: i64 = 0, elapsed: i64 = 0, applied: i64 = 0,
    votes:    bool[8] = [false; 8], matched: i64[8] = [0; 8], next: i64[8] = [0; 8],
    base:     i64     = 0, image: u8[..16384] = "", external: i64 = 0, digest: u32 = 0,
    learners: i64     = 0, retired: i64 = 0,
}
struct Request { sender: i64 = 0, term: i64 = 0, prev: i64 = 0, prev_term: i64 = 0, commit: i64 = 0, entry: Entry = Entry { .. } }
struct Reply { sender: i64 = 0, term: i64 = 0, ok: bool = false, index: i64 = 0 }
inline fn raft_diagnostic(code: i64) -> const u8[:] {
    if code == 0 { return "ok"; } if code == 1 { return "invalid input"; }
    if code == 2 { return "stale term"; } if code == 3 { return "vote refused"; }
    if code == 4 { return "log mismatch"; } if code == 5 { return "not active in this role"; }
    if code == 6 { return "log full"; } if code == 7 { return "nothing committed to apply"; }
    if code == 8 { return "storage failed"; } if code == 10 { return "snapshot required"; } return "inconsistent entry";
}
// A stable configuration is a prefix. A joint configuration carries the
// old size in its low bits and the direction of the change above them.
struct Group { old: i64 = 0, target: i64 = 0 }
inline fn group(code: i64, initial: i64) -> Group {
    if code == 0 { return Group { initial, initial }; }
    let first = code & 7;
    let last = if code < 8 { first } else if code < 16 { first + 1 } else { first - 1 };
    if code < 0 || code >= 24 || first < initial || last < initial || last > 7 { return Group { .. }; }
    return Group { first, last };
}
inline fn config_at(n: const Node&, index: i64) -> i64 {
    let rel = index - n.base;
    if n.base < 0 || rel < 0 || rel > 64 { return 0; }
    var k = rel;
    while k >= 0 {
        let c = n.log[k].config;
        if c != 0 { return c; }
        k -= 1;
    }
    return 0;
}
inline fn active(n: const Node&) -> Group { return group(config_at(n, n.count), n.voters); }
inline fn limit(g: Group) -> i64 { return if g.old > g.target { g.old } else { g.target }; }
inline fn transition(n: const Node&, before: i64, code: i64) -> bool {
    let a = group(before, n.voters); let b = group(code, n.voters);
    if code == 0 || b.old == 0 { return false; }
    if a.old == a.target { return a.old == b.old && b.old != b.target; }
    return b.old == a.target && b.target == b.old;
}
inline fn quorum(n: const Node&, index: i64) -> bool {
    let g = active(n); var left = 0; var right = 0;
    for i in limit(g) {
        let id = (i + 1) & 7;
        if (if index == 0 { n.votes[id] } else { n.matched[id] >= index }) {
            if id <= g.old { left += 1; }
            if id <= g.target { right += 1; }
        }
    }
    return left * 2 > g.old && right * 2 > g.target;
}
inline fn member(n: const Node&, id: i64) -> bool { return n.voters >= 3 && n.voters <= 7 && id >= 1 && id <= limit(active(n)); }
fn reconfigure(n: Node&, target: i64) -> i64 {
    if !valid(n) || target < n.voters || target > 7 { return 1; }
    if n.role != 2 || n.leader != n.id || n.term == 0 || n.committed != n.count || n.log[n.count - n.base].term != n.term { return 5; }
    let g = active(n);
    var code = target;
    if g.old == g.target {
        if target == g.old + 1 {
            if !caught_up(n, target) { return 5; }
            code = 8 + g.old;
        } else if target == g.old - 1 {
            if n.id > target { return 5; }
            code = 16 + g.old;
        } else { return 1; }
    } else if target != g.target || n.id > target { return 5; }
    if !transition(n, config_at(n, n.count), code) { return 1; }
    let rc = propose(n, ""); if rc != 0 { return rc; }
    n.log[n.count - n.base].config = code;
    return 0;
}
fn record_config(path: const u8[:], n: Node&, target: i64) -> i64 {
    var staged = n; let rc = reconfigure(staged, target);
    if rc != 0 { return rc; }
    return if publish(path, n, staged) { 0 } else { 8 };
}
inline fn learner(n: const Node&, id: i64) -> bool {
    return !member(n, id) && id > n.voters && id >= 4 && id <= 7 && (n.learners & (1 << (id - 1))) != 0;
}
inline fn replica(n: const Node&, id: i64) -> bool {
    return id != n.id && (member(n, id) || learner(n, id));
}
fn valid(n: const Node&) -> bool {
    if n.voters < 3 || n.voters > 7 { return false; }
    let masks = n.learners | n.retired;
    if masks < 0 || masks > 127 || (masks & ((1 << n.voters) - 1)) != 0 || (n.learners & n.retired) != 0 { return false; }
    if learner(n, n.id) && n.role != 0 { return false; }
    if n.external != 0 && (n.base < 1 || n.external <= 16384 || n.external > 67108864 || n.image.len != 0) { return false; }
    if n.external == 0 && n.digest != 0 { return false; }
    if (!member(n, n.id) && !learner(n, n.id)) || n.term < 0 || n.base < 0 || n.count < n.base || n.count > 9223372036854775806 || n.count - n.base > 64 || n.committed < n.base || n.committed > n.count || n.applied < n.base || n.applied > n.committed { return false; }
    if n.voted < 0 || n.voted > 7 || (n.voted > n.voters && ((masks & (1 << (n.voted - 1))) == 0)) || (n.term == 0 && n.voted != 0) || n.log[0].term < 0 || n.log[0].term > n.term || ((n.base == 0) != (n.log[0].term == 0)) || (n.base == 0 && n.image.len != 0) || n.role < 0 || n.role > 2 { return false; }
    var code = n.log[0].config;
    if (n.base == 0 && code != 0) || group(code, n.voters).old == 0 { return false; }
    if (n.retired & ((1 << limit(active(n))) - 1)) != 0 { return false; }
    var pending = false;
    let span = n.count - n.base;
    for j in span {
        let c = n.log[j + 1].config;
        if c != 0 {
            if pending || !transition(n, code, c) || n.log[j + 1].data.len != 0 { return false; }
            code = c; pending = n.base + j + 1 > n.committed;
        }
        let t = n.log[j + 1].term; if t < 1 || t > n.term || t < n.log[j].term { return false; }
    }
    return true;
}
inline fn peer(n: const Node&, id: i64) -> bool { return member(n, id) && id != n.id; }
inline fn follow(n: Node&, term: i64) {
    if term > n.term { n.voted = 0; n.term = term; }
    n.role = 0; n.leader = 0; n.votes = [false; 8]; n.matched = [0; 8]; n.next = [0; 8];
}
fn campaign(n: Node&, req: Request&) -> i64 {
    if !valid(n) || n.term == 9223372036854775807 { return 1; }
    if n.role == 2 || learner(n, n.id) { return 5; }
    follow(n, n.term + 1); n.role = 1; n.elapsed = 0; n.voted = n.id; n.votes[n.id & 7] = true;
    req = Request { n.id, n.term, n.count, n.log[n.count - n.base].term, .. }; return 0;
}
// Caller supplies a randomized election timeout in logical ticks.
fn tick(n: Node&, timeout: i64, req: Request&) -> i64 {
    if !valid(n) || timeout < 1 || timeout > 1000000 || n.elapsed < 0 || n.elapsed >= 1000000 { return 1; }
    if n.role == 2 || learner(n, n.id) { return 5; }
    if n.elapsed + 1 >= timeout { return campaign(n, req); }
    n.elapsed += 1; return 0;
}
inline fn request_valid(n: const Node&, r: const Request&) -> bool {
    return valid(n) && peer(n, r.sender) && r.term > 0 && r.prev >= 0 && r.prev <= 9223372036854775806 && r.prev_term >= 0 && r.prev_term <= r.term && ((r.prev == 0) == (r.prev_term == 0));
}
fn vote(n: Node&, r: const Request&, reply: Reply&) -> i64 {
    if !request_valid(n, r) || learner(n, n.id) { return 1; }
    if r.term > n.term { follow(n, r.term); }
    reply = Reply { n.id, n.term, false, 0 };
    if r.term < n.term { return 2; }
    let last = n.log[n.count - n.base].term;
    if (n.voted != 0 && n.voted != r.sender) || r.prev_term < last || (r.prev_term == last && r.prev < n.count) { return 3; }
    n.voted = r.sender; n.elapsed = 0; reply.ok = true; return 0;
}
fn tally(n: Node&, r: const Reply&) -> i64 {
    if !valid(n) || !peer(n, r.sender) || r.term < 1 { return 1; }
    if r.term > n.term { follow(n, r.term); return 5; }
    if r.term < n.term { return 2; }
    if n.role != 1 { return 5; }
    if r.ok { n.votes[r.sender & 7] = true; }
    if quorum(n, 0) {
        n.role = 2; n.leader = n.id; n.matched[n.id & 7] = n.count;
        for i in limit(active(n)) { n.next[(i + 1) & 7] = n.count + 1; }
        for id in 4..8 { if learner(n, id) { n.next[id] = 1; } }
    }
    return 0;
}
fn propose(n: Node&, data: const u8[:]) -> i64 {
    if !valid(n) || data.len > 256 { return 1; }
    if n.role != 2 || n.leader != n.id || n.term == 0 { return 5; }
    if n.count - n.base == 64 || n.count == 9223372036854775806 { return 6; }
    n.count += 1; n.log[n.count - n.base] = Entry { n.term, data }; n.matched[n.id & 7] = n.count; return 0;
}
fn prepare(n: const Node&, target: i64, r: Request&) -> i64 {
    if !valid(n) || !replica(n, target) { return 1; }
    if n.role != 2 { return 5; }
    let tid = target & 7;
    if n.next[tid] < 1 || n.next[tid] > n.count + 1 { return 1; }
    let p = n.next[tid] - 1; if p < n.base { return 10; }
    r = Request { n.id, n.term, p, n.log[p - n.base].term, n.committed, .. };
    if p < n.count { r.entry = n.log[p + 1 - n.base]; } return 0;
}
// Empty entry term denotes a heartbeat, which only confirms the matching prefix.
fn apply_entry(n: Node&, r: const Request&, reply: Reply&) -> i64 {
    if !request_valid(n, r) || r.commit < 0 || r.commit > 9223372036854775806 || r.entry.term < 0 || r.entry.term > r.term { return 1; }
    if r.entry.term == 0 { if r.entry.config != 0 || r.entry.data.len != 0 { return 1; } }
    else if r.prev == 9223372036854775806 || r.entry.term < r.prev_term { return 1; }
    if r.term > n.term { follow(n, r.term); }
    reply = Reply { n.id, n.term, false, r.prev };
    if r.term < n.term { return 2; }
    if n.role == 2 || (n.leader != 0 && n.leader != r.sender) { return 9; }
    follow(n, r.term); n.leader = r.sender; n.elapsed = 0;
    if r.prev < n.base { return 10; }
    if r.prev > n.count || n.log[r.prev - n.base].term != r.prev_term { return 4; }
    var confirmed = r.prev;
    if r.entry.term != 0 {
        confirmed += 1; if confirmed - n.base > 64 { return 6; }
        if confirmed <= n.count && n.log[confirmed - n.base].term == r.entry.term {
            if n.log[confirmed - n.base].config != r.entry.config || n.log[confirmed - n.base].data[..] != r.entry.data[..] { return 9; }
        } else {
            if confirmed <= n.committed { return 9; }
            if r.entry.config != 0 {
                if r.entry.data.len != 0 || !transition(n, config_at(n, r.prev), r.entry.config) { return 9; }
                for j in (r.prev - n.base) {
                    if n.base + j + 1 > n.committed && n.base + j + 1 > r.commit && n.log[j + 1].config != 0 { return 9; }
                }
                let top = limit(group(r.entry.config, n.voters));
                if (n.retired & ((1 << top) - 1)) != 0 { return 9; }
                if top > n.voters { n.learners |= (1 << top) - (1 << n.voters); }
            }
            for j in confirmed..n.count { n.log[j + 1 - n.base] = Entry { .. }; }
            n.count = confirmed; n.log[confirmed - n.base] = r.entry;
        }
    }
    let upto = if r.commit < confirmed { r.commit } else { confirmed };
    if upto > n.committed { n.committed = upto; }
    reply.ok = true; reply.index = confirmed; return 0;
}
fn acknowledge(n: Node&, r: const Reply&) -> i64 {
    if !valid(n) || !replica(n, r.sender) || r.term < 1 || r.index < 0 || r.index > 9223372036854775806 { return 1; }
    if r.term > n.term { follow(n, r.term); return 5; }
    if r.term < n.term { return 2; }
    if n.role != 2 { return 5; }
    if r.index > n.count { return 1; }
    let id = r.sender & 7;
    if !r.ok {
        if r.index == n.next[id] - 1 && r.index > n.matched[id] { n.next[id] -= 1; }
        return 4;
    }
    if r.index > n.matched[id] { n.matched[id] = r.index; n.next[id] = r.index + 1; }
    for j in (n.count - n.committed) {
        let pos = n.count - j;
        if n.log[pos - n.base].term != n.term { continue; }
        if quorum(n, pos) { n.committed = pos; break; }
    }
    return 0;
}
fn take(n: Node&, out: Entry&) -> i64 {
    if !valid(n) { return 1; }
    if n.applied == n.committed { return 7; }
    n.applied += 1; out = n.log[n.applied - n.base]; return 0;
}

inline fn put64(buf: u8[>..]&, v: i64) {
    let raw: u8[8] = [
        v as! u8, (v >> 8) as! u8, (v >> 16) as! u8, (v >> 24) as! u8,
        (v >> 32) as! u8, (v >> 40) as! u8, (v >> 48) as! u8, (v >> 56) as! u8,
    ];
    buf.append(raw);
}
inline fn get64(data: const u8[:], pos: i64) -> i64 {
    if pos < 0 || pos > data.len - 8 { return -1; }
    let w = data[pos..pos + 8];
    if w[7] > 127 { return -1; }
    return (w[0] as i64) | ((w[1] as i64) << 8) | ((w[2] as i64) << 16) | ((w[3] as i64) << 24) |
           ((w[4] as i64) << 32) | ((w[5] as i64) << 40) | ((w[6] as i64) << 48) | ((w[7] as i64) << 56);
}
fn encode(n: const Node&, out: u8[>..]&) -> bool {
    if !valid(n) { return false; }
    out.clear();
    out.append(if n.base == 0 { "KRF1" } else if n.external > 0 { "KRF3" } else { "KRF2" });
    out.push(n.id as u8); out.push((n.voters | n.learners | (if n.log[0].config != 0 { 128 } else { 0 })) as u8); put64(out, n.term);
    out.push((n.voted | n.retired) as u8); out.push((n.committed - n.base) as u8); out.push((n.count - n.base) as u8);
    if n.base != 0 {
        if n.log[0].config != 0 { out.push(n.log[0].config as u8); }
        put64(out, n.base); put64(out, n.log[0].term); if n.external > 0 { put64(out, n.external); put64(out, n.digest); }
        else { put64(out, n.image.len); out.append(n.image); }
    }
    let span = n.count - n.base;
    for i in span {
        let dlen = n.log[i + 1].data.len; let cfg = n.log[i + 1].config;
        put64(out, n.log[i + 1].term); out.push(((dlen >> 8) + (cfg << 1)) as u8); out.push((dlen & 255) as u8); out.append(n.log[i + 1].data);
    }
    seal(out); return true;
}
// Applications rebuild from the committed prefix on restart.
fn decode(data: const u8[:], id: i64, voters: i64, n: Node&) -> bool {
    if data.len < 21 || data.len > 33454 || (data[..4] != "KRF1" && data[..4] != "KRF2" && data[..4] != "KRF3") || data[4] != id || (data[5] & 7) != voters || data[16] > 64 { return false; }
    let end = data.len - 4; var crc: u32 = 0;
    for j in 4 { crc |= (data[end + j] as u32) << (8 * j); }
    if !ballot_crc::verify(data[..end], crc) { return false; }
    var state = Node { id, voters, get64(data, 6), data[14] & 7, data[16], data[15], .. };
    state.learners = data[5] & 120; state.retired = data[14] & 248;
    var p = 17;
    if data[5] >= 128 {
        if data[..4] == "KRF1" || p >= end || data[p] == 0 { return false; }
        state.log[0].config = data[p]; p += 1;
    }
    if data[..4] != "KRF1" {
        let base = get64(data, p); let term = get64(data, p + 8); let len = get64(data, p + 16);
        if base < 1 || term < 1 || len < 0 || len > 67108864 || state.committed > state.count || base > 9223372036854775806 - state.count { return false; }
        p += 24;
        if data[..4] == "KRF3" {
            let check = get64(data, p);
            if len <= 16384 || p + 8 > end || check < 0 || check > 4294967295 { return false; }
            state.external = len; state.digest = check as u32; p += 8;
        } else {
            if len > 16384 || p + len > end { return false; }
            state.image = data[p..p + len]; p += len;
        }
        state.log[0].term = term; state.base = base; state.count += base; state.committed += base; state.applied = base;
    }
    for i in (state.count - state.base) {
        if p + 10 > end { return false; }
        let t = get64(data, p); let b8 = data[p + 8] as i64; let c = b8 >> 1; let size = ((b8 & 1) << 8) | (data[p + 9] as i64); p += 10;
        if size > 256 || p + size > end { return false; }
        state.log[i + 1] = Entry { t, data[p..p + size], c }; p += size;
    }
    if p != end || !valid(state) { return false; }
    n = state; return true;
}
fn restore(path: const u8[:], id: i64, voters: i64, out: Node&) -> bool {
    if path.len == 0 || contains(path, 0) || stat_kind(path, false) != 1 || stat_size(path, false) > 33454 { return false; }
    var data = str(""); var staged = Node { .. };
    if !read_file(path, data) || !decode(data, id, voters, staged) { return false; }
    if staged.external > 0 { var image = str(""); if !read_image(path, staged, image) { return false; } }
    out = staged; return true;
}
// Exactly one writer owns each private path. Persist before exposing a reply.
fn publish(path: const u8[:], n: Node&, staged: const Node&) -> bool {
    if path.len == 0 || contains(path, 0) || !valid(n) || !valid(staged) || n.id != staged.id || n.voters != staged.voters { return false; }
    if (staged.retired & n.retired) != n.retired || (n.learners & (staged.learners | staged.retired)) != n.learners { return false; }
    if staged.term < n.term || staged.committed < n.committed || (staged.term == n.term && n.voted != 0 && n.voted != staged.voted) { return false; }
    if staged.base < n.base || (staged.base == n.base && (staged.image[..] != n.image[..] || staged.external != n.external || staged.digest != n.digest)) { return false; }
    if staged.base <= n.committed {
        let delta = staged.base - n.base;
        if config_at(n, staged.base) != staged.log[0].config || n.log[delta].term != staged.log[0].term { return false; }
        for i in (n.committed - staged.base) {
            if n.log[delta + i + 1].config != staged.log[i + 1].config || n.log[delta + i + 1].term != staged.log[i + 1].term || n.log[delta + i + 1].data[..] != staged.log[i + 1].data[..] { return false; }
        }
    }
    var old = str(""); var data = str("");
    if !encode(n, old) || !encode(staged, data) { return false; }
    if stat_kind(path, false) != 0 {
        var disk = str("");
        if stat_kind(path, false) != 1 || stat_size(path, false) != old.len || !read_file(path, disk) || disk != old { return false; }
    } else if n.term != 0 || n.count != 0 { return false; }
    if staged.external > 0 && staged.base != n.base {
        var check = str(""); if !read_image(path, staged, check) { return false; }
    }
    if !write_file_atomic(path, data) { return false; }
    if n.external > 0 && n.base != staged.base { delete_file(str(path, ".snapshot-", n.base, "-", n.digest)); }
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

// Caller supplies the application image at exactly the last applied index.
fn trim_prefix(n: Node&, boundary: i64, term: i64, image: const u8[:], keep: bool) {
    let code = config_at(n, boundary);
    let suffix = if keep { n.count - boundary } else { 0 };
    let shift = boundary - n.base;
    for j in suffix { n.log[j + 1] = n.log[shift + j + 1]; }
    for j in suffix..64 { n.log[j + 1] = Entry { .. }; }
    n.log[0] = Entry { term, "", code }; n.base = boundary; n.count = boundary + suffix;
    n.applied = boundary; if n.committed < boundary { n.committed = boundary; }
    if image.len <= 16384 { n.external = 0; n.digest = 0; n.image = image; }
    else { n.external = image.len; n.digest = ballot_crc::checksum(image); n.image = ""; }
}
fn compact(n: Node&, index: i64, image: const u8[:]) -> i64 {
    if !valid(n) || index <= n.base || index != n.applied || image.len > 16384 { return 1; }
    let term = n.log[index - n.base].term;
    trim_prefix(n, index, term, image, true); return 0;
}
fn checkpoint(path: const u8[:], n: Node&, index: i64, image: const u8[:]) -> i64 {
    if image.len > 16384 {
        if !valid(n) || index <= n.base || index != n.applied || image.len > 67108864 { return 1; }
        var large = n; trim_prefix(large, index, n.log[index - n.base].term, image, true);
        return if store_snapshot(path, n, large, image) { 0 } else { 8 };
    }
    var staged = n; let rc = compact(staged, index, image);
    if rc != 0 { return rc; }
    return if publish(path, n, staged) { 0 } else { 8 };
}
fn snapshot(n: const Node&, out: u8[>..]&) -> i64 {
    if !valid(n) || n.base == 0 || n.external != 0 { return 1; }
    if n.role != 2 { return 5; }
    if n.id > limit(group(n.log[0].config, n.voters)) { return 10; }
    var b = str("KRS1"); b.push(n.id as u8); b.push((n.voters + 8 * n.log[0].config) as u8);
    put64(b, n.term); put64(b, n.base); put64(b, n.log[0].term); b.append(n.image);
    let crc = ballot_crc::checksum(b);
    for j in 4 { b.push(((crc >> (8 * j)) & 255) as u8); }
    out.clear(); out.append(b); return 0;
}
fn install(n: Node&, msg: const u8[:], reply: Reply&) -> i64 {
    if msg.len > 16418 { return 1; }
    return install_packet(n, msg, reply);
}
fn install_packet(n: Node&, msg: const u8[:], reply: Reply&) -> i64 {
    if !valid(n) || msg.len < 34 || msg.len > 67108898 || msg[..4] != "KRS1" || !peer(n, msg[4]) || (msg[5] & 7) != n.voters { return 1; }
    let code = (msg[5] as i64) >> 3;
    let top = limit(group(code, n.voters));
    if top == 0 || msg[4] > top || (n.retired & ((1 << top) - 1)) != 0 { return 1; }
    let end = msg.len - 4; var crc: u32 = 0;
    for j in 4 { crc |= (msg[end + j] as u32) << (8 * j); }
    if !ballot_crc::verify(msg[..end], crc) { return 1; }
    let sender = msg[4] as i64; let term = get64(msg, 6); let idx = get64(msg, 14); let last = get64(msg, 22);
    if term < 1 || idx < 1 || idx > 9223372036854775806 || last < 1 || last > term { return 1; }
    reply = Reply { n.id, n.term, false, idx };
    if term < n.term { return 2; }
    if term == n.term && (n.role == 2 || (n.leader != 0 && n.leader != sender)) { return 9; }
    follow(n, term); n.leader = sender; n.elapsed = 0; reply.term = term;
    if idx < n.base { return 10; }
    let keep = idx <= n.count && n.log[idx - n.base].term == last;
    if keep && code != config_at(n, idx) { return 9; }
    if idx <= n.committed && !keep { return 9; }
    if idx > n.committed && last < n.log[n.committed - n.base].term { return 9; }
    if idx == n.base {
        if n.external == 0 && n.image[..] != msg[30..end] { return 9; }
        if n.external > 0 && (n.external != end - 30 || !ballot_crc::verify(msg[30..end], n.digest)) { return 9; }
    }
    if idx > n.applied {
        trim_prefix(n, idx, last, msg[30..end], keep);
        n.log[0].config = code;
        if top > n.voters { n.learners |= (1 << top) - (1 << n.voters); }
    }
    reply.ok = true; return 0;
}
fn receive_snapshot(path: const u8[:], n: Node&, msg: const u8[:], reply: Reply&) -> i64 {
    var staged = n; var pending = Reply { .. };
    let rc = install_packet(staged, msg, pending);
    if rc == 1 { return rc; }
    if staged.external > 0 && rc == 0 && pending.index == staged.base {
        if !store_snapshot(path, n, staged, msg[30..msg.len - 4]) { return 8; }
    } else if !publish(path, n, staged) { return 8; }
    reply = pending; return rc;
}

fn read_image(path: const u8[:], n: const Node&, out: u8[>..]&) -> bool {
    if !valid(n) { return false; }
    if n.external == 0 { out.clear(); out.append(n.image); return true; }
    if path.len == 0 || contains(path, 0) { return false; }
    let side = str(path, ".snapshot-", n.base, "-", n.digest);
    var image = str("");
    if stat_kind(side, false) != 1 || stat_size(side, false) != n.external || !read_file(side, image) || image.len != n.external || !ballot_crc::verify(image, n.digest) { return false; }
    out.clear(); out.append(image); return true;
}
fn store_snapshot(path: const u8[:], n: Node&, staged: const Node&, image: const u8[:]) -> bool {
    if path.len == 0 || contains(path, 0) || staged.external != image.len || image.len <= 16384 || image.len > 67108864 || !ballot_crc::verify(image, staged.digest) { return false; }
    let side = str(path, ".snapshot-", staged.base, "-", staged.digest);
    if stat_kind(side, false) != 0 {
        var same = str(""); if !read_image(path, staged, same) || same[..] != image { return false; }
    } else if !write_file_atomic(side, image) { return false; }
    return publish(path, n, staged);
}
fn snapshot_packet(path: const u8[:], n: const Node&, out: u8[>..]&) -> i64 {
    if n.external == 0 { return snapshot(n, out); }
    if n.role != 2 { return 5; }
    var image = str(""); if !read_image(path, n, image) { return 8; }
    if n.id > limit(group(n.log[0].config, n.voters)) { return 10; }
    var b = str("KRS1"); b.push(n.id as u8); b.push((n.voters + 8 * n.log[0].config) as u8);
    put64(b, n.term); put64(b, n.base); put64(b, n.log[0].term); b.append(image);
    let crc = ballot_crc::checksum(b); for j in 4 { b.push(((crc >> (8 * j)) & 255) as u8); }
    out.clear(); out.append(b); return 0;
}

// KRC1 binds each chunk to a KRS1 header, payload length and packet checksum.
// A partial transfer has no authority to advance a node's term or commit index.
root struct Transfer { header: u8[..46] = "", data: u8[>..] = [] }
inline fn checksum_ok(bytes: const u8[:]) -> bool {
    if bytes.len < 4 { return false; }
    let end = bytes.len - 4; let t = bytes[end..end + 4];
    let crc: u32 = (t[0] as u32) | ((t[1] as u32) << 8) | ((t[2] as u32) << 16) | ((t[3] as u32) << 24);
    return ballot_crc::verify(bytes[..end], crc);
}
inline fn seal(b: u8[>..]&) {
    let crc = ballot_crc::checksum(b);
    let t: u8[4] = [crc as! u8, (crc >> 8) as! u8, (crc >> 16) as! u8, (crc >> 24) as! u8];
    b.append(t);
}
fn make_chunk(packet: const u8[:], offset: i64, limit: i64, out: u8[>..]&) -> i64 {
    if packet.len < 34 || packet.len > 67108898 || packet[..4] != "KRS1" || limit < 1 || limit > 65536 { return 1; }
    let size = packet.len - 34;
    if offset < 0 || offset > size || (size > 0 && offset == size) { return 1; }
    let count = if limit < size - offset { limit } else { size - offset };
    var frame = str("KRC1", packet[..30]); put64(frame, size); frame.append(packet[packet.len - 4..]);
    put64(frame, offset); frame.append(packet[30 + offset..30 + offset + count]); seal(frame);
    out.clear(); out.append(frame); return 0;
}
inline fn chunk_header(h: const u8[:]) -> bool {
    if h.len < 46 || h[..8] != "KRC1KRS1" || (h[9] & 7) < 3 || group((h[9] as i64) / 8, h[9] & 7).old == 0 || h[8] < 1 || h[8] > limit(group((h[9] as i64) / 8, h[9] & 7)) { return false; }
    let term = get64(h, 10); let idx = get64(h, 18); let last = get64(h, 26); let size = get64(h, 34);
    return term >= 1 && idx >= 1 && idx <= 9223372036854775806 && last >= 1 && last <= term && size >= 0 && size <= 67108864;
}
inline fn complete_sum(h: const u8[:], prefix: const u8[:], tail: const u8[:]) -> bool {
    let t = h[42..46];
    let check: u32 = (t[0] as u32) | ((t[1] as u32) << 8) | ((t[2] as u32) << 16) | ((t[3] as u32) << 24);
    let sum = ballot_crc::update(ballot_crc::checksum(h[4..34]), prefix);
    return ballot_crc::update(sum, tail) == check;
}
fn accept_chunk(t: Transfer&, frame: const u8[:]) -> i64 {
    if frame.len < 58 || frame.len > 65594 || !chunk_header(frame) || !checksum_ok(frame) { return 1; }
    let offset = get64(frame, 46); let total = get64(frame, 34); let body = frame[54..frame.len - 4];
    if offset < 0 || offset > total || body.len > total - offset || (total > 0 && body.len == 0) { return 1; }
    if t.header.len != 0 && t.header[..] != frame[..46] { return 9; }
    if offset > t.data.len { return 4; }
    if offset < t.data.len {
        if offset + body.len > t.data.len || t.data[offset..offset + body.len] != body { return 9; }
        return 0;
    }
    if offset + body.len == total && !complete_sum(frame, t.data, body) { return 1; }
    t.header = frame[..46]; t.data.append(body); return 0;
}
inline fn reset_transfer(t: Transfer&) { t.header = ""; t.data.clear(); }
fn save_transfer(file: const u8[:], t: const Transfer&) -> bool {
    if file.len == 0 || contains(file, 0) || !chunk_header(t.header) || t.data.len > get64(t.header, 34) { return false; }
    var b = str(t.header, t.data); seal(b); return write_file_atomic(file, b);
}
fn resume_transfer(file: const u8[:], t: Transfer&) -> bool {
    if file.len == 0 || contains(file, 0) || stat_kind(file, false) != 1 || stat_size(file, false) > 67108914 { return false; }
    var b = str("");
    if !read_file(file, b) || b.len < 50 || !chunk_header(b) || !checksum_ok(b) { return false; }
    let data = b[46..b.len - 4]; let total = get64(b, 34);
    if data.len > total || (data.len == total && !complete_sum(b, data, "")) { return false; }
    t.header = b[..46]; t.data.clear(); t.data.append(data); return true;
}
fn finish_transfer(path: const u8[:], n: Node&, t: const Transfer&, reply: Reply&) -> i64 {
    if !chunk_header(t.header) || t.data.len != get64(t.header, 34) { return 4; }
    let msg = str(t.header[4..34], t.data, t.header[42..46]);
    return receive_snapshot(path, n, msg, reply);
}

// Local replication targets only. Retiring an ID prevents delayed replies from being reused.
fn change_learner(n: Node&, id: i64, add: bool) -> i64 {
    if !valid(n) || id <= n.voters || id > 7 || id == n.id || member(n, id) || id <= limit(group(config_at(n, n.committed), n.voters)) { return 1; }
    let bit = 1 << (id - 1);
    if (n.retired & bit) != 0 || learner(n, id) == add { return 1; }
    if add { n.learners |= bit; }
    else { n.learners -= bit; n.retired |= bit; }
    let idx = id & 7; n.matched[idx] = 0; n.votes[idx] = false;
    n.next[idx] = if add && n.role == 2 { 1 } else { 0 };
    return 0;
}
fn record_learner(path: const u8[:], n: Node&, id: i64, add: bool) -> i64 {
    var staged = n; let rc = change_learner(staged, id, add);
    if rc != 0 { return rc; }
    return if publish(path, n, staged) { 0 } else { 8 };
}
inline fn new_learner(id: i64, voters: i64, out: Node&) -> bool {
    if voters < 3 || voters > 6 || id <= voters || id > 7 { return false; }
    out = Node { id, voters, .. }; out.learners = 1 << (id - 1); return true;
}
inline fn caught_up(n: const Node&, id: i64) -> bool {
    return valid(n) && n.role == 2 && n.leader == n.id && learner(n, id) && n.count > 0 && n.matched[id] == n.count && n.committed == n.count && n.log[n.count - n.base].term == n.term;
}
