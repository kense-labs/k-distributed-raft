namespace ballot_crc;

import std;

fn update(previous: u32, s: const u8[:]) -> u32 {
    var state: u32 = previous ^ 0xffffffff;
    for c in s { state ^= c; for j in 8 { if (state & 1) != 0 { state = (state >> 1) ^ 0xedb88320; } else { state >>= 1; } } }
    return state ^ 0xffffffff;
}
fn checksum(s: const u8[:]) -> u32 { return update(0, s); }
fn verify(s: const u8[:], value: u32) -> bool { return checksum(s) == value; }
