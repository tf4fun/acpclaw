//! iLink wire compatibility only. ECB provides no authentication.
use anyhow::{Result, ensure};

type Block = [u8; 16];

const fn xtime(x: u8) -> u8 {
    (x << 1) ^ if x & 0x80 != 0 { 0x1b } else { 0 }
}

const fn multiply(mut a: u8, mut b: u8) -> u8 {
    let mut product = 0;
    while b != 0 {
        if b & 1 != 0 {
            product ^= a;
        }
        a = xtime(a);
        b >>= 1;
    }
    product
}

// FIPS 197 §5.1.1: multiplicative inverse in GF(2^8), then affine map.
const fn boxes() -> ([u8; 256], [u8; 256]) {
    let mut forward = [0; 256];
    let mut inverse = [0; 256];
    let mut x = 0;
    while x < 256 {
        let mut y = 1;
        // x^254 = x^2 * x^4 * ... * x^128, also maps zero to zero.
        let mut power = x as u8;
        let mut i = 0;
        while i < 7 {
            power = multiply(power, power);
            y = multiply(y, power);
            i += 1;
        }
        let s =
            y ^ y.rotate_left(1) ^ y.rotate_left(2) ^ y.rotate_left(3) ^ y.rotate_left(4) ^ 0x63;
        forward[x] = s;
        inverse[s as usize] = x as u8;
        x += 1;
    }
    (forward, inverse)
}
const BOXES: ([u8; 256], [u8; 256]) = boxes();

fn expand(key: Block) -> [Block; 11] {
    let mut keys = [key; 11];
    let mut rc = 1;
    for round in 1..=10 {
        let prev = keys[round - 1];
        let mut word = [prev[13], prev[14], prev[15], prev[12]].map(|x| BOXES.0[x as usize]);
        word[0] ^= rc;
        rc = xtime(rc);
        for i in 0..16 {
            word[i % 4] ^= prev[i];
            keys[round][i] = word[i % 4];
        }
    }
    keys
}

fn add_key(state: &mut Block, key: &Block) {
    for (x, k) in state.iter_mut().zip(key) {
        *x ^= k;
    }
}

fn sub_shift(state: &mut Block, inverse: bool) {
    let old = *state;
    let table = if inverse { &BOXES.1 } else { &BOXES.0 };
    for (i, byte) in state.iter_mut().enumerate() {
        let shift = (i % 4) * if inverse { 12 } else { 4 };
        *byte = table[old[(i + shift) % 16] as usize];
    }
}

fn mix(state: &mut Block, inverse: bool) {
    for c in state.chunks_exact_mut(4) {
        // M^-1 = M * M²; M² only mixes opposite rows.
        if inverse {
            let a = xtime(xtime(c[0] ^ c[2]));
            let b = xtime(xtime(c[1] ^ c[3]));
            c[0] ^= a;
            c[2] ^= a;
            c[1] ^= b;
            c[3] ^= b;
        }
        let sum = c[0] ^ c[1] ^ c[2] ^ c[3];
        let first = c[0];
        c[0] ^= sum ^ xtime(c[0] ^ c[1]);
        c[1] ^= sum ^ xtime(c[1] ^ c[2]);
        c[2] ^= sum ^ xtime(c[2] ^ c[3]);
        c[3] ^= sum ^ xtime(c[3] ^ first);
    }
}

pub fn encrypt(mut data: Vec<u8>, key: Block) -> Vec<u8> {
    let pad = 16 - data.len() % 16;
    data.resize(data.len() + pad, pad as u8);
    let keys = expand(key);
    for block in data.as_chunks_mut::<16>().0 {
        add_key(block, &keys[0]);
        for (round, round_key) in keys.iter().enumerate().skip(1) {
            sub_shift(block, false);
            if round != 10 {
                mix(block, false);
            }
            add_key(block, round_key);
        }
    }
    data
}

pub fn decrypt(mut data: Vec<u8>, key: Block) -> Result<Vec<u8>> {
    ensure!(
        !data.is_empty() && data.len() % 16 == 0,
        "invalid AES ciphertext length"
    );
    let keys = expand(key);
    for block in data.as_chunks_mut::<16>().0 {
        add_key(block, &keys[10]);
        for round in (0..10).rev() {
            sub_shift(block, true);
            add_key(block, &keys[round]);
            if round != 0 {
                mix(block, true);
            }
        }
    }
    let pad = data[data.len() - 1] as usize;
    ensure!(
        (1..=16).contains(&pad) && data[data.len() - pad..].iter().all(|&b| b as usize == pad),
        "invalid PKCS#7 padding"
    );
    data.truncate(data.len() - pad);
    Ok(data)
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(s, "{b:02x}").unwrap();
    }
    s
}

/// RFC 1321, returning the lowercase digest expected by getuploadurl.
pub fn md5(data: &[u8]) -> String {
    const S: [[u32; 4]; 4] = [
        [7, 12, 17, 22],
        [5, 9, 14, 20],
        [4, 11, 16, 23],
        [6, 10, 15, 21],
    ];
    let k: [u32; 64] =
        std::array::from_fn(|i| (((i + 1) as f64).sin().abs() * 4294967296.0) as u32);
    let mut state = [0x67452301u32, 0xefcdab89, 0x98badcfe, 0x10325476];
    let (blocks, rem) = data.as_chunks::<64>();
    let mut tail = [0; 128];
    let end = if rem.len() < 56 { 64 } else { 128 };
    tail[..rem.len()].copy_from_slice(rem);
    tail[rem.len()] = 0x80;
    tail[end - 8..end].copy_from_slice(&((data.len() as u64) * 8).to_le_bytes());
    for block in blocks.iter().chain(tail[..end].as_chunks::<64>().0) {
        let words: [u32; 16] = std::array::from_fn(|i| {
            u32::from_le_bytes(block[i * 4..i * 4 + 4].try_into().unwrap())
        });
        let [mut a, mut b, mut c, mut d] = state;
        for i in 0..64 {
            let (f, g) = match i / 16 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), 5 * i + 1),
                2 => (b ^ c ^ d, 3 * i + 5),
                _ => (c ^ (b | !d), 7 * i),
            };
            let sum = a
                .wrapping_add(f)
                .wrapping_add(k[i])
                .wrapping_add(words[g % 16]);
            (a, b, c, d) = (d, b.wrapping_add(sum.rotate_left(S[i / 16][i % 4])), b, c);
        }
        for (word, x) in state.iter_mut().zip([a, b, c, d]) {
            *word = word.wrapping_add(x);
        }
    }
    hex(state.map(u32::to_le_bytes).as_flattened())
}
