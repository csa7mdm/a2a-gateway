use axum::http::{HeaderMap, HeaderValue};
use serde_json::json;
use std::time::Duration;

use crate::config::ProofConfig;

#[derive(Clone)]
pub(crate) struct ProofHook {
    stamp: Option<(reqwest::Client, String)>,
}

impl ProofHook {
    pub(crate) fn new(config: &ProofConfig) -> Option<Self> {
        let url = config.url.as_deref()?;
        let stamp = if config.async_stamp {
            reqwest::Client::builder()
                .timeout(Duration::from_millis(config.timeout_ms))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .ok()
                .map(|client| (client, format!("{}/v1/stamps", url.trim_end_matches('/'))))
        } else {
            None
        };
        Some(Self { stamp })
    }

    pub(crate) fn attach(&self, headers: &mut HeaderMap, request_hash: [u8; 32], response: &[u8]) {
        let mut pair = [b':'; 129];
        encode_hex(&request_hash, &mut pair[..64]);
        encode_hex(&sha256(response), &mut pair[65..]);
        let mut digest_hex = [0; 64];
        encode_hex(&sha256(&pair), &mut digest_hex);
        headers.insert(
            "x-maqam-receipt-sha256",
            HeaderValue::from_bytes(&digest_hex).expect("SHA-256 hex is a valid header value"),
        );

        if let Some((client, url)) = &self.stamp {
            let client = client.clone();
            let url = url.clone();
            tokio::spawn(async move {
                let _ = client
                    .post(url)
                    .json(&json!({
                        "digest_sha256": std::str::from_utf8(&digest_hex).expect("SHA-256 hex is ASCII"),
                        "kind": "a2a-jsonrpc-receipt",
                        "tool": "a2a-gateway",
                    }))
                    .send()
                    .await;
            });
        }
    }
}

fn encode_hex(digest: &[u8; 32], output: &mut [u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let (pairs, _) = output.as_chunks_mut::<2>();
    for (&byte, pair) in digest.iter().zip(pairs) {
        pair[0] = HEX[(byte >> 4) as usize];
        pair[1] = HEX[(byte & 0x0f) as usize];
    }
}

// SHA-256 initial state and round constants from FIPS 180-4.
const INITIAL: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];
const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub(crate) fn sha256(input: &[u8]) -> [u8; 32] {
    let mut state = INITIAL;
    let (blocks, remainder) = input.as_chunks::<64>();
    for block in blocks {
        compress(&mut state, block);
    }

    let mut last = [0; 64];
    last[..remainder.len()].copy_from_slice(remainder);
    last[remainder.len()] = 0x80;
    if remainder.len() >= 56 {
        compress(&mut state, &last);
        last = [0; 64];
    }
    last[56..].copy_from_slice(&(input.len() as u64).wrapping_mul(8).to_be_bytes());
    compress(&mut state, &last);

    let mut digest = [0; 32];
    let (digest_words, _) = digest.as_chunks_mut::<4>();
    for (word, bytes) in state.into_iter().zip(digest_words) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
    digest
}

fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
    let mut words = [0u32; 64];
    let (block_words, _) = block.as_chunks::<4>();
    for (word, &bytes) in words.iter_mut().zip(block_words) {
        *word = u32::from_be_bytes(bytes);
    }
    for i in 16..64 {
        let x = words[i - 15];
        let y = words[i - 2];
        let s0 = x.rotate_right(7) ^ x.rotate_right(18) ^ (x >> 3);
        let s1 = y.rotate_right(17) ^ y.rotate_right(19) ^ (y >> 10);
        words[i] = words[i - 16]
            .wrapping_add(s0)
            .wrapping_add(words[i - 7])
            .wrapping_add(s1);
    }

    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for (word, k) in words.into_iter().zip(K) {
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let choose = (e & f) ^ (!e & g);
        let t1 = h
            .wrapping_add(s1)
            .wrapping_add(choose)
            .wrapping_add(k)
            .wrapping_add(word);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let majority = (a & b) ^ (a & c) ^ (b & c);
        let t2 = s0.wrapping_add(majority);
        [a, b, c, d, e, f, g, h] = [t1.wrapping_add(t2), a, b, c, d.wrapping_add(t1), e, f, g];
    }

    for (word, working) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
        *word = word.wrapping_add(working);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_known_vectors() {
        for (input, expected) in [
            (
                &b""[..],
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                &b"abc"[..],
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                &b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"[..],
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
        ] {
            let mut actual = [0; 64];
            encode_hex(&sha256(input), &mut actual);
            assert_eq!(actual.as_slice(), expected.as_bytes());
        }
    }
}
