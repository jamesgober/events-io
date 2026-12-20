//! Measurements of remote mode's link (dev/PLAN-0.6.md section 7). Plain
//! timing loops, no harness dependency.
//!
//! R-6: sealing and opening one frame with AES-256-GCM-SIV under a counter
//! nonce (what the link does, D-068) against ChaCha20-Poly1305 under a
//! random nonce (crypt-io's ChaCha20 takes no caller nonce), at 256 B,
//! 4 KiB and 64 KiB. Each round times both, the order alternating; the
//! report is the median and range over the rounds.
//!
//! Run with `cargo bench --bench link`.

use std::hint::black_box;
use std::time::Instant;

use crypt_io::{Crypt, aead::AesGcmSiv};

type R = Result<(), Box<dyn std::error::Error>>;

const ROUNDS: usize = 9;
const SIZES: [usize; 3] = [256, 4096, 65_536];

/// Nanoseconds per seal-and-open of one `size`-byte message.
fn siv(size: usize, iters: u32) -> Result<f64, Box<dyn std::error::Error>> {
    let send = AesGcmSiv::new(&[7; 32]);
    let receive = AesGcmSiv::new(&[7; 32]);
    let msg = vec![0x5a; size];
    let header = u32::try_from(size + 16)?.to_be_bytes();
    let (mut sealed, mut opened) = (Vec::with_capacity(size + 20), Vec::with_capacity(size));
    let start = Instant::now();
    for n in 0..u64::from(iters) {
        let mut nonce = [0u8; 12];
        nonce[4..].copy_from_slice(&n.to_be_bytes());
        sealed.clear();
        sealed.extend_from_slice(&header);
        send.seal_into(&nonce, &header, &msg, &mut sealed)?;
        receive.open_into(&nonce, &sealed[..4], &sealed[4..], &mut opened)?;
        black_box(&opened);
    }
    Ok(start.elapsed().as_nanos() as f64 / f64::from(iters))
}

/// The same with ChaCha20-Poly1305 and a random 12-byte nonce, which the
/// frame would carry.
fn chacha(size: usize, iters: u32) -> Result<f64, Box<dyn std::error::Error>> {
    let send = Crypt::new().keyed(&[7; 32])?;
    let receive = Crypt::new().keyed(&[7; 32])?;
    let msg = vec![0x5a; size];
    let header = u32::try_from(size + 28)?.to_be_bytes();
    let (mut sealed, mut opened) = (Vec::with_capacity(size + 32), Vec::with_capacity(size));
    let start = Instant::now();
    for _ in 0..iters {
        sealed.clear();
        send.encrypt_with_aad_into(&msg, &header, &mut sealed)?;
        opened.clear();
        receive.decrypt_with_aad_into(&sealed, &header, &mut opened)?;
        black_box(&opened);
    }
    Ok(start.elapsed().as_nanos() as f64 / f64::from(iters))
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

fn r6() -> R {
    println!("R-6 frame cipher: seal + open per frame, median of {ROUNDS} rounds (range)");
    for size in SIZES {
        // About 100 ms a measurement.
        let probe = siv(size, 200)?.max(1.0);
        let iters = u32::try_from(((100_000_000.0 / probe) as u64).clamp(1_000, 5_000_000))?;
        let (mut a, mut b) = (Vec::new(), Vec::new());
        for round in 0..ROUNDS {
            if round % 2 == 0 {
                a.push(siv(size, iters)?);
                b.push(chacha(size, iters)?);
            } else {
                b.push(chacha(size, iters)?);
                a.push(siv(size, iters)?);
            }
        }
        let (amin, amax) = (
            a.iter().copied().fold(f64::MAX, f64::min),
            a.iter().copied().fold(0.0, f64::max),
        );
        let (bmin, bmax) = (
            b.iter().copied().fold(f64::MAX, f64::min),
            b.iter().copied().fold(0.0, f64::max),
        );
        let (am, bm) = (median(&mut a), median(&mut b));
        let mbps = |ns: f64| size as f64 / ns * 1e9 / (1u64 << 20) as f64;
        println!(
            "  {size:>6} B: AES-256-GCM-SIV, counter nonce {am:>9.0} ns ({amin:.0} to {amax:.0}), {:>6.0} MiB/s; \
             ChaCha20-Poly1305, random nonce {bm:>9.0} ns ({bmin:.0} to {bmax:.0}), {:>6.0} MiB/s; \
             ChaCha20 / SIV {:.2}",
            mbps(am),
            mbps(bm),
            bm / am
        );
    }
    Ok(())
}

fn main() -> R {
    let only = std::env::var("ONLY").unwrap_or_default();
    if only.is_empty() || only.split(',').any(|o| o == "r6") {
        r6()?;
    }
    Ok(())
}
