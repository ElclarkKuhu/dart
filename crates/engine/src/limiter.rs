use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug)]
struct BucketState {
    tokens: f64,
    last_refill: Instant,
}

/// Smooth token-bucket rate limiter supporting dynamic runtime rate updates.
/// `limit_bps == 0` means unlimited.
#[derive(Debug)]
pub struct TokenBucket {
    limit_bps: AtomicU64,
    state: Mutex<BucketState>,
}

impl TokenBucket {
    pub fn new(limit_bps: Option<u64>) -> Arc<Self> {
        let rate = limit_bps.unwrap_or(0);
        Arc::new(Self {
            limit_bps: AtomicU64::new(rate),
            state: Mutex::new(BucketState {
                tokens: (rate as f64) * 0.25,
                last_refill: Instant::now(),
            }),
        })
    }

    pub fn set_limit(&self, limit_bps: Option<u64>) {
        let rate = limit_bps.unwrap_or(0);
        self.limit_bps.store(rate, Ordering::Relaxed);
        let mut state = self.state.lock();
        state.last_refill = Instant::now();
        state.tokens = (rate as f64) * 0.15;
    }

    pub fn limit_bps(&self) -> Option<u64> {
        let r = self.limit_bps.load(Ordering::Relaxed);
        if r == 0 { None } else { Some(r) }
    }

    pub fn is_limited(&self) -> bool {
        self.limit_bps.load(Ordering::Relaxed) > 0
    }

    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        loop {
            let rate = self.limit_bps.load(Ordering::Relaxed);
            if rate == 0 {
                return;
            }
            let wait_dur = {
                let mut state = self.state.lock();
                let now = Instant::now();
                let elapsed = now.duration_since(state.last_refill).as_secs_f64();
                state.last_refill = now;

                let rate_f = rate as f64;
                // Keep burst small (~200 ms) so speed updates feel crisp and smooth.
                let max_burst = (rate_f * 0.2).max(32_768.0);
                state.tokens = (state.tokens + elapsed * rate_f).min(max_burst);

                let needed = bytes as f64;
                if state.tokens >= needed {
                    state.tokens -= needed;
                    return;
                }
                let deficit = needed - state.tokens;
                state.tokens = 0.0;
                Duration::from_secs_f64((deficit / rate_f).clamp(0.001, 0.25))
            };
            tokio::time::sleep(wait_dur).await;
        }
    }
}

pub async fn acquire_both(
    global: &TokenBucket,
    per_download: &TokenBucket,
    bytes: usize,
) {
    if global.is_limited() {
        global.acquire(bytes).await;
    }
    if per_download.is_limited() {
        per_download.acquire(bytes).await;
    }
}
