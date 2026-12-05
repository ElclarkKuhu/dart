use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

#[derive(Debug)]
struct BucketState {
    tokens: f64,
    last_refill: Instant,
}

/// Smooth reservation-based token-bucket rate limiter supporting dynamic runtime rate updates.
/// Uses bounded token debt so concurrent workers never discard partial tokens or starve each other.
/// `limit_bps == 0` means unlimited.
#[derive(Debug)]
pub struct TokenBucket {
    limit_bps: AtomicU64,
    state: Mutex<BucketState>,
    notify: Notify,
}

impl TokenBucket {
    pub fn new(limit_bps: Option<u64>) -> Arc<Self> {
        let rate = limit_bps.unwrap_or(0);
        Arc::new(Self {
            limit_bps: AtomicU64::new(rate),
            state: Mutex::new(BucketState {
                tokens: (rate as f64) * 0.2,
                last_refill: Instant::now(),
            }),
            notify: Notify::new(),
        })
    }

    pub fn set_limit(&self, limit_bps: Option<u64>) {
        let rate = limit_bps.unwrap_or(0);
        self.limit_bps.store(rate, Ordering::Release);
        {
            let mut state = self.state.lock();
            state.last_refill = Instant::now();
            state.tokens = (rate as f64) * 0.15;
        }
        self.notify.notify_waiters();
    }

    pub fn limit_bps(&self) -> Option<u64> {
        let r = self.limit_bps.load(Ordering::Acquire);
        if r == 0 { None } else { Some(r) }
    }

    pub fn is_limited(&self) -> bool {
        self.limit_bps.load(Ordering::Acquire) > 0
    }

    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        loop {
            let rate = self.limit_bps.load(Ordering::Acquire);
            if rate == 0 {
                return;
            }
            let (wait_dur, reserved) = {
                let mut state = self.state.lock();
                let now = Instant::now();
                let elapsed = now.duration_since(state.last_refill).as_secs_f64();
                state.last_refill = now;

                let rate_f = rate as f64;
                // Keep burst small (~200 ms) so speed updates feel crisp and smooth.
                let max_burst = (rate_f * 0.2).max(32_768.0);
                let max_debt = (rate_f * 0.25).max(65_536.0);
                state.tokens = (state.tokens + elapsed * rate_f).min(max_burst);

                let needed = bytes as f64;
                if state.tokens >= needed {
                    state.tokens -= needed;
                    return;
                }

                if state.tokens > -max_debt {
                    // Reserve tokens immediately (allowing bounded debt) so accumulated
                    // partial tokens are never discarded across competing workers.
                    state.tokens -= needed;
                    let debt = -state.tokens;
                    (Duration::from_secs_f64((debt / rate_f).max(0.001)), true)
                } else {
                    // Queue is saturated; wait briefly without wiping accumulated progress.
                    let excess = (-state.tokens) - (max_debt * 0.5);
                    (
                        Duration::from_secs_f64((excess / rate_f).clamp(0.005, 0.1)),
                        false,
                    )
                }
            };

            tokio::select! {
                biased;
                _ = self.notify.notified() => {
                    if reserved || self.limit_bps.load(Ordering::Acquire) == 0 {
                        return;
                    }
                }
                _ = tokio::time::sleep(wait_dur) => {
                    if reserved {
                        return;
                    }
                }
            }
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

/// Computes an adaptive pacing slice size based on active rate limits so low limits remain
/// responsive to pause/cancel while high limits keep lock overhead minimal.
pub fn adaptive_slice_bytes(global: &TokenBucket, per_download: &TokenBucket) -> usize {
    let min_limit = match (global.limit_bps(), per_download.limit_bps()) {
        (Some(a), Some(b)) => a.min(b),
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => return 64 * 1024,
    };
    // Target ~50 ms per slice, clamped to [4 KiB, 32 KiB]
    (min_limit / 20).clamp(4 * 1024, 32 * 1024) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_workers_do_not_starve_under_rate_limit() {
        let bucket = TokenBucket::new(Some(256 * 1024)); // 256 KiB/s
        let start = Instant::now();
        let mut handles = Vec::new();
        for _ in 0..8 {
            let b = Arc::clone(&bucket);
            handles.push(tokio::spawn(async move {
                // Each worker acquires 16 KiB -> 128 KiB total (~0.3s-0.5s with initial burst)
                b.acquire(16 * 1024).await;
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "Concurrent workers starved under TokenBucket: took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn removing_limit_wakes_sleeping_worker_immediately() {
        let bucket = TokenBucket::new(Some(1024)); // 1 KiB/s
        let b = Arc::clone(&bucket);
        let handle = tokio::spawn(async move {
            b.acquire(32 * 1024).await;
        });
        tokio::time::sleep(Duration::from_millis(25)).await;
        let wake_start = Instant::now();
        bucket.set_limit(None);
        handle.await.unwrap();
        assert!(wake_start.elapsed() < Duration::from_millis(250));
    }
}
