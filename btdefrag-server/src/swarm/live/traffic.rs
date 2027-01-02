//! Fixed memory per connection, even when a peer sends many tiny blocks.
use tokio::time::Instant;

const WINDOW: usize = 5;

#[derive(Clone, Copy, Default)]
pub(super) struct Bytes {
    pub(super) up: u64,
    pub(super) down: u64,
}

impl Bytes {
    fn add(&mut self, up: u64, down: u64) {
        self.up = self.up.saturating_add(up);
        self.down = self.down.saturating_add(down);
    }
}

pub(super) struct Traffic {
    start: Instant,
    total: Bytes,
    buckets: [(u64, Bytes); WINDOW],
}

impl Traffic {
    pub(super) fn new() -> Self {
        Self {
            start: Instant::now(),
            total: Bytes::default(),
            buckets: Default::default(),
        }
    }

    pub(super) fn record(&mut self, up: u64, down: u64) {
        self.total.add(up, down);
        let second = self.start.elapsed().as_secs();
        let bucket = &mut self.buckets[second as usize % WINDOW];
        if bucket.0 != second {
            *bucket = (second, Bytes::default());
        }
        bucket.1.add(up, down);
    }

    pub(super) fn sample(&self, now: Instant) -> (Bytes, Bytes) {
        let elapsed = now.saturating_duration_since(self.start);
        let mut recent = Bytes::default();
        for (second, bytes) in self.buckets {
            if elapsed.as_secs().saturating_sub(second) < WINDOW as u64 {
                recent.add(bytes.up, bytes.down);
            }
        }
        // Include the partial current second. Clamp the startup divisor to
        // one second so a first block never produces a huge apparent rate.
        let seconds = elapsed.as_secs_f64().clamp(1.0, WINDOW as f64);
        (
            self.total,
            Bytes {
                up: (recent.up as f64 / seconds).round() as u64,
                down: (recent.down as f64 / seconds).round() as u64,
            },
        )
    }
}
