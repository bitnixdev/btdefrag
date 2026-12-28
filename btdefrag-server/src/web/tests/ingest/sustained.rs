//! Warm, fixed-size, unique files. Compare standalone hash completions
//! with committed identities, both across the entire run and mid-stream.
//! Run alone: the CPU clock covers every thread in the test process.
use super::*;
use crate::storage::{capacity::IngestCapacity, file_store::FileDigest};
use futures::StreamExt;
use rand::{RngCore, SeedableRng};
use std::sync::atomic::{AtomicU64, Ordering};

const MIB: usize = 8;
const FILES: usize = 256;

fn cpu() -> Duration {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use rustix::time::{ClockId, clock_gettime};
        clock_gettime(ClockId::ProcessCPUTime)
            .try_into()
            .expect("process time")
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    panic!("sustained benchmark requires process CPU time")
}

#[derive(Clone, Copy)]
pub(super) struct Clock {
    start: Instant,
    cpu: Duration,
}
impl Clock {
    pub(super) fn new(start: Instant) -> Self {
        Self { start, cpu: cpu() }
    }
    pub(super) fn sample(self, files: usize) -> Point {
        Point {
            files,
            wall: self.start.elapsed(),
            cpu: cpu() - self.cpu,
        }
    }
}

pub(super) struct Point {
    files: usize,
    wall: Duration,
    cpu: Duration,
}
pub(super) struct Window {
    samples: Vec<Point>,
    last: Point,
}
impl Window {
    pub(super) fn new(samples: Vec<Point>, last: Point) -> Self {
        Self { samples, last }
    }
    fn report(&self, round: usize, mode: &str, workers: usize) -> anyhow::Result<()> {
        let observed = |threshold| {
            self.samples
                .iter()
                .find(|p| p.files >= threshold && p.wall <= self.last.wall)
                .ok_or_else(|| anyhow::anyhow!("no sample at {threshold} files"))
        };
        let first = observed(1)?;
        let low = observed(FILES / 4)?;
        let high = observed(3 * FILES / 4)?;
        anyhow::ensure!(low.files < high.files, "insufficient steady samples");
        let secs = self.last.wall.as_secs_f64();
        let middle = (high.wall - low.wall).as_secs_f64();
        eprintln!(
            "sustained round={round} mode={mode} workers={workers} MiB_s={:.1} cores={:.2} first_ms={:.2} from={} to={} mid_MiB_s={:.1} mid_cores={:.2} tail_ms={:.2} total_ms={:.2}",
            (MIB * FILES) as f64 / secs,
            self.last.cpu.as_secs_f64() / secs,
            first.wall.as_secs_f64() * 1000.,
            low.files,
            high.files,
            (MIB * (high.files - low.files)) as f64 / middle,
            (high.cpu - low.cpu).as_secs_f64() / middle,
            (self.last.wall - high.wall).as_secs_f64() * 1000.,
            secs * 1000.
        );
        Ok(())
    }
}

async fn standalone(paths: &[std::path::PathBuf], workers: usize) -> anyhow::Result<Window> {
    let bytes = Arc::new(AtomicU64::new(0));
    let clock = Clock::new(Instant::now());
    let mut tasks = futures::stream::iter(paths.iter().cloned())
        .map(|path| {
            let bytes = bytes.clone();
            tokio::task::spawn_blocking(move || FileDigest::new(&path).hash_counted(Some(&bytes)))
        })
        .buffer_unordered(workers);
    let mut points = Vec::with_capacity(paths.len());
    while let Some(result) = tasks.next().await {
        result??;
        points.push(clock.sample(points.len() + 1));
    }
    let last = clock.sample(points.len());
    assert_eq!(
        bytes.load(Ordering::Relaxed),
        (paths.len() * MIB * 1024 * 1024) as u64
    );
    Ok(Window::new(points, last))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual release measurement: creates 2 GiB of temporary files; run in isolation"]
async fn sustained_ingest() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("input");
    std::fs::create_dir(&root)?;
    let mut data = vec![0; MIB << 20];
    let mut rng = rand::rngs::StdRng::seed_from_u64(0x51ca);
    let mut paths = Vec::new();
    for i in 0..FILES {
        rng.fill_bytes(&mut data);
        let path = root.join(i.to_string());
        std::fs::write(&path, &data)?;
        paths.push(path);
    }
    let workers = IngestCapacity::configured(None).concurrency()?;
    standalone(&paths, workers).await?;
    for round in 0..4 {
        let reverse = matches!(round, 1 | 2);
        for durable in [reverse, !reverse] {
            if durable {
                let db = OwnDb::connect(&tmp.path().join(format!("{round}.db"))).await?;
                let sample = catalog_scan(db, &root, workers as u8, FILES, Load::Sustained).await?;
                assert!(sample.live > 0 && !sample.controls.is_empty());
                sample.window.unwrap().report(round, "durable", workers)?;
                eprintln!(
                    "probes round={round} status={} controls={}",
                    latency(sample.dashboard),
                    latency(sample.controls)
                );
            } else {
                standalone(&paths, workers)
                    .await?
                    .report(round, "standalone", workers)?;
            }
        }
    }
    Ok(())
}
