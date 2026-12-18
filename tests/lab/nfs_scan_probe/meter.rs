//! 只编入独立实验副本。通过同一请求的 oneshot 带回读头、分发时间，避免按 XID 另建表。
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::fmt::Write;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

pub struct CountAlloc;
static NEXT: AtomicU64 = AtomicU64::new(0);
#[repr(align(64))]
struct Counts {
    calls: AtomicU64,
    bytes: AtomicU64,
}
static ALLOC: [Counts; 128] = [const {
    Counts {
        calls: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    }
}; 128];
thread_local! {
    static SLOT: usize = (NEXT.fetch_add(1, Relaxed) % 128) as usize;
}

fn count(size: usize) {
    let _ = SLOT.try_with(|slot| {
        ALLOC[*slot].calls.fetch_add(1, Relaxed);
        ALLOC[*slot].bytes.fetch_add(size as u64, Relaxed);
    });
}

// SAFETY: 原样转交给同一个 MiMalloc，计量不分配内存。
unsafe impl GlobalAlloc for CountAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        unsafe { mimalloc::MiMalloc.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        unsafe { mimalloc::MiMalloc.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(size);
        unsafe { mimalloc::MiMalloc.realloc(p, layout, size) }
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { mimalloc::MiMalloc.dealloc(p, layout) }
    }
}

const NAMES: [&str; 7] = [
    "writer_wait",
    "write",
    "sent_to_header",
    "receive",
    "dispatch_to_poll",
    "decode_convert",
    "page",
];
const BINS: usize = 512;
struct Hist {
    sum: AtomicU64,
    bins: [AtomicU64; BINS],
}
static H: [[Hist; 7]; 2] = [const {
    [const {
        Hist {
            sum: AtomicU64::new(0),
            bins: [const { AtomicU64::new(0) }; BINS],
        }
    }; 7]
}; 2];

fn record(h: &Hist, ns: u64) {
    h.sum.fetch_add(ns, Relaxed);
    let x = ns.max(1);
    let k = x.ilog2() as usize;
    let i = (x >> k.saturating_sub(3)) & 7;
    h.bins[8 * k + i as usize].fetch_add(1, Relaxed);
}
tokio::task_local! {static TIMES: Cell<Option<[Instant;6]>>;}
pub fn reply(times: [Instant; 6]) {
    let _ = TIMES.try_with(|cell| cell.set(Some(times)));
}

pub async fn measure<T, E>(future: impl Future<Output = Result<T, E>>, empty: impl FnOnce(&T) -> bool) -> Result<T, E> {
    TIMES
        .scope(Cell::new(None), async {
            let start = Instant::now();
            let result = future.await?;
            let end = Instant::now();
            let group = &H[usize::from(!empty(&result))];
            record(&group[6], (end - start).as_nanos() as u64);
            if let Some(times) = TIMES.with(Cell::get) {
                for (i, t) in times.iter().enumerate() {
                    let until = times.get(i + 1).unwrap_or(&end);
                    record(&group[i], until.saturating_duration_since(*t).as_nanos() as u64);
                }
            }
            Ok(result)
        })
        .await
}

pub fn dump() -> std::io::Result<()> {
    let calls: u64 = ALLOC.iter().map(|v| v.calls.load(Relaxed)).sum();
    let bytes: u64 = ALLOC.iter().map(|v| v.bytes.load(Relaxed)).sum();
    let mut out = String::from("class,metric,count,sum_ns,p50_upper_ns,p95_upper_ns,p99_upper_ns\n");
    for (name, group) in ["empty", "populated"].into_iter().zip(&H) {
        for (key, h) in NAMES.iter().zip(group) {
            let bins = h.bins.each_ref().map(|n| n.load(Relaxed));
            let n: u64 = bins.iter().sum();
            let percentile = |p: u64| {
                let mut seen = 0;
                for (i, count) in bins.iter().enumerate() {
                    seen += count;
                    if seen * 100 >= n * p {
                        let k = i / 8;
                        return if k < 3 {
                            (i % 8) as u64
                        } else {
                            ((((i % 8 + 9) as u128) << (k - 3)) - 1) as u64
                        };
                    }
                }
                0
            };
            let _ = writeln!(
                out,
                "{name},{key},{n},{},{},{},{}",
                h.sum.load(Relaxed),
                percentile(50),
                percentile(95),
                percentile(99)
            );
        }
    }
    fs::write("rpc.csv", out)?;
    fs::write("alloc.csv", format!("calls,requested_bytes\n{calls},{bytes}\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::runtime::Builder;

    #[test]
    fn successful_pages_report_the_final_reply_in_their_own_class() -> std::io::Result<()> {
        let runtime = Builder::new_current_thread().build()?;
        runtime.block_on(async {
            for empty in [true, false] {
                let sample = async {
                    let base = Instant::now() - Duration::from_millis(1);
                    reply([base; 6]);
                    reply(std::array::from_fn(|i| base + Duration::from_micros(i as u64 * 10)));
                    Ok::<_, ()>(empty)
                };
                assert_eq!(measure(sample, |x| *x).await, Ok(empty));
            }
            assert_eq!(measure(async { Err::<bool, _>(1) }, |x| *x).await, Err(1));
        });
        for class in &H {
            for h in &class[..5] {
                assert_eq!(h.sum.load(Relaxed), 10_000);
                assert_eq!(h.bins.iter().map(|v| v.load(Relaxed)).sum::<u64>(), 1);
            }
        }
        Ok(())
    }
}
