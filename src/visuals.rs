use crate::stats::TraceSample;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

const HISTOGRAM_BUCKETS: usize = 8;
const MAX_BAR_WIDTH: usize = 28;

/// Renders an ASCII response-time distribution histogram across `samples`.
pub fn render_latency_histogram(samples: &[TraceSample]) -> String {
    if samples.is_empty() {
        return "Latency Distribution:\n  (no samples)".to_string();
    }

    let mut min_ms = f64::INFINITY;
    let mut max_ms = 0.0_f64;
    let values_ms: Vec<f64> = samples
        .iter()
        .map(|entry| {
            let ms = entry.sample.response_time().as_secs_f64() * 1000.0;
            min_ms = min_ms.min(ms);
            max_ms = max_ms.max(ms);
            ms
        })
        .collect();

    let span_ms = (max_ms - min_ms).max(0.01);
    let bucket_width = span_ms / HISTOGRAM_BUCKETS as f64;
    let mut counts = [0usize; HISTOGRAM_BUCKETS];
    for value in &values_ms {
        let idx = (((*value - min_ms) / bucket_width).floor() as usize).min(HISTOGRAM_BUCKETS - 1);
        counts[idx] += 1;
    }

    let max_count = counts.iter().copied().max().unwrap_or(1).max(1);
    let total = samples.len() as f64;
    let mut out = String::from("Latency Distribution (Response ms):\n");
    for (bucket_idx, &count) in counts.iter().enumerate() {
        let low = min_ms + bucket_idx as f64 * bucket_width;
        let high = low + bucket_width;
        let bar_len = (count * MAX_BAR_WIDTH + max_count - 1) / max_count;
        let bar_len = if count == 0 { 0 } else { bar_len.max(1) };
        let bar: String = "#".repeat(bar_len);
        let pct = (count as f64 / total) * 100.0;
        let _ = writeln!(
            out,
            "  [{:>7.2} - {:>7.2}] {:>5} ({:>5.1}%) | {}",
            low, high, count, pct, bar
        );
    }
    out.trim_end().to_string()
}

/// Renders 1-second windowed throughput and latency checkpoints across `samples`.
pub fn render_timeline_checkpoints(samples: &[TraceSample]) -> String {
    if samples.is_empty() {
        return "Timeline (1s windows):\n  (no samples)".to_string();
    }

    let mut windows: BTreeMap<u64, Vec<&TraceSample>> = BTreeMap::new();
    for entry in samples {
        let second_bucket = entry.offset_from_epoch.as_secs();
        windows.entry(second_bucket).or_default().push(entry);
    }

    let mut out = String::from("Timeline (1s windows):\n  Window      Count     Ok    Err   p50 ms   p99 ms\n");
    for (sec, bucket) in windows {
        let total = bucket.len();
        let ok = bucket.iter().filter(|e| e.sample.request_succeeded).count();
        let err = total - ok;
        let mut resp_ms: Vec<f64> = bucket
            .iter()
            .map(|e| e.sample.response_time().as_secs_f64() * 1000.0)
            .collect();
        resp_ms.sort_by(f64::total_cmp);
        let p50 = percentile_ms(&resp_ms, 50.0);
        let p99 = percentile_ms(&resp_ms, 99.0);
        let window_label = format!("{}s..{}s", sec, sec + 1);
        let _ = writeln!(
            out,
            "  {:<9} {:>6} {:>6} {:>6} {:>8.2} {:>8.2}",
            window_label,
            total,
            ok,
            err,
            p50,
            p99
        );
    }
    out.trim_end().to_string()
}

fn percentile_ms(sorted: &[f64], percentile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((percentile / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

/// Streams per-request timing samples to a CSV file sorted by `request_index`.
pub fn write_trace_csv(path: &Path, samples: &[TraceSample]) -> std::io::Result<()> {
    let mut ordered = samples.to_vec();
    ordered.sort_by_key(|entry| entry.request_index);

    let file = File::create(path)?;
    let mut writer = BufWriter::new(file);
    writeln!(
        writer,
        "request_index,offset_ms,succeeded,queue_ms,service_ms,response_ms"
    )?;
    for entry in ordered {
        let offset_ms = entry.offset_from_epoch.as_secs_f64() * 1000.0;
        let queue_ms = entry.sample.queueing_delay.as_secs_f64() * 1000.0;
        let service_ms = entry.sample.service_time.as_secs_f64() * 1000.0;
        let response_ms = entry.sample.response_time().as_secs_f64() * 1000.0;
        writeln!(
            writer,
            "{},{:.3},{},{:.3},{:.3},{:.3}",
            entry.request_index,
            offset_ms,
            entry.sample.request_succeeded,
            queue_ms,
            service_ms,
            response_ms
        )?;
    }
    writer.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::RequestSample;
    use std::time::Duration;

    fn sample(idx: usize, offset_ms: u64, ok: bool, queue_ms: u64, service_ms: u64) -> TraceSample {
        TraceSample {
            request_index: idx,
            offset_from_epoch: Duration::from_millis(offset_ms),
            sample: RequestSample {
                request_succeeded: ok,
                queueing_delay: Duration::from_millis(queue_ms),
                service_time: Duration::from_millis(service_ms),
            },
        }
    }

    #[test]
    fn test_render_latency_histogram_displays_buckets_and_bars() {
        let samples = vec![
            sample(0, 10, true, 0, 2),
            sample(1, 20, true, 1, 3),
            sample(2, 30, true, 2, 18),
        ];
        let hist = render_latency_histogram(&samples);
        assert!(hist.contains("Latency Distribution (Response ms):"));
        assert!(hist.contains("#"));
        assert!(hist.contains("100.0%") || hist.contains("66.7%") || hist.contains("33.3%"));
    }

    #[test]
    fn test_render_timeline_checkpoints_groups_by_second() {
        let samples = vec![
            sample(0, 200, true, 0, 5),
            sample(1, 800, false, 1, 9),
            sample(2, 1200, true, 0, 15),
        ];
        let timeline = render_timeline_checkpoints(&samples);
        assert!(timeline.contains("0s..1s"));
        assert!(timeline.contains("1s..2s"));
        assert!(timeline.contains("10.00"));
        assert!(timeline.contains("15.00"));
    }

    #[test]
    fn test_write_trace_csv_orders_rows_and_writes_header() {
        let samples = vec![
            sample(2, 150, false, 3, 7),
            sample(0, 10, true, 1, 4),
            sample(1, 75, true, 2, 5),
        ];
        let trace_path = std::env::temp_dir().join(format!("floodgate_trace_{}.csv", std::process::id()));
        write_trace_csv(&trace_path, &samples).unwrap();
        let contents = std::fs::read_to_string(&trace_path).unwrap();
        let _ = std::fs::remove_file(&trace_path);

        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0], "request_index,offset_ms,succeeded,queue_ms,service_ms,response_ms");
        assert!(lines[1].starts_with("0,10.000,true,1.000,4.000,5.000"));
        assert!(lines[2].starts_with("1,75.000,true,2.000,5.000,7.000"));
        assert!(lines[3].starts_with("2,150.000,false,3.000,7.000,10.000"));
    }
}
