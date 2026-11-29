use serde::Serialize;
use std::time::Duration;

#[derive(Debug, Default, PartialEq, Serialize)]
pub struct PercentileStats {
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestSample {
    pub request_succeeded: bool,
    pub queueing_delay: Duration,
    pub service_time: Duration,
}

impl RequestSample {
    pub fn response_time(&self) -> Duration { self.queueing_delay + self.service_time }
}

#[derive(Debug, PartialEq, Serialize)]
pub struct BenchmarkReport {
    pub protocol: String,
    pub total_requests: usize,
    pub successful_requests: usize,
    pub failed_requests: usize,
    pub total_duration: Duration,
    pub queue_percentiles: PercentileStats,
    pub service_percentiles: PercentileStats,
    pub percentiles: PercentileStats,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SloCriteria {
    pub max_p99_ms: f64,
    pub max_failed_requests: usize,
    pub min_rps: f64,
}

#[derive(Debug, PartialEq)]
pub struct SloBreach {
    pub reason: String,
}

impl BenchmarkReport {
    pub fn from_samples(protocol: &str, total_requests: usize, total_duration: Duration, samples: &[(bool, Duration)]) -> Self {
        let mut successful_requests = 0;
        let mut latencies = Vec::with_capacity(samples.len());
        for &(is_ok, latency) in samples {
            if is_ok { successful_requests += 1; }
            latencies.push(latency);
        }
        Self {
            protocol: protocol.to_string(),
            total_requests,
            successful_requests,
            failed_requests: total_requests.saturating_sub(successful_requests),
            total_duration,
            queue_percentiles: PercentileStats::default(),
            service_percentiles: PercentileStats::default(),
            percentiles: PercentileStats::compute(&latencies),
        }
    }

    pub fn from_request_samples(
        protocol: &str,
        total_requests: usize,
        total_duration: Duration,
        request_samples: &[RequestSample],
    ) -> Self {
        let successful_requests = request_samples.iter().filter(|request_sample| request_sample.request_succeeded).count();
        Self {
            protocol: protocol.to_string(),
            total_requests,
            successful_requests,
            failed_requests: total_requests.saturating_sub(successful_requests),
            total_duration,
            queue_percentiles: compute_phase_stats(request_samples, |request_sample| request_sample.queueing_delay),
            service_percentiles: compute_phase_stats(request_samples, |request_sample| request_sample.service_time),
            percentiles: compute_phase_stats(request_samples, RequestSample::response_time),
        }
    }

    pub fn throughput_rps(&self) -> f64 {
        let duration_secs = self.total_duration.as_secs_f64();
        if duration_secs <= 0.0 {
            return 0.0;
        }
        self.total_requests as f64 / duration_secs
    }

    pub fn check_slo(&self, criteria: &SloCriteria) -> Result<(), SloBreach> {
        if self.percentiles.p99_ms > criteria.max_p99_ms {
            return Err(SloBreach {
                reason: format!(
                    "p99 {:.2}ms exceeded threshold {:.2}ms",
                    self.percentiles.p99_ms, criteria.max_p99_ms
                ),
            });
        }

        if self.failed_requests > criteria.max_failed_requests {
            return Err(SloBreach {
                reason: format!(
                    "{} failed requests exceeded threshold {}",
                    self.failed_requests, criteria.max_failed_requests
                ),
            });
        }

        let throughput = self.throughput_rps();
        if throughput < criteria.min_rps {
            return Err(SloBreach {
                reason: format!(
                    "throughput {:.2} req/s below floor {:.2} req/s",
                    throughput, criteria.min_rps
                ),
            });
        }

        Ok(())
    }

    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

fn format_percentile_row(phase_label: &str, percentile_stats: &PercentileStats) -> String {
    format!(
        "  {:<13} {:>8.2} {:>8.2} {:>8.2} {:>8.2}",
        phase_label,
        percentile_stats.p50_ms,
        percentile_stats.p90_ms,
        percentile_stats.p95_ms,
        percentile_stats.p99_ms,
    )
}

pub fn render_ascii_table(benchmark_report: &BenchmarkReport) -> String {
    let duration_seconds = benchmark_report.total_duration.as_secs_f64();
    let requests_per_second = benchmark_report.throughput_rps();
    format!(
        "=== Floodgate Benchmark: {} ===\nRequests: {} total ({} ok, {} err)\nDuration: {:.2}s ({:.1} req/s)\nLatencies (ms):     p50      p90      p95      p99\n{}\n{}\n{}",
        benchmark_report.protocol, benchmark_report.total_requests, benchmark_report.successful_requests, benchmark_report.failed_requests,
        duration_seconds, requests_per_second,
        format_percentile_row("Queueing:", &benchmark_report.queue_percentiles),
        format_percentile_row("Service:", &benchmark_report.service_percentiles),
        format_percentile_row("Response:", &benchmark_report.percentiles),
    )
}

fn sample_at_percentile(sorted_samples: &[Duration], percentile: f64) -> Duration {
    let rank = ((percentile / 100.0) * sorted_samples.len() as f64).ceil() as usize;
    let target_index = rank.saturating_sub(1).min(sorted_samples.len() - 1);
    sorted_samples[target_index]
}

impl PercentileStats {
    pub fn compute(latencies: &[Duration]) -> Self {
        if latencies.is_empty() {
            return Self { p50_ms: 0.0, p90_ms: 0.0, p95_ms: 0.0, p99_ms: 0.0 };
        }
        let mut sorted_latencies = latencies.to_vec();
        sorted_latencies.sort_unstable();
        Self {
            p50_ms: sample_at_percentile(&sorted_latencies, 50.0).as_secs_f64() * 1000.0,
            p90_ms: sample_at_percentile(&sorted_latencies, 90.0).as_secs_f64() * 1000.0,
            p95_ms: sample_at_percentile(&sorted_latencies, 95.0).as_secs_f64() * 1000.0,
            p99_ms: sample_at_percentile(&sorted_latencies, 99.0).as_secs_f64() * 1000.0,
        }
    }
}

fn compute_phase_stats(
    request_samples: &[RequestSample],
    extract_duration: impl Fn(&RequestSample) -> Duration,
) -> PercentileStats {
    let phase_durations: Vec<Duration> = request_samples.iter().map(extract_duration).collect();
    PercentileStats::compute(&phase_durations)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_percentiles() {
        let samples: Vec<Duration> = (1..=100).map(Duration::from_millis).collect();
        let stats = PercentileStats::compute(&samples);
        assert_eq!(stats.p50_ms, 50.0);
        assert_eq!(stats.p90_ms, 90.0);
        assert_eq!(stats.p95_ms, 95.0);
        assert_eq!(stats.p99_ms, 99.0);
    }

    #[test]
    fn test_empty_samples_return_zeros() {
        let stats = PercentileStats::compute(&[]);
        assert_eq!(stats.p50_ms, 0.0);
        assert_eq!(stats.p90_ms, 0.0);
        assert_eq!(stats.p95_ms, 0.0);
        assert_eq!(stats.p99_ms, 0.0);
    }

    #[test]
    fn test_single_sample() {
        let stats = PercentileStats::compute(&[Duration::from_millis(42)]);
        assert_eq!(stats.p50_ms, 42.0);
        assert_eq!(stats.p90_ms, 42.0);
        assert_eq!(stats.p95_ms, 42.0);
        assert_eq!(stats.p99_ms, 42.0);
    }

    #[test]
    fn test_render_ascii_table() {
        let benchmark_report = BenchmarkReport {
            protocol: "REST".to_string(),
            total_requests: 100,
            successful_requests: 100,
            failed_requests: 0,
            total_duration: Duration::from_secs(2),
            queue_percentiles: PercentileStats { p50_ms: 1.0, p90_ms: 2.0, p95_ms: 3.0, p99_ms: 5.0 },
            service_percentiles: PercentileStats { p50_ms: 14.0, p90_ms: 23.0, p95_ms: 27.0, p99_ms: 40.0 },
            percentiles: PercentileStats { p50_ms: 15.0, p90_ms: 25.0, p95_ms: 30.0, p99_ms: 45.0 },
        };
        let rendered_table = render_ascii_table(&benchmark_report);
        assert!(rendered_table.contains("REST"));
        assert!(rendered_table.contains("Queueing:         1.00"));
        assert!(rendered_table.contains("Service:         14.00"));
        assert!(rendered_table.contains("Response:        15.00"));
    }

    #[test]
    fn test_slo_breach_detection() {
        let report = BenchmarkReport {
            protocol: "REST".to_string(),
            total_requests: 100,
            successful_requests: 98,
            failed_requests: 2,
            total_duration: Duration::from_secs(1),
            queue_percentiles: PercentileStats::default(),
            service_percentiles: PercentileStats::default(),
            percentiles: PercentileStats { p50_ms: 5.0, p90_ms: 10.0, p95_ms: 20.0, p99_ms: 55.0 },
        };
        let passing_criteria = SloCriteria { max_p99_ms: 60.0, max_failed_requests: 5, min_rps: 50.0 };
        assert!(report.check_slo(&passing_criteria).is_ok());

        let latency_breach = SloCriteria { max_p99_ms: 50.0, max_failed_requests: 5, min_rps: 50.0 };
        assert_eq!(report.check_slo(&latency_breach).unwrap_err().reason, "p99 55.00ms exceeded threshold 50.00ms");

        let error_breach = SloCriteria { max_p99_ms: 60.0, max_failed_requests: 0, min_rps: 50.0 };
        assert_eq!(report.check_slo(&error_breach).unwrap_err().reason, "2 failed requests exceeded threshold 0");

        let rps_breach = SloCriteria { max_p99_ms: 60.0, max_failed_requests: 5, min_rps: 200.0 };
        assert_eq!(report.check_slo(&rps_breach).unwrap_err().reason, "throughput 100.00 req/s below floor 200.00 req/s");
    }

    #[test]
    fn test_benchmark_report_to_json() {
        let report = BenchmarkReport {
            protocol: "REST".to_string(),
            total_requests: 10,
            successful_requests: 10,
            failed_requests: 0,
            total_duration: Duration::from_secs(1),
            queue_percentiles: PercentileStats::default(),
            service_percentiles: PercentileStats::default(),
            percentiles: PercentileStats { p50_ms: 5.0, p90_ms: 10.0, p95_ms: 15.0, p99_ms: 20.0 },
        };
        let json = report.to_json().unwrap();
        assert!(json.contains("\"protocol\":\"REST\""));
    }

    #[test]
    fn test_three_phase_request_samples() {
        let request_samples = [RequestSample {
            request_succeeded: true,
            queueing_delay: Duration::from_millis(10),
            service_time: Duration::from_millis(20),
        }];
        assert_eq!(request_samples[0].response_time(), Duration::from_millis(30));
        let benchmark_report = BenchmarkReport::from_request_samples("gRPC", 1, Duration::from_secs(1), &request_samples);
        assert_eq!(
            (benchmark_report.queue_percentiles.p50_ms, benchmark_report.service_percentiles.p50_ms, benchmark_report.percentiles.p50_ms),
            (10.0, 20.0, 30.0)
        );
    }
}
