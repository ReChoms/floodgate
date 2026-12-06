use crate::runner::{BenchmarkError, BenchmarkExecution};
use serde::Serialize;
use std::fmt::Write as _;
use std::future::Future;

#[derive(Debug, Clone)]
pub struct KneeDetectionConfig {
    pub start_rps: u32,
    pub step_rps: u32,
    pub max_rps: u32,
    pub requests_per_step: usize,
    pub p99_spike_multiplier: f64,
    pub min_delivery_ratio: f64,
}

impl Default for KneeDetectionConfig {
    fn default() -> Self {
        Self {
            start_rps: 100,
            step_rps: 100,
            max_rps: 2_000,
            requests_per_step: 200,
            p99_spike_multiplier: 4.0,
            min_delivery_ratio: 0.90,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct KneeStepResult {
    pub target_rps: u32,
    pub achieved_rps: f64,
    pub successful_requests: usize,
    pub failed_requests: usize,
    pub mean_service_ms: f64,
    pub queue_p99_ms: f64,
    pub service_p50_ms: f64,
    pub response_p99_ms: f64,
    pub littles_law_concurrency: f64,
    pub saturated: bool,
    pub saturation_reason: Option<String>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct KneeReport {
    pub protocol: String,
    pub steps: Vec<KneeStepResult>,
    pub knee_rps: Option<u32>,
    pub peak_sustainable_rps: f64,
    pub recommended_concurrency: usize,
    pub saturation_trigger_rps: Option<u32>,
}

impl KneeReport {
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

fn validate_knee_config(config: &KneeDetectionConfig) -> Result<(), BenchmarkError> {
    if config.start_rps == 0 || config.step_rps == 0 || config.max_rps < config.start_rps {
        return Err(BenchmarkError::InvalidConfig(
            "start_rps and step_rps must be >= 1 and max_rps >= start_rps".to_string(),
        ));
    }
    if config.requests_per_step == 0 {
        return Err(BenchmarkError::InvalidConfig(
            "requests_per_step must be at least 1".to_string(),
        ));
    }
    if !(0.1..=1.0).contains(&config.min_delivery_ratio) {
        return Err(BenchmarkError::InvalidConfig(
            "min_delivery_ratio must be in [0.1, 1.0]".to_string(),
        ));
    }
    Ok(())
}

fn compute_mean_service_ms(execution: &BenchmarkExecution) -> f64 {
    if execution.samples.is_empty() {
        return 0.0;
    }
    let total_ms: f64 = execution
        .samples
        .iter()
        .map(|entry| entry.sample.service_time.as_secs_f64() * 1000.0)
        .sum();
    total_ms / execution.samples.len() as f64
}

fn evaluate_step(
    target_rps: u32,
    execution: &BenchmarkExecution,
    baseline_p99_ms: f64,
    config: &KneeDetectionConfig,
) -> KneeStepResult {
    let achieved_rps = execution.report.throughput_rps();
    let mean_service_ms = compute_mean_service_ms(execution);
    let littles_law_concurrency = achieved_rps * (mean_service_ms / 1000.0);
    let response_p99_ms = execution.report.percentiles.p99_ms;

    let saturation_reason = if execution.report.failed_requests > 0 {
        Some(format!(
            "{} failed requests",
            execution.report.failed_requests
        ))
    } else if achieved_rps < f64::from(target_rps) * config.min_delivery_ratio {
        Some(format!(
            "achieved {:.1} req/s < {:.0}% of target {}",
            achieved_rps,
            config.min_delivery_ratio * 100.0,
            target_rps
        ))
    } else if response_p99_ms > baseline_p99_ms.max(1.0) * config.p99_spike_multiplier {
        Some(format!(
            "p99 {:.2}ms exceeded {:.1}x baseline {:.2}ms",
            response_p99_ms, config.p99_spike_multiplier, baseline_p99_ms
        ))
    } else {
        None
    };

    KneeStepResult {
        target_rps,
        achieved_rps,
        successful_requests: execution.report.successful_requests,
        failed_requests: execution.report.failed_requests,
        mean_service_ms,
        queue_p99_ms: execution.report.queue_percentiles.p99_ms,
        service_p50_ms: execution.report.service_percentiles.p50_ms,
        response_p99_ms,
        littles_law_concurrency,
        saturated: saturation_reason.is_some(),
        saturation_reason,
    }
}

/// Steps arrival rate upward until saturation is detected and calculates Little's Law concurrency.
pub async fn run_knee_sweep<StepFn, StepFut>(
    protocol: &str,
    config: &KneeDetectionConfig,
    mut run_step: StepFn,
) -> Result<KneeReport, BenchmarkError>
where
    StepFn: FnMut(u32, usize) -> StepFut,
    StepFut: Future<Output = Result<BenchmarkExecution, BenchmarkError>>,
{
    validate_knee_config(config)?;

    let mut steps = Vec::new();
    let mut baseline_p99_ms: Option<f64> = None;
    let mut last_healthy: Option<KneeStepResult> = None;
    let mut saturation_trigger_rps = None;

    let mut current_rps = config.start_rps;
    while current_rps <= config.max_rps {
        let execution = run_step(current_rps, config.requests_per_step).await?;
        let base_p99 = *baseline_p99_ms.get_or_insert(execution.report.percentiles.p99_ms);
        let step_result = evaluate_step(current_rps, &execution, base_p99, config);
        let is_saturated = step_result.saturated;
        if !is_saturated {
            last_healthy = Some(step_result.clone());
        } else {
            saturation_trigger_rps = Some(current_rps);
        }
        steps.push(step_result);
        if is_saturated {
            break;
        }
        match current_rps.checked_add(config.step_rps) {
            Some(next_rps) => current_rps = next_rps,
            None => break,
        }
    }

    let (knee_rps, peak_sustainable_rps, recommended_concurrency) = match last_healthy {
        Some(healthy) => (
            Some(healthy.target_rps),
            healthy.achieved_rps,
            healthy.littles_law_concurrency.ceil().max(1.0) as usize,
        ),
        None => {
            let first_l = steps
                .first()
                .map(|s| s.littles_law_concurrency.ceil().max(1.0) as usize)
                .unwrap_or(1);
            (None, 0.0, first_l)
        }
    };

    Ok(KneeReport {
        protocol: protocol.to_string(),
        steps,
        knee_rps,
        peak_sustainable_rps,
        recommended_concurrency,
        saturation_trigger_rps,
    })
}

/// Renders an ASCII table summarizing the stepped knee-detection sweep and Little's Law limit.
pub fn render_knee_table(report: &KneeReport) -> String {
    let mut out = format!(
        "=== Floodgate Automated Knee Detection: {} ===\n  Target   Achieved    Ok/Err   Svc p50   Q p99   Resp p99   Little L   Status\n",
        report.protocol
    );
    for step in &report.steps {
        let status = match &step.saturation_reason {
            Some(reason) => format!("KNEE ({reason})"),
            None => "OK".to_string(),
        };
        let _ = writeln!(
            out,
            "  {:>6}   {:>8.1}   {:>3}/{:<3}   {:>7.2}   {:>5.2}   {:>8.2}   {:>8.2}   {}",
            step.target_rps,
            step.achieved_rps,
            step.successful_requests,
            step.failed_requests,
            step.service_p50_ms,
            step.queue_p99_ms,
            step.response_p99_ms,
            step.littles_law_concurrency,
            status
        );
    }
    let knee_label = report
        .knee_rps
        .map_or_else(|| "none (saturated at start)".to_string(), |r| format!("{r} req/s"));
    let _ = write!(
        out,
        "Sustainable Peak: {} ({:.1} req/s) | Recommended Concurrency (L = lambda * W): {}",
        knee_label, report.peak_sustainable_rps, report.recommended_concurrency
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::{BenchmarkReport, RequestSample, TraceSample};
    use std::time::Duration;

    fn mock_execution(rps: u32, count: usize, service_ms: u64, queue_ms: u64, fail_count: usize) -> BenchmarkExecution {
        let duration = Duration::from_secs_f64(count as f64 / f64::from(rps));
        let samples: Vec<TraceSample> = (0..count)
            .map(|idx| TraceSample {
                request_index: idx,
                offset_from_epoch: Duration::from_millis(idx as u64),
                sample: RequestSample {
                    request_succeeded: idx >= fail_count,
                    queueing_delay: Duration::from_millis(queue_ms),
                    service_time: Duration::from_millis(service_ms),
                },
            })
            .collect();
        let req_samples: Vec<RequestSample> = samples.iter().map(|s| s.sample).collect();
        let report = BenchmarkReport::from_request_samples("HTTP/1.1", count, duration, &req_samples);
        BenchmarkExecution { report, samples }
    }

    #[tokio::test]
    async fn test_run_knee_sweep_detects_latency_spike_and_computes_littles_law() {
        let config = KneeDetectionConfig {
            start_rps: 100,
            step_rps: 100,
            max_rps: 500,
            requests_per_step: 100,
            p99_spike_multiplier: 3.0,
            min_delivery_ratio: 0.90,
        };
        let report = run_knee_sweep("HTTP/1.1", &config, |rps, count| async move {
            if rps <= 200 {
                Ok(mock_execution(rps, count, 10, 1, 0))
            } else {
                // Latency jumps from 11ms to 60ms at 300 req/s
                Ok(mock_execution(rps, count, 20, 40, 0))
            }
        })
        .await
        .unwrap();

        assert_eq!(report.knee_rps, Some(200));
        assert_eq!(report.saturation_trigger_rps, Some(300));
        assert_eq!(report.steps.len(), 3);
        assert!(!report.steps[1].saturated);
        assert!(report.steps[2].saturated);
        // At 200 req/s and 10ms mean service time, Little's Law L = 200 * 0.010 = 2.0
        assert_eq!(report.recommended_concurrency, 2);
        let rendered = render_knee_table(&report);
        assert!(rendered.contains("Sustainable Peak: 200 req/s"));
    }

    #[tokio::test]
    async fn test_run_knee_sweep_rejects_invalid_config() {
        let bad = KneeDetectionConfig {
            start_rps: 200,
            step_rps: 50,
            max_rps: 100,
            ..KneeDetectionConfig::default()
        };
        let err = run_knee_sweep("HTTP/1.1", &bad, |_rps, _n| async { unreachable!() })
            .await
            .unwrap_err();
        assert!(matches!(err, BenchmarkError::InvalidConfig(_)));
    }
}
