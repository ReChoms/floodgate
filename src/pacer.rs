use crate::stats::RequestSample;
use std::time::Duration;
use tokio::time::Instant;

/// Computes the global arrival deadline for `request_index` from a shared `epoch`.
pub fn scheduled_deadline(epoch: Instant, request_index: usize, requests_per_second: u32) -> Instant {
    let offset_seconds = request_index as f64 / f64::from(requests_per_second.max(1));
    epoch + Duration::from_secs_f64(offset_seconds)
}

/// Waits until `request_index`'s global arrival slot and returns the scheduled start time.
pub async fn await_scheduled_turn(
    epoch: Instant,
    request_index: usize,
    target_requests_per_second: Option<u32>,
) -> Instant {
    let Some(requests_per_second) = target_requests_per_second.filter(|&value| value > 0) else {
        return Instant::now();
    };
    let deadline = scheduled_deadline(epoch, request_index, requests_per_second);
    tokio::time::sleep_until(deadline).await;
    deadline
}

/// Splits a completed request's timestamps into queueing delay and service time.
pub fn build_request_sample(
    request_succeeded: bool,
    scheduled_start: Instant,
    dispatch_start: Instant,
    completion_time: Instant,
) -> RequestSample {
    RequestSample {
        request_succeeded,
        queueing_delay: dispatch_start.saturating_duration_since(scheduled_start),
        service_time: completion_time.saturating_duration_since(dispatch_start),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scheduled_deadline_spacing() {
        let epoch = Instant::now();
        assert_eq!(scheduled_deadline(epoch, 0, 20), epoch);
        assert_eq!(scheduled_deadline(epoch, 1, 20), epoch + Duration::from_millis(50));
        assert_eq!(scheduled_deadline(epoch, 3, 20), epoch + Duration::from_millis(150));
    }

    #[test]
    fn test_build_request_sample_splits_queue_and_service() {
        let scheduled_start = Instant::now();
        let dispatch_start = scheduled_start + Duration::from_millis(25);
        let completion_time = dispatch_start + Duration::from_millis(15);
        let normal_sample = build_request_sample(true, scheduled_start, dispatch_start, completion_time);
        assert_eq!(normal_sample.queueing_delay, Duration::from_millis(25));
        assert_eq!(normal_sample.service_time, Duration::from_millis(15));
        assert_eq!(normal_sample.response_time(), Duration::from_millis(40));

        let early_dispatch = Instant::now();
        let later_schedule = early_dispatch + Duration::from_millis(5);
        let completion_after_early = early_dispatch + Duration::from_millis(12);
        let clamped_sample = build_request_sample(false, later_schedule, early_dispatch, completion_after_early);
        assert!(!clamped_sample.request_succeeded);
        assert_eq!(clamped_sample.queueing_delay, Duration::ZERO);
        assert_eq!(clamped_sample.service_time, Duration::from_millis(12));
    }
}
