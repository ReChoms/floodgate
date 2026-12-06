use crate::pacer::{await_scheduled_turn, build_request_sample};
use crate::stats::{BenchmarkReport, RequestSample, TraceSample};
use std::fmt;
use std::future::Future;
use std::sync::{atomic::{AtomicUsize, Ordering}, Arc};
use tokio::task::JoinHandle;
use tokio::time::Instant;

#[derive(Debug, PartialEq, Eq)]
pub enum BenchmarkError {
    InvalidConfig(String),
    TransportSetup(String),
    DispatcherPanicked(String),
    DispatcherCancelled,
}

impl fmt::Display for BenchmarkError {
    fn fmt(&self, display_formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(config_reason) => write!(display_formatter, "invalid configuration: {config_reason}"),
            Self::TransportSetup(setup_reason) => write!(display_formatter, "transport setup failed: {setup_reason}"),
            Self::DispatcherPanicked(panic_reason) => write!(display_formatter, "dispatcher task panicked: {panic_reason}"),
            Self::DispatcherCancelled => write!(display_formatter, "dispatcher task was cancelled"),
        }
    }
}

impl std::error::Error for BenchmarkError {}

fn map_join_error(join_error: tokio::task::JoinError) -> BenchmarkError {
    if join_error.is_cancelled() {
        return BenchmarkError::DispatcherCancelled;
    }
    BenchmarkError::DispatcherPanicked(join_error.to_string())
}

pub async fn join_dispatcher_samples<T: Send + 'static>(
    dispatcher_handles: Vec<JoinHandle<Vec<T>>>,
    total_requests: usize,
) -> Result<Vec<T>, BenchmarkError> {
    let mut merged_samples = Vec::with_capacity(total_requests);
    for dispatcher_handle in dispatcher_handles {
        let mut dispatcher_samples = dispatcher_handle.await.map_err(map_join_error)?;
        merged_samples.append(&mut dispatcher_samples);
    }
    Ok(merged_samples)
}

#[derive(Debug, PartialEq)]
pub struct BenchmarkExecution {
    pub report: BenchmarkReport,
    pub samples: Vec<TraceSample>,
}

pub struct DispatchSchedule {
    pub protocol: &'static str,
    pub total_requests: usize,
    pub target_requests_per_second: Option<u32>,
}

pub trait RequestClient: Send + 'static {
    fn send_request(&mut self, request_index: usize) -> impl Future<Output = bool> + Send;
}

struct ScheduledTurn {
    request_index: usize,
    scheduled_start: Instant,
}

#[derive(Clone)]
struct ArrivalSchedule {
    benchmark_epoch: Instant,
    total_requests: usize,
    target_requests_per_second: Option<u32>,
    next_request_index: Arc<AtomicUsize>,
}

impl ArrivalSchedule {
    fn new(
        benchmark_epoch: Instant,
        total_requests: usize,
        target_requests_per_second: Option<u32>,
    ) -> Self {
        Self {
            benchmark_epoch,
            total_requests,
            target_requests_per_second,
            next_request_index: Arc::new(AtomicUsize::new(0)),
        }
    }

    async fn await_next_turn(&self) -> Option<ScheduledTurn> {
        let request_index = self.next_request_index.fetch_add(1, Ordering::Relaxed);
        if request_index >= self.total_requests {
            return None;
        }
        let scheduled_start = await_scheduled_turn(
            self.benchmark_epoch,
            request_index,
            self.target_requests_per_second,
        )
        .await;
        Some(ScheduledTurn {
            request_index,
            scheduled_start,
        })
    }
}

async fn dispatch_requests<Client: RequestClient>(
    mut request_client: Client,
    arrival_schedule: ArrivalSchedule,
) -> Vec<TraceSample> {
    let mut trace_samples = Vec::new();
    while let Some(scheduled_turn) = arrival_schedule.await_next_turn().await {
        let dispatch_start = Instant::now();
        let request_succeeded = request_client.send_request(scheduled_turn.request_index).await;
        let completion_time = Instant::now();
        trace_samples.push(TraceSample {
            request_index: scheduled_turn.request_index,
            offset_from_epoch: completion_time.saturating_duration_since(arrival_schedule.benchmark_epoch),
            sample: build_request_sample(
                request_succeeded,
                scheduled_turn.scheduled_start,
                dispatch_start,
                completion_time,
            ),
        });
    }
    trace_samples
}

fn spawn_dispatchers<Client: RequestClient>(
    request_clients: Vec<Client>,
    arrival_schedule: ArrivalSchedule,
) -> Vec<JoinHandle<Vec<TraceSample>>> {
    request_clients
        .into_iter()
        .map(|request_client| tokio::spawn(dispatch_requests(request_client, arrival_schedule.clone())))
        .collect()
}

pub async fn run_open_loop_benchmark_with_samples<Client: RequestClient>(
    dispatch_schedule: DispatchSchedule,
    request_clients: Vec<Client>,
) -> Result<BenchmarkExecution, BenchmarkError> {
    if request_clients.is_empty() {
        return Err(BenchmarkError::InvalidConfig(
            "at least one request client is required".to_string(),
        ));
    }
    let benchmark_epoch = Instant::now();
    let arrival_schedule = ArrivalSchedule::new(
        benchmark_epoch,
        dispatch_schedule.total_requests,
        dispatch_schedule.target_requests_per_second,
    );
    let dispatcher_handles = spawn_dispatchers(request_clients, arrival_schedule);
    let trace_samples = join_dispatcher_samples(
        dispatcher_handles,
        dispatch_schedule.total_requests,
    )
    .await?;
    let request_samples: Vec<RequestSample> = trace_samples.iter().map(|entry| entry.sample).collect();
    let report = BenchmarkReport::from_request_samples(
        dispatch_schedule.protocol,
        dispatch_schedule.total_requests,
        benchmark_epoch.elapsed(),
        &request_samples,
    );
    Ok(BenchmarkExecution {
        report,
        samples: trace_samples,
    })
}

pub async fn run_open_loop_benchmark<Client: RequestClient>(
    dispatch_schedule: DispatchSchedule,
    request_clients: Vec<Client>,
) -> Result<BenchmarkReport, BenchmarkError> {
    run_open_loop_benchmark_with_samples(dispatch_schedule, request_clients)
        .await
        .map(|execution| execution.report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn test_join_dispatcher_samples_reports_panic() {
        let crashing_task: JoinHandle<Vec<RequestSample>> = tokio::spawn(async { panic!("boom") });

        let join_outcome = join_dispatcher_samples(vec![crashing_task], 1).await;

        let Err(BenchmarkError::DispatcherPanicked(_)) = join_outcome else {
            panic!("expected DispatcherPanicked, got {join_outcome:?}");
        };
    }

    #[tokio::test]
    async fn test_join_dispatcher_samples_reports_cancellation() {
        let sleeping_task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Vec::<RequestSample>::new()
        });
        sleeping_task.abort();

        let join_outcome = join_dispatcher_samples(vec![sleeping_task], 1).await;

        assert_eq!(join_outcome, Err(BenchmarkError::DispatcherCancelled));
    }

    #[tokio::test]
    async fn test_join_dispatcher_samples_merges_samples() -> Result<(), BenchmarkError> {
        let first_sample = RequestSample { request_succeeded: true, queueing_delay: Duration::from_millis(5), service_time: Duration::from_millis(10) };
        let second_sample = RequestSample { request_succeeded: false, queueing_delay: Duration::from_millis(2), service_time: Duration::from_millis(8) };
        let first_task = tokio::spawn(async move { vec![first_sample] });
        let second_task = tokio::spawn(async move { vec![second_sample] });

        let merged_samples = join_dispatcher_samples(vec![first_task, second_task], 2).await?;

        assert_eq!(merged_samples, vec![first_sample, second_sample]);
        Ok(())
    }

    struct FakeRequestClient {
        first_request_delay: Duration,
    }

    impl RequestClient for FakeRequestClient {
        async fn send_request(&mut self, request_index: usize) -> bool {
            if request_index == 0 && !self.first_request_delay.is_zero() {
                tokio::time::sleep(self.first_request_delay).await;
            }
            true
        }
    }

    #[tokio::test]
    async fn test_run_open_loop_benchmark_rejects_empty_clients() {
        let dispatch_schedule = DispatchSchedule {
            protocol: "Fake",
            total_requests: 1,
            target_requests_per_second: None,
        };
        let benchmark_outcome = run_open_loop_benchmark::<FakeRequestClient>(dispatch_schedule, Vec::new()).await;
        let Err(BenchmarkError::InvalidConfig(_)) = benchmark_outcome else {
            panic!("expected InvalidConfig, got {benchmark_outcome:?}");
        };
    }

    #[tokio::test]
    async fn test_run_open_loop_benchmark_splits_queue_and_service() -> Result<(), BenchmarkError> {
        let dispatch_schedule = DispatchSchedule {
            protocol: "Fake",
            total_requests: 3,
            target_requests_per_second: Some(20),
        };
        let fake_clients = vec![FakeRequestClient {
            first_request_delay: Duration::from_millis(150),
        }];
        let benchmark_report = run_open_loop_benchmark(dispatch_schedule, fake_clients).await?;
        assert_eq!(benchmark_report.successful_requests, 3);
        assert!(
            benchmark_report.queue_percentiles.p50_ms >= 40.0,
            "expected queue p50 >= 40ms, got {}",
            benchmark_report.queue_percentiles.p50_ms
        );
        assert!(
            benchmark_report.service_percentiles.p50_ms < 25.0,
            "expected service p50 < 25ms, got {}",
            benchmark_report.service_percentiles.p50_ms
        );
        assert!(
            benchmark_report.service_percentiles.p99_ms >= 140.0,
            "expected service p99 >= 140ms, got {}",
            benchmark_report.service_percentiles.p99_ms
        );
        Ok(())
    }
}
