use crate::stats::RequestSample;
use std::fmt;
use tokio::task::JoinHandle;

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

pub async fn join_dispatcher_samples(
    dispatcher_handles: Vec<JoinHandle<Vec<RequestSample>>>,
    total_requests: usize,
) -> Result<Vec<RequestSample>, BenchmarkError> {
    let mut merged_samples = Vec::with_capacity(total_requests);
    for dispatcher_handle in dispatcher_handles {
        let mut dispatcher_samples = dispatcher_handle.await.map_err(map_join_error)?;
        merged_samples.append(&mut dispatcher_samples);
    }
    Ok(merged_samples)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn test_join_dispatcher_samples_reports_panic() {
        let crashing_task = tokio::spawn(async { panic!("boom") });

        let join_outcome = join_dispatcher_samples(vec![crashing_task], 1).await;

        let Err(BenchmarkError::DispatcherPanicked(_)) = join_outcome else {
            panic!("expected DispatcherPanicked, got {join_outcome:?}");
        };
    }

    #[tokio::test]
    async fn test_join_dispatcher_samples_reports_cancellation() {
        let sleeping_task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Vec::new()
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
}
