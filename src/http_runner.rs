use crate::runner::{
    run_open_loop_benchmark_with_samples, BenchmarkError, BenchmarkExecution, DispatchSchedule,
    RequestClient,
};
use crate::stats::BenchmarkReport;

#[derive(Debug, Clone)]
pub struct HttpBenchmarkConfig {
    pub url: String,
    pub method: String,
    pub body: Option<String>,
    pub total_requests: usize,
    pub concurrency: usize,
    pub target_rps: Option<u32>,
}

struct HttpRequestClient {
    client: reqwest::Client,
    url: String,
    method: String,
    body: Option<String>,
}

impl RequestClient for HttpRequestClient {
    async fn send_request(&mut self, _request_index: usize) -> bool {
        let request_builder = build_request(
            &self.client,
            &self.url,
            &self.method,
            self.body.as_deref(),
        );
        request_builder
            .send()
            .await
            .map_or(false, |http_response| http_response.status().is_success())
    }
}

fn build_request(
    client: &reqwest::Client,
    url: &str,
    method: &str,
    body: Option<&str>,
) -> reqwest::RequestBuilder {
    let builder = match method {
        "POST" => client.post(url),
        _ => client.get(url),
    };
    match body {
        Some(payload) => builder.header("Content-Type", "application/json").body(payload.to_string()),
        None => builder,
    }
}

fn build_http_clients(benchmark_settings: &HttpBenchmarkConfig) -> Vec<HttpRequestClient> {
    let shared_client = reqwest::Client::new();
    (0..benchmark_settings.concurrency)
        .map(|_| HttpRequestClient {
            client: shared_client.clone(),
            url: benchmark_settings.url.clone(),
            method: benchmark_settings.method.clone(),
            body: benchmark_settings.body.clone(),
        })
        .collect()
}

pub async fn run_http_benchmark_with_samples(
    benchmark_settings: &HttpBenchmarkConfig,
) -> Result<BenchmarkExecution, BenchmarkError> {
    let dispatch_schedule = DispatchSchedule {
        protocol: "HTTP/1.1",
        total_requests: benchmark_settings.total_requests,
        target_requests_per_second: benchmark_settings.target_rps,
    };
    let http_clients = build_http_clients(benchmark_settings);
    run_open_loop_benchmark_with_samples(dispatch_schedule, http_clients).await
}

pub async fn run_http_benchmark(
    benchmark_settings: &HttpBenchmarkConfig,
) -> Result<BenchmarkReport, BenchmarkError> {
    run_http_benchmark_with_samples(benchmark_settings)
        .await
        .map(|execution| execution.report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn test_http_runner_mixed_responses_and_latencies() -> Result<(), BenchmarkError> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for i in 0..5 {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 512];
                    let _ = socket.read(&mut buf).await;
                    let status = if i < 3 { "200 OK" } else { "500 Internal Server Error" };
                    let response = format!("HTTP/1.1 {}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK", status);
                    let _ = socket.write_all(response.as_bytes()).await;
                }
            }
        });
        let config = HttpBenchmarkConfig {
            url: format!("http://{}", addr),
            method: "POST".to_string(),
            body: Some(r#"{"query":"test"}"#.to_string()),
            total_requests: 5,
            concurrency: 2,
            target_rps: None,
        };
        let report = run_http_benchmark(&config).await?;
        assert_eq!(report.successful_requests, 3);
        assert_eq!(report.failed_requests, 2);
        assert!(report.percentiles.p50_ms > 0.0);
        Ok(())
    }

    #[tokio::test]
    async fn test_http_runner_rate_pacing() -> Result<(), BenchmarkError> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for _ in 0..4 {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 512];
                    let _ = socket.read(&mut buf).await;
                    let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK").await;
                }
            }
        });
        let config = HttpBenchmarkConfig {
            url: format!("http://{}", addr),
            method: "GET".to_string(),
            body: None,
            total_requests: 4,
            concurrency: 1,
            target_rps: Some(20),
        };
        let report = run_http_benchmark(&config).await?;
        assert_eq!(report.successful_requests, 4);
        assert!(report.total_duration >= Duration::from_millis(120));
        Ok(())
    }

    async fn spawn_http_mock(count: usize, first_delay: Duration) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for i in 0..count {
                if let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = [0u8; 512];
                    let _ = socket.read(&mut buf).await;
                    if i == 0 && !first_delay.is_zero() {
                        tokio::time::sleep(first_delay).await;
                    }
                    let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK").await;
                }
            }
        });
        addr
    }

    #[tokio::test]
    async fn test_http_runner_coordinated_omission() -> Result<(), BenchmarkError> {
        let addr = spawn_http_mock(3, Duration::from_millis(150)).await;
        let config = HttpBenchmarkConfig {
            url: format!("http://{addr}"),
            method: "GET".to_string(),
            body: None,
            total_requests: 3,
            concurrency: 1,
            target_rps: Some(20),
        };
        let report = run_http_benchmark(&config).await?;
        assert_eq!(report.successful_requests, 3);
        assert!(
            report.percentiles.p50_ms >= 50.0,
            "expected p50 >= 50ms, got {}",
            report.percentiles.p50_ms
        );
        assert!(report.queue_percentiles.p50_ms >= 40.0, "expected queue p50 >= 40ms, got {}", report.queue_percentiles.p50_ms);
        assert!(report.queue_percentiles.p99_ms >= 90.0, "expected queue p99 >= 90ms, got {}", report.queue_percentiles.p99_ms);
        assert!(report.service_percentiles.p50_ms < 25.0, "expected service p50 < 25ms, got {}", report.service_percentiles.p50_ms);
        assert!(report.service_percentiles.p99_ms >= 140.0, "expected service p99 >= 140ms, got {}", report.service_percentiles.p99_ms);
        Ok(())
    }

    #[tokio::test]
    async fn test_http_runner_uniform_pacing_across_workers() -> Result<(), BenchmarkError> {
        let addr = spawn_http_mock(4, Duration::ZERO).await;
        let config = HttpBenchmarkConfig {
            url: format!("http://{addr}"),
            method: "GET".to_string(),
            body: None,
            total_requests: 4,
            concurrency: 4,
            target_rps: Some(20),
        };
        let report = run_http_benchmark(&config).await?;
        assert_eq!(report.successful_requests, 4);
        assert!(
            report.total_duration >= Duration::from_millis(130),
            "expected >= 130ms, got {:?}",
            report.total_duration
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_http_runner_rejects_zero_concurrency() {
        let config = HttpBenchmarkConfig {
            url: "http://127.0.0.1:1".to_string(),
            method: "GET".to_string(),
            body: None,
            total_requests: 1,
            concurrency: 0,
            target_rps: None,
        };
        let benchmark_outcome = run_http_benchmark(&config).await;
        let Err(BenchmarkError::InvalidConfig(_)) = benchmark_outcome else {
            panic!("expected InvalidConfig, got {benchmark_outcome:?}");
        };
    }
}
