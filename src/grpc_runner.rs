use crate::grpc_codec::RawBytesCodec;
use crate::runner::{
    run_open_loop_benchmark_with_samples, BenchmarkError, BenchmarkExecution, DispatchSchedule,
    RequestClient,
};
use crate::stats::BenchmarkReport;
use bytes::Bytes;
use http::uri::PathAndQuery;
use std::sync::Arc;
use tonic::transport::{Channel, Endpoint};

#[derive(Debug, Clone)]
pub struct GrpcBenchmarkConfig {
    pub url: String,
    pub rpc_path: String,
    pub payloads: Vec<Bytes>,
    pub total_requests: usize,
    pub concurrency: usize,
    pub channels: usize,
    pub target_rps: Option<u32>,
}

fn validate_grpc_config(
    benchmark_settings: &GrpcBenchmarkConfig,
) -> Result<PathAndQuery, BenchmarkError> {
    if benchmark_settings.concurrency == 0 {
        return Err(BenchmarkError::InvalidConfig(
            "concurrency must be at least 1".to_string(),
        ));
    }
    if benchmark_settings.channels == 0 {
        return Err(BenchmarkError::InvalidConfig(
            "channels must be at least 1".to_string(),
        ));
    }
    if benchmark_settings.payloads.is_empty() {
        return Err(BenchmarkError::InvalidConfig(
            "at least one gRPC payload is required".to_string(),
        ));
    }
    benchmark_settings
        .rpc_path
        .parse()
        .map_err(|parse_error| {
            BenchmarkError::InvalidConfig(format!(
                "invalid rpc path '{}': {parse_error}",
                benchmark_settings.rpc_path
            ))
        })
}

async fn build_channel_pool(
    url: &str,
    channel_count: usize,
) -> Result<Vec<Channel>, BenchmarkError> {
    let endpoint = Endpoint::from_shared(url.to_owned())
        .map_err(|err| BenchmarkError::TransportSetup(err.to_string()))?;
    let mut channels = Vec::with_capacity(channel_count);
    for _ in 0..channel_count {
        let channel = endpoint
            .connect()
            .await
            .map_err(|err| BenchmarkError::TransportSetup(err.to_string()))?;
        channels.push(channel);
    }
    Ok(channels)
}

struct GrpcRequestClient {
    client: tonic::client::Grpc<Channel>,
    rpc_path: PathAndQuery,
    payloads: Arc<[Bytes]>,
}

impl RequestClient for GrpcRequestClient {
    async fn send_request(&mut self, request_index: usize) -> bool {
        let request_payload = self.payloads[request_index % self.payloads.len()].clone();
        let Ok(()) = self.client.ready().await else {
            return false;
        };
        self.client
            .unary(
                tonic::Request::new(request_payload),
                self.rpc_path.clone(),
                RawBytesCodec,
            )
            .await
            .is_ok()
    }
}

fn build_grpc_clients(
    channel_pool: &[Channel],
    rpc_path: &PathAndQuery,
    payloads: Arc<[Bytes]>,
    concurrency: usize,
) -> Vec<GrpcRequestClient> {
    (0..concurrency)
        .map(|worker_index| {
            let channel = channel_pool[worker_index % channel_pool.len()].clone();
            GrpcRequestClient {
                client: tonic::client::Grpc::new(channel),
                rpc_path: rpc_path.clone(),
                payloads: payloads.clone(),
            }
        })
        .collect()
}

pub async fn run_grpc_benchmark_with_samples(
    benchmark_settings: &GrpcBenchmarkConfig,
) -> Result<BenchmarkExecution, BenchmarkError> {
    let rpc_path = validate_grpc_config(benchmark_settings)?;
    let channel_pool =
        build_channel_pool(&benchmark_settings.url, benchmark_settings.channels).await?;
    let shared_payloads: Arc<[Bytes]> = Arc::from(benchmark_settings.payloads.clone());
    let grpc_clients = build_grpc_clients(
        &channel_pool,
        &rpc_path,
        shared_payloads,
        benchmark_settings.concurrency,
    );
    let dispatch_schedule = DispatchSchedule {
        protocol: "gRPC",
        total_requests: benchmark_settings.total_requests,
        target_requests_per_second: benchmark_settings.target_rps,
    };
    run_open_loop_benchmark_with_samples(dispatch_schedule, grpc_clients).await
}

pub async fn run_grpc_benchmark(
    benchmark_settings: &GrpcBenchmarkConfig,
) -> Result<BenchmarkReport, BenchmarkError> {
    run_grpc_benchmark_with_samples(benchmark_settings)
        .await
        .map(|execution| execution.report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use std::{
        convert::Infallible,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        task::{Context, Poll},
    };
    use tonic::body::BoxBody;
    use tonic::codegen::{BoxFuture, Service};
    use tonic::server::{Grpc, NamedService};
    use tonic::transport::{server::TcpIncoming, Server};
    use tonic::Status;

    type ResponseRule = Arc<dyn Fn(usize) -> (Duration, Result<(), Status>) + Send + Sync>;

    #[derive(Clone)]
    struct MockEchoService {
        seen_requests: Arc<AtomicUsize>,
        response_rule: ResponseRule,
    }

    impl NamedService for MockEchoService {
        const NAME: &'static str = "demo.Echo";
    }

    impl Service<tonic::Request<()>> for MockEchoService {
        type Response = tonic::Response<Bytes>;
        type Error = Status;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, _req: tonic::Request<()>) -> Self::Future {
            let request_index = self.seen_requests.fetch_add(1, Ordering::SeqCst);
            let (response_delay, response_status) = (self.response_rule)(request_index);
            Box::pin(async move {
                if !response_delay.is_zero() {
                    tokio::time::sleep(response_delay).await;
                }
                response_status.map(|()| tonic::Response::new(Bytes::new()))
            })
        }
    }

    impl Service<http::Request<BoxBody>> for MockEchoService {
        type Response = http::Response<BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Infallible>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, req: http::Request<BoxBody>) -> Self::Future {
            let svc = self.clone();
            Box::pin(async move { Ok(Grpc::new(RawBytesCodec).unary(svc, req).await) })
        }
    }

    async fn spawn_grpc_mock<RuleFn>(response_rule: RuleFn) -> (std::net::SocketAddr, Arc<AtomicUsize>)
    where
        RuleFn: Fn(usize) -> (Duration, Result<(), Status>) + Send + Sync + 'static,
    {
        let tcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_address = tcp_listener.local_addr().unwrap();
        let seen_requests = Arc::new(AtomicUsize::new(0));
        let mock_service = MockEchoService {
            seen_requests: seen_requests.clone(),
            response_rule: Arc::new(response_rule),
        };
        let incoming_stream = TcpIncoming::from_listener(tcp_listener, true, None).unwrap();
        tokio::spawn(Server::builder().add_service(mock_service).serve_with_incoming(incoming_stream));
        (server_address, seen_requests)
    }

    #[tokio::test]
    async fn test_grpc_runner_mixed_responses() -> Result<(), BenchmarkError> {
        let (server_address, seen_requests) = spawn_grpc_mock(|request_index| {
            let status = if request_index < 3 {
                Ok(())
            } else {
                Err(Status::internal("mock error"))
            };
            (Duration::ZERO, status)
        })
        .await;

        let config = GrpcBenchmarkConfig {
            url: format!("http://{server_address}"),
            rpc_path: "/demo.Echo/Say".to_string(),
            payloads: vec![Bytes::from_static(b"\x0a\x02hi"), Bytes::from_static(b"\x0a\x02yo")],
            total_requests: 5,
            concurrency: 2,
            channels: 1,
            target_rps: None,
        };
        let report = run_grpc_benchmark(&config).await?;
        assert_eq!(seen_requests.load(Ordering::SeqCst), 5);
        assert_eq!(report.protocol, "gRPC");
        assert_eq!(report.successful_requests, 3);
        assert_eq!(report.failed_requests, 2);
        assert!(report.percentiles.p50_ms > 0.0);
        Ok(())
    }

    #[tokio::test]
    async fn test_grpc_runner_uniform_pacing_across_workers() -> Result<(), BenchmarkError> {
        let (server_address, seen_requests) = spawn_grpc_mock(|_| (Duration::ZERO, Ok(()))).await;

        let config = GrpcBenchmarkConfig {
            url: format!("http://{server_address}"),
            rpc_path: "/demo.Echo/Say".to_string(),
            payloads: vec![Bytes::from_static(b"\x0a\x02hi")],
            total_requests: 4,
            concurrency: 4,
            channels: 1,
            target_rps: Some(20),
        };
        let report = run_grpc_benchmark(&config).await?;
        assert_eq!(seen_requests.load(Ordering::SeqCst), 4);
        assert_eq!(report.successful_requests, 4);
        assert!(
            report.total_duration >= Duration::from_millis(130),
            "expected >= 130ms, got {:?}",
            report.total_duration
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_grpc_runner_coordinated_omission() -> Result<(), BenchmarkError> {
        let (server_address, seen_requests) = spawn_grpc_mock(|request_index| {
            let response_delay = if request_index == 0 {
                Duration::from_millis(150)
            } else {
                Duration::ZERO
            };
            (response_delay, Ok(()))
        })
        .await;
        let grpc_settings = GrpcBenchmarkConfig {
            url: format!("http://{server_address}"),
            rpc_path: "/demo.Echo/Say".to_string(),
            payloads: vec![Bytes::from_static(b"\x0a\x02hi")],
            total_requests: 3,
            concurrency: 1,
            channels: 1,
            target_rps: Some(20),
        };
        let benchmark_report = run_grpc_benchmark(&grpc_settings).await?;
        assert_eq!(seen_requests.load(Ordering::SeqCst), 3);
        assert_eq!(benchmark_report.successful_requests, 3);
        assert!(
            benchmark_report.percentiles.p50_ms >= 50.0,
            "expected response p50 >= 50ms, got {}",
            benchmark_report.percentiles.p50_ms
        );
        assert!(
            benchmark_report.queue_percentiles.p50_ms >= 40.0,
            "expected queue p50 >= 40ms, got {}",
            benchmark_report.queue_percentiles.p50_ms
        );
        assert!(
            benchmark_report.queue_percentiles.p99_ms >= 90.0,
            "expected queue p99 >= 90ms, got {}",
            benchmark_report.queue_percentiles.p99_ms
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

    #[tokio::test]
    async fn test_grpc_runner_rejects_zero_concurrency_and_channels() {
        for (concurrency, channels) in [(0, 1), (1, 0)] {
            let config = GrpcBenchmarkConfig {
                url: "http://127.0.0.1:1".to_string(),
                rpc_path: "/demo.Echo/Say".to_string(),
                payloads: vec![Bytes::from_static(b"\x0a\x02hi")],
                total_requests: 1,
                concurrency,
                channels,
                target_rps: None,
            };
            let benchmark_outcome = run_grpc_benchmark(&config).await;
            let Err(BenchmarkError::InvalidConfig(_)) = benchmark_outcome else {
                panic!("expected InvalidConfig for c={concurrency}, ch={channels}, got {benchmark_outcome:?}");
            };
        }
    }
}
