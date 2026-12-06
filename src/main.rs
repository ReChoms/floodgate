use std::path::{Path, PathBuf};
use std::process::ExitCode;
use clap::{Args, Parser, Subcommand};
use floodgate::grpc_runner::{
    run_grpc_benchmark_with_samples, GrpcBenchmarkConfig,
};
use floodgate::http_runner::{run_http_benchmark_with_samples, HttpBenchmarkConfig};
use floodgate::knee::{render_knee_table, run_knee_sweep, KneeDetectionConfig};
use floodgate::proto_loader::compile_grpc_payloads;
use floodgate::runner::BenchmarkExecution;
use floodgate::stats::{render_ascii_table, SloCriteria};
use floodgate::visuals::{render_latency_histogram, render_timeline_checkpoints, write_trace_csv};

#[derive(Parser, Debug)]
#[command(name = "floodgate")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    Http(HttpArgs),
    Grpc(GrpcArgs),
    Knee(KneeArgs),
}

#[derive(Args, Debug, Clone)]
pub struct SloArgs {
    #[arg(long)]
    pub max_p99_ms: Option<f64>,
    #[arg(long)]
    pub max_failed: Option<usize>,
    #[arg(long)]
    pub min_rps: Option<f64>,
}

#[derive(Args, Debug)]
pub struct HttpArgs {
    #[arg(long)]
    pub url: String,
    #[arg(long, default_value = "GET")]
    pub method: String,
    #[arg(long)]
    pub body: Option<String>,
    #[arg(short = 'n', long = "requests", default_value_t = 100)]
    pub total_requests: usize,
    #[arg(short = 'c', long = "concurrency", default_value_t = 10)]
    pub concurrency: usize,
    #[arg(long)]
    pub target_rps: Option<u32>,
    #[arg(long)]
    pub trace_file: Option<PathBuf>,
    #[command(flatten)]
    pub slo: SloArgs,
}

#[derive(Args, Debug, Clone)]
pub struct GrpcArgs {
    #[arg(long)]
    pub url: String,
    #[arg(long)]
    pub proto: PathBuf,
    #[arg(long)]
    pub call: String,
    #[arg(long)]
    pub data: Vec<String>,
    #[arg(long)]
    pub data_file: Option<PathBuf>,
    #[arg(short = 'n', long = "requests", default_value_t = 100)]
    pub total_requests: usize,
    #[arg(short = 'c', long = "concurrency", default_value_t = 10)]
    pub concurrency: usize,
    #[arg(long, default_value_t = 1)]
    pub channels: usize,
    #[arg(long)]
    pub target_rps: Option<u32>,
    #[arg(long)]
    pub trace_file: Option<PathBuf>,
    #[command(flatten)]
    pub slo: SloArgs,
}

#[derive(Args, Debug, Clone)]
pub struct KneeArgs {
    #[arg(long)]
    pub url: String,
    #[arg(long, default_value = "GET")]
    pub method: String,
    #[arg(long)]
    pub body: Option<String>,
    #[arg(long)]
    pub proto: Option<PathBuf>,
    #[arg(long)]
    pub call: Option<String>,
    #[arg(long)]
    pub data: Vec<String>,
    #[arg(long)]
    pub data_file: Option<PathBuf>,
    #[arg(long, default_value_t = 1)]
    pub channels: usize,
    #[arg(short = 'c', long = "concurrency", default_value_t = 32)]
    pub concurrency: usize,
    #[arg(long, default_value_t = 100)]
    pub start_rps: u32,
    #[arg(long, default_value_t = 100)]
    pub step_rps: u32,
    #[arg(long, default_value_t = 2_000)]
    pub max_rps: u32,
    #[arg(long, default_value_t = 200)]
    pub requests_per_step: usize,
    #[arg(long, default_value_t = 4.0)]
    pub p99_multiplier: f64,
    #[arg(long, default_value_t = 0.90)]
    pub min_delivery_ratio: f64,
}

fn build_http_config(args: &HttpArgs) -> HttpBenchmarkConfig {
    HttpBenchmarkConfig {
        url: args.url.clone(),
        method: args.method.clone(),
        body: args.body.clone(),
        total_requests: args.total_requests,
        concurrency: args.concurrency,
        target_rps: args.target_rps,
    }
}

fn build_slo_criteria(args: &SloArgs) -> Option<SloCriteria> {
    if args.max_p99_ms.is_none() && args.max_failed.is_none() && args.min_rps.is_none() {
        return None;
    }
    Some(SloCriteria {
        max_p99_ms: args.max_p99_ms.unwrap_or(f64::INFINITY),
        max_failed_requests: args.max_failed.unwrap_or(usize::MAX),
        min_rps: args.min_rps.unwrap_or(0.0),
    })
}

fn evaluate_and_print_execution(
    execution: &BenchmarkExecution,
    slo: &SloArgs,
    trace_file: Option<&Path>,
) -> ExitCode {
    eprintln!("{}", render_ascii_table(&execution.report));
    eprintln!("{}", render_latency_histogram(&execution.samples));
    eprintln!("{}", render_timeline_checkpoints(&execution.samples));
    if let Some(path) = trace_file {
        if let Err(err) = write_trace_csv(path, &execution.samples) {
            eprintln!("failed to write trace CSV to {}: {err}", path.display());
            return ExitCode::FAILURE;
        }
        eprintln!("Trace written: {} ({} samples)", path.display(), execution.samples.len());
    }
    if let Ok(json) = execution.report.to_json() {
        println!("{json}");
    }
    let Some(criteria) = build_slo_criteria(slo) else {
        return ExitCode::SUCCESS;
    };
    if let Err(breach) = execution.report.check_slo(&criteria) {
        eprintln!("SLO breach: {}", breach.reason);
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run_http_command(args: &HttpArgs) -> ExitCode {
    let config = build_http_config(args);
    match run_http_benchmark_with_samples(&config).await {
        Ok(execution) => evaluate_and_print_execution(&execution, &args.slo, args.trace_file.as_deref()),
        Err(err) => { eprintln!("HTTP benchmark failed: {err}"); ExitCode::FAILURE }
    }
}

fn collect_json_payloads(inline: &[String], data_file: Option<&Path>) -> Result<Vec<String>, String> {
    let mut payloads = inline.to_vec();
    if let Some(path) = data_file {
        let contents = std::fs::read_to_string(path).map_err(|err| format!("failed to read {}: {err}", path.display()))?;
        payloads.extend(contents.lines().map(str::trim).filter(|line| !line.is_empty()).map(str::to_string));
    }
    if payloads.is_empty() {
        return Err("provide at least one --data or --data-file entry".to_string());
    }
    Ok(payloads)
}

fn prepare_grpc_config(args: &GrpcArgs) -> Result<GrpcBenchmarkConfig, String> {
    let raw_payloads = collect_json_payloads(&args.data, args.data_file.as_deref())?;
    let payload_refs: Vec<&str> = raw_payloads.iter().map(String::as_str).collect();
    let compiled = compile_grpc_payloads(&args.proto, &args.call, &payload_refs)?;
    Ok(GrpcBenchmarkConfig {
        url: args.url.clone(),
        rpc_path: compiled.rpc_path,
        payloads: compiled.payloads,
        total_requests: args.total_requests,
        concurrency: args.concurrency,
        channels: args.channels,
        target_rps: args.target_rps,
    })
}

async fn run_grpc_command(args: &GrpcArgs) -> ExitCode {
    let args_owned = args.clone();
    let config = match tokio::task::spawn_blocking(move || prepare_grpc_config(&args_owned)).await {
        Ok(Ok(grpc_config)) => grpc_config,
        Ok(Err(err)) => { eprintln!("gRPC setup error: {err}"); return ExitCode::FAILURE; }
        Err(err) => { eprintln!("gRPC setup task failed: {err}"); return ExitCode::FAILURE; }
    };
    match run_grpc_benchmark_with_samples(&config).await {
        Ok(execution) => evaluate_and_print_execution(&execution, &args.slo, args.trace_file.as_deref()),
        Err(err) => { eprintln!("gRPC benchmark failed: {err}"); ExitCode::FAILURE }
    }
}

fn build_knee_config(args: &KneeArgs) -> KneeDetectionConfig {
    KneeDetectionConfig {
        start_rps: args.start_rps,
        step_rps: args.step_rps,
        max_rps: args.max_rps,
        requests_per_step: args.requests_per_step,
        p99_spike_multiplier: args.p99_multiplier,
        min_delivery_ratio: args.min_delivery_ratio,
    }
}

async fn run_knee_command(args: &KneeArgs) -> ExitCode {
    let knee_config = build_knee_config(args);
    let report = if let Some(proto_path) = &args.proto {
        let Some(call) = &args.call else {
            eprintln!("knee setup error: --call is required when --proto is set");
            return ExitCode::FAILURE;
        };
        let grpc_args = GrpcArgs {
            url: args.url.clone(),
            proto: proto_path.clone(),
            call: call.clone(),
            data: args.data.clone(),
            data_file: args.data_file.clone(),
            total_requests: args.requests_per_step,
            concurrency: args.concurrency,
            channels: args.channels,
            target_rps: None,
            trace_file: None,
            slo: SloArgs { max_p99_ms: None, max_failed: None, min_rps: None },
        };
        let base_config = match tokio::task::spawn_blocking(move || prepare_grpc_config(&grpc_args)).await {
            Ok(Ok(cfg)) => cfg,
            Ok(Err(err)) => { eprintln!("gRPC knee setup error: {err}"); return ExitCode::FAILURE; }
            Err(err) => { eprintln!("gRPC knee setup task failed: {err}"); return ExitCode::FAILURE; }
        };
        run_knee_sweep("gRPC", &knee_config, move |rps, requests| {
            let mut step_cfg = base_config.clone();
            step_cfg.total_requests = requests;
            step_cfg.target_rps = Some(rps);
            async move { run_grpc_benchmark_with_samples(&step_cfg).await }
        })
        .await
    } else {
        let base_config = HttpBenchmarkConfig {
            url: args.url.clone(),
            method: args.method.clone(),
            body: args.body.clone(),
            total_requests: args.requests_per_step,
            concurrency: args.concurrency,
            target_rps: None,
        };
        run_knee_sweep("HTTP/1.1", &knee_config, move |rps, requests| {
            let mut step_cfg = base_config.clone();
            step_cfg.total_requests = requests;
            step_cfg.target_rps = Some(rps);
            async move { run_http_benchmark_with_samples(&step_cfg).await }
        })
        .await
    };

    match report {
        Ok(knee_report) => {
            eprintln!("{}", render_knee_table(&knee_report));
            if let Ok(json) = knee_report.to_json() {
                println!("{json}");
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("Knee detection failed: {err}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Commands::Http(args) => run_http_command(&args).await,
        Commands::Grpc(args) => run_grpc_command(&args).await,
        Commands::Knee(args) => run_knee_command(&args).await,
    }
}

#[test]
fn test_cli_http_defaults() {
    let cli = Cli::try_parse_from(["floodgate", "http", "--url", "http://127.0.0.1"]).unwrap();
    let Commands::Http(args) = cli.command else { panic!("expected http"); };
    assert_eq!(args.concurrency, 10);
    assert_eq!(args.total_requests, 100);
    assert!(build_slo_criteria(&args.slo).is_none());
}

#[test]
fn test_build_config_and_slo() {
    let cli = Cli::try_parse_from(["floodgate", "http", "--url", "http://127.0.0.1", "--max-p99-ms", "25.0"]).unwrap();
    let Commands::Http(args) = cli.command else { panic!("expected http"); };
    assert_eq!(build_http_config(&args).url, "http://127.0.0.1");
    assert_eq!(build_slo_criteria(&args.slo).unwrap().max_p99_ms, 25.0);
}

#[cfg(test)]
async fn spawn_mock_server() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let _ = tokio::io::AsyncWriteExt::write_all(
                &mut socket,
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            ).await;
        }
    });
    addr
}

#[tokio::test]
async fn test_run_http_command_success() {
    let addr = spawn_mock_server().await;
    let cli = Cli::try_parse_from([
        "floodgate", "http", "--url", &format!("http://{addr}"), "-n", "1", "-c", "1",
    ]).unwrap();
    let Commands::Http(args) = cli.command else { panic!("expected http"); };
    assert_eq!(run_http_command(&args).await, ExitCode::SUCCESS);
}

#[tokio::test]
async fn test_run_http_command_slo_failure() {
    let addr = spawn_mock_server().await;
    let cli = Cli::try_parse_from([
        "floodgate", "http", "--url", &format!("http://{addr}"),
        "-n", "1", "-c", "1", "--max-p99-ms", "0.0",
    ]).unwrap();
    let Commands::Http(args) = cli.command else { panic!("expected http"); };
    assert_eq!(run_http_command(&args).await, ExitCode::FAILURE);
}

#[test]
fn test_cli_grpc_defaults() {
    let cli = Cli::try_parse_from([
        "floodgate", "grpc", "--url", "http://127.0.0.1:50051",
        "--proto", "svc.proto", "--call", "demo.Echo/Say", "--data", r#"{"text":"hi"}"#,
    ]).unwrap();
    let Commands::Grpc(args) = cli.command else { panic!("expected grpc"); };
    assert_eq!(args.channels, 1);
    assert_eq!(args.concurrency, 10);
    assert_eq!(args.total_requests, 100);
    assert_eq!(args.data, vec![r#"{"text":"hi"}"#]);
    assert!(args.data_file.is_none());
}

#[tokio::test]
async fn test_run_grpc_command_missing_payloads_returns_failure() {
    let cli = Cli::try_parse_from([
        "floodgate", "grpc", "--url", "http://127.0.0.1:50051", "--proto", "svc.proto", "--call", "demo.Echo/Say",
    ]).unwrap();
    let Commands::Grpc(args) = cli.command else { panic!("expected grpc"); };
    assert_eq!(run_grpc_command(&args).await, ExitCode::FAILURE);
}

#[test]
fn test_prepare_grpc_config_merges_data_and_file() {
    let temp_dir = std::env::temp_dir();
    let proto_path = temp_dir.join("floodgate_cli_test.proto");
    let data_path = temp_dir.join("floodgate_cli_test.jsonl");
    std::fs::write(&proto_path, "syntax = \"proto3\"; package demo; service Echo { rpc Say (Msg) returns (Msg); } message Msg { string text = 1; }").unwrap();
    std::fs::write(&data_path, "\n  {\"text\":\"yo\"}  \n").unwrap();
    let cli = Cli::try_parse_from([
        "floodgate", "grpc", "--url", "http://127.0.0.1:50051", "--proto", proto_path.to_str().unwrap(),
        "--call", "demo.Echo/Say", "--data", r#"{"text":"hi"}"#, "--data-file", data_path.to_str().unwrap(), "--channels", "4",
    ]).unwrap();
    let Commands::Grpc(args) = cli.command else { panic!("expected grpc"); };
    let config = prepare_grpc_config(&args).unwrap();
    let _ = std::fs::remove_file(&proto_path);
    let _ = std::fs::remove_file(&data_path);
    assert_eq!(config.rpc_path, "/demo.Echo/Say");
    assert_eq!(config.channels, 4);
    assert_eq!(config.payloads, vec![bytes::Bytes::from_static(b"\x0a\x02hi"), bytes::Bytes::from_static(b"\x0a\x02yo")]);
}

#[tokio::test]
async fn test_run_http_command_writes_trace_csv() {
    let addr = spawn_mock_server().await;
    let trace_path = std::env::temp_dir().join(format!("floodgate_cli_trace_{}.csv", std::process::id()));
    let cli = Cli::try_parse_from([
        "floodgate", "http", "--url", &format!("http://{addr}"),
        "-n", "1", "-c", "1", "--trace-file", trace_path.to_str().unwrap(),
    ]).unwrap();
    let Commands::Http(args) = cli.command else { panic!("expected http"); };
    assert_eq!(run_http_command(&args).await, ExitCode::SUCCESS);
    let contents = std::fs::read_to_string(&trace_path).unwrap();
    let _ = std::fs::remove_file(&trace_path);
    assert_eq!(contents.lines().count(), 2);
}

#[tokio::test]
async fn test_run_knee_command_http_executes_sweep() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let _ = tokio::io::AsyncWriteExt::write_all(
                &mut socket,
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            ).await;
        }
    });
    let cli = Cli::try_parse_from([
        "floodgate", "knee", "--url", &format!("http://{addr}"),
        "-c", "2", "--start-rps", "50", "--step-rps", "50", "--max-rps", "100", "--requests-per-step", "2",
    ]).unwrap();
    let Commands::Knee(args) = cli.command else { panic!("expected knee"); };
    assert_eq!(run_knee_command(&args).await, ExitCode::SUCCESS);
}
