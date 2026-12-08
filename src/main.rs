mod metrics;
mod tls;

use anyhow::{Context, Result, anyhow, ensure};
use fred::{
    interfaces::{AclInterface, TrackingInterface},
    prelude::*,
    types::RespVersion,
};
use metrics::{Metrics, Observer, default_percentiles, validate_percentiles};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::{
    collections::BTreeMap,
    env,
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tls::{TlsOptions, Transport};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    sync::watch,
    task::{JoinHandle, JoinSet},
};

#[derive(Debug, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Setup {
        #[serde(flatten)]
        config: Box<SetupConfig>,
    },
    StartRound {
        round_id: String,
        round_prefix: String,
        expected_keys: usize,
    },
    Stats,
    Reconnect {
        cycles: usize,
        #[serde(default = "one")]
        concurrency: usize,
    },
    Shutdown,
}

fn one() -> usize {
    1
}
fn default_timeout() -> u64 {
    10_000
}
fn default_acl_password() -> String {
    "benchpass".to_owned()
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetupConfig {
    redis_url: String,
    listener_count: usize,
    tracking_prefix: String,
    #[serde(default)]
    acl_user_patterns: Vec<String>,
    #[serde(default = "default_acl_password")]
    acl_password: String,
    #[serde(default)]
    tls: TlsOptions,
    #[serde(default = "default_percentiles")]
    print_percentiles: Vec<f64>,
    #[serde(default = "default_timeout")]
    connection_timeout_ms: u64,
    #[serde(default)]
    reconnect_attempts: u32,
    #[serde(default)]
    run_metadata: BTreeMap<String, String>,
}

struct ManagedClient {
    client: Client,
    router: Option<JoinHandle<Result<(), fred::error::Error>>>,
    tasks: Vec<JoinHandle<()>>,
    ready: watch::Receiver<Option<std::result::Result<(), String>>>,
}

impl Drop for ManagedClient {
    fn drop(&mut self) {
        if let Some(router) = &self.router {
            router.abort();
        }
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl ManagedClient {
    async fn abort(mut self) {
        if let Some(router) = self.router.take() {
            router.abort();
            let _ = router.await;
        }
        for task in self.tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
    }

    async fn close(mut self) {
        let _ = tokio::time::timeout(Duration::from_secs(2), self.client.quit()).await;
        if let Some(mut router) = self.router.take()
            && tokio::time::timeout(Duration::from_secs(2), &mut router)
                .await
                .is_err()
        {
            router.abort();
            let _ = router.await;
        }
        for task in self.tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
    }

    async fn wait_ready(&mut self, timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, async {
            loop {
                if let Some(result) = self.ready.borrow().clone() {
                    return result.map_err(|error| anyhow!(error));
                }
                self.ready
                    .changed()
                    .await
                    .context("tracking event task stopped")?;
            }
        })
        .await
        .context("timed out waiting for tracking registration")?
    }
}

struct RuntimeState {
    clients: Vec<ManagedClient>,
    transport: Option<Arc<Transport>>,
    observers: Vec<Arc<Observer>>,
    config: Option<SetupConfig>,
    metrics: Arc<Metrics>,
    startup_duration_ms: Option<f64>,
    rounds_started: u64,
    invalidations_drained: Arc<AtomicU64>,
    invalidations_lagged: Arc<AtomicU64>,
    measurement_start: Option<Instant>,
    measurement_baseline: u64,
    server_info: JsonValue,
}

impl Default for RuntimeState {
    fn default() -> Self {
        Self {
            clients: Vec::new(),
            transport: None,
            observers: Vec::new(),
            config: None,
            metrics: Metrics::new(default_percentiles()),
            startup_duration_ms: None,
            rounds_started: 0,
            invalidations_drained: Arc::new(AtomicU64::new(0)),
            invalidations_lagged: Arc::new(AtomicU64::new(0)),
            measurement_start: None,
            measurement_baseline: 0,
            server_info: JsonValue::Null,
        }
    }
}

fn acl_user_name(index: usize) -> String {
    format!("bcast_user_{index}")
}

impl RuntimeState {
    async fn handle_command(&mut self, command: Command) -> Result<JsonValue> {
        match command {
            Command::Setup { config } => self.setup(*config).await,
            Command::StartRound {
                round_id,
                round_prefix,
                expected_keys,
            } => {
                ensure!(
                    !self.clients.is_empty(),
                    "listener helper is not configured"
                );
                self.rounds_started += 1;
                self.reset_measurement();
                let mut response = self.snapshot();
                response["round_id"] = json!(round_id);
                response["round_prefix"] = json!(round_prefix);
                response["expected_keys"] = json!(expected_keys);
                Ok(response)
            }
            Command::Stats => Ok(self.snapshot()),
            Command::Reconnect {
                cycles,
                concurrency,
            } => self.reconnect(cycles, concurrency).await,
            Command::Shutdown => {
                self.close_clients().await;
                let mut response = self.snapshot();
                response["message"] = json!("shutdown complete");
                Ok(response)
            }
        }
    }

    fn reset_measurement(&mut self) {
        self.measurement_start = Some(Instant::now());
        self.measurement_baseline = self.invalidations_drained.load(Ordering::Relaxed);
    }

    fn snapshot(&self) -> JsonValue {
        let total = self.invalidations_drained.load(Ordering::Relaxed);
        let elapsed = self
            .measurement_start
            .map(|start| start.elapsed().as_secs_f64());
        let observed = total.saturating_sub(self.measurement_baseline);
        let measurements = self.metrics.snapshot();
        let tls = self.transport.as_ref().map(|transport| json!({
            "enabled": transport.tls.is_some(), "requested": transport.requested,
            "effective_provider": transport.tls.as_ref().map(|_| "aws-lc-rs"),
            "effective_session_resumption": transport.tls.as_ref().map(|_| transport.requested.session_resumption.as_deref().unwrap_or("enabled")),
            "session_cache_scope": "shared by the TLS clients in this setup; early data disabled",
            "measurements": measurements,
        }));
        json!({
            "status": "ok", "listener_count": self.clients.len(),
            "startup_duration_ms": self.startup_duration_ms,
            "rounds_started": self.rounds_started, "invalidations_drained": total,
            "invalidation_messages_lost_to_receiver_lag": self.invalidations_lagged.load(Ordering::Relaxed),
            "invalidation_throughput": {
                "messages": observed, "elapsed_seconds": elapsed,
                "messages_per_second": elapsed.filter(|seconds| *seconds > 0.0).map(|seconds| observed as f64 / seconds),
                "scope": "since setup/start_round/last connection storm completed; messages, not keys",
            },
            "tls": tls,
            "topology": self.transport.as_ref().map(|transport| transport.topology()),
            "connection_events": measurements["fred_error_events_by_kind"],
            "initial_connection_failures_by_stage": measurements["initial_connection_failures_by_stage"],
            "tracking_registrations": measurements["tracking_registrations"],
            "tracking_registration_errors": measurements["tracking_registration_errors"],
            "versions": {
                "client": env!("CARGO_PKG_VERSION"), "fred": env!("DEP_FRED"),
                "rustls": env!("DEP_RUSTLS"), "tokio_rustls": env!("DEP_TOKIO_RUSTLS"),
                "aws_lc_rs": env!("DEP_AWS_LC_RS"), "aws_lc_sys": env!("DEP_AWS_LC_SYS"),
                "rustc": env!("BUILD_RUSTC"), "target": env!("BUILD_TARGET"),
                "server_info": self.server_info,
                "server_crypto_library": null,
            },
            "workload": self.config.as_ref().map(|config| json!({
                "listener_count": config.listener_count, "tracking_prefix": config.tracking_prefix,
                "acl_user_count": config.acl_user_patterns.len(),
                "connection_timeout_ms": config.connection_timeout_ms,
                "reconnect_attempts": config.reconnect_attempts,
                "print_percentiles": config.print_percentiles,
            })),
            "supplied_run_metadata": self.config.as_ref().map(|config| &config.run_metadata),
        })
    }

    async fn close_clients(&mut self) {
        for client in self.clients.drain(..) {
            client.close().await;
        }
    }

    async fn setup(&mut self, config: SetupConfig) -> Result<JsonValue> {
        ensure!(
            self.clients.is_empty(),
            "listener helper was already configured"
        );
        ensure!(
            config.listener_count > 0,
            "listener_count must be greater than 0"
        );
        ensure!(
            config.connection_timeout_ms > 0,
            "connection_timeout_ms must be greater than 0"
        );
        validate_percentiles(&config.print_percentiles)?;
        let transport = Arc::new(Transport::new(&config.redis_url, config.tls.clone())?);
        self.metrics = Metrics::new(config.print_percentiles.clone());
        self.observers = (0..config.listener_count)
            .map(|index| self.metrics.observer(&format!("listener:{index}")))
            .collect();
        self.transport = Some(transport.clone());
        self.config = Some(config.clone());
        let start = Instant::now();
        let result = async {
            if !config.acl_user_patterns.is_empty() {
                self.create_acl_users(&config, &transport).await?;
            }
            self.open_listeners(1).await?;
            self.server_info = match self.clients[0]
                .client
                .info::<String>(Some(fred::types::InfoKind::Server))
                .await
            {
                Ok(info) => {
                    let fields: BTreeMap<&str, &str> = info
                        .lines()
                        .filter_map(|line| line.split_once(':'))
                        .filter(|(key, _)| {
                            matches!(
                                *key,
                                "redis_version"
                                    | "os"
                                    | "arch_bits"
                                    | "gcc_version"
                                    | "redis_build_id"
                                    | "redis_mode"
                            )
                        })
                        .collect();
                    json!({"source": "INFO server from first listener", "fields": fields})
                }
                Err(_) => json!({"unavailable": "INFO server was not permitted or failed"}),
            };
            Ok::<_, anyhow::Error>(())
        }
        .await;
        self.startup_duration_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
        if let Err(error) = result {
            self.close_clients().await;
            return Err(error);
        }
        self.reset_measurement();
        let mut response = self.snapshot();
        response["acl_user_count"] = json!(config.acl_user_patterns.len());
        Ok(response)
    }

    async fn create_acl_users(&self, config: &SetupConfig, transport: &Transport) -> Result<()> {
        let observer = self.metrics.observer("admin:0");
        let admin = connect_client(
            transport.config(observer.clone()),
            observer,
            config,
            self.metrics.clone(),
            None,
            None,
        )
        .await
        .context("failed to initialize admin client")?;
        let result = async {
            for (index, group) in config.acl_user_patterns.iter().enumerate() {
                let username = acl_user_name(index);
                let mut rules = vec!["on".to_owned(), format!(">{}", config.acl_password)];
                rules.extend(
                    group
                        .split(',')
                        .map(str::trim)
                        .filter(|p| !p.is_empty())
                        .map(|p| format!("~{p}")),
                );
                rules.push("+@all".to_owned());
                admin
                    .client
                    .acl_setuser(username.clone(), rules)
                    .await
                    .with_context(|| format!("failed to ACL SETUSER {username}"))?;
                eprintln!("Created ACL user {username} with key patterns: {group}");
            }
            Ok(())
        }
        .await;
        admin.close().await;
        result
    }

    async fn open_listeners(&mut self, concurrency: usize) -> Result<()> {
        let config = self.config.as_ref().unwrap().clone();
        let transport = self.transport.as_ref().unwrap();
        for first in (0..config.listener_count).step_by(concurrency) {
            let mut tasks = JoinSet::new();
            for index in first..(first + concurrency).min(config.listener_count) {
                let observer = self.observers[index].clone();
                let mut client_config = transport.config(observer.clone());
                client_config.version = RespVersion::RESP3;
                if !config.acl_user_patterns.is_empty() {
                    client_config.username =
                        Some(acl_user_name(index % config.acl_user_patterns.len()));
                    client_config.password = Some(config.acl_password.clone());
                }
                let (config, metrics, drained, lagged) = (
                    config.clone(),
                    self.metrics.clone(),
                    self.invalidations_drained.clone(),
                    self.invalidations_lagged.clone(),
                );
                tasks.spawn(async move {
                    connect_client(
                        client_config,
                        observer,
                        &config,
                        metrics,
                        Some(config.tracking_prefix.clone()),
                        Some((drained, lagged)),
                    )
                    .await
                });
            }
            while let Some(result) = tasks.join_next().await {
                match result.context("listener task failed")? {
                    Ok(client) => self.clients.push(client),
                    Err(error) => {
                        tasks.abort_all();
                        while tasks.join_next().await.is_some() {}
                        self.close_clients().await;
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }

    async fn reconnect(&mut self, cycles: usize, concurrency: usize) -> Result<JsonValue> {
        ensure!(
            !self.clients.is_empty(),
            "listener helper is not configured"
        );
        ensure!(
            (1..=1000).contains(&cycles),
            "reconnect cycles must be in [1, 1000]"
        );
        ensure!(
            (1..=256).contains(&concurrency),
            "reconnect concurrency must be in [1, 256]"
        );
        let start = Instant::now();
        let before = self.metrics.snapshot();
        let messages_before = self.invalidations_drained.load(Ordering::Relaxed);
        for _ in 0..cycles {
            self.close_clients().await;
            self.open_listeners(concurrency).await?;
        }
        let duration = start.elapsed().as_secs_f64();
        let after = self.metrics.snapshot();
        let storm_messages = self.invalidations_drained.load(Ordering::Relaxed) - messages_before;
        self.reset_measurement();
        let mut response = self.snapshot();
        response["connection_storm"] = json!({
            "cycles": cycles, "concurrency": concurrency, "duration_seconds": duration,
            "listener_connections_requested": cycles * self.config.as_ref().unwrap().listener_count,
            "tls_attempts": after["handshakes"]["started"].as_u64().unwrap() - before["handshakes"]["started"].as_u64().unwrap(),
            "invalidation_messages_during_storm": storm_messages,
        });
        Ok(response)
    }
}

async fn connect_client(
    client_config: Config,
    observer: Arc<Observer>,
    config: &SetupConfig,
    metrics: Arc<Metrics>,
    tracking_prefix: Option<String>,
    counters: Option<(Arc<AtomicU64>, Arc<AtomicU64>)>,
) -> Result<ManagedClient> {
    observer.reset_phase();
    let tls_enabled = client_config.tls.is_some();
    let centralized = matches!(client_config.server, ServerConfig::Centralized { .. });
    let timeout = Duration::from_millis(config.connection_timeout_ms);
    let mut builder = Builder::from_config(client_config);
    builder
        .with_performance_config(|c| {
            c.broadcast_channel_capacity = 1024;
            c.default_command_timeout = timeout;
        })
        .with_connection_config(|c| {
            c.connection_timeout = timeout;
            c.internal_command_timeout = timeout;
        });
    if config.reconnect_attempts > 0 {
        builder.set_policy(ReconnectPolicy::new_constant(
            config.reconnect_attempts,
            100,
        ));
    }
    let client = builder.build().context("failed to build fred client")?;
    let (ready_tx, ready) = watch::channel(None);
    let mut managed = ManagedClient {
        client: client.clone(),
        router: None,
        tasks: Vec::new(),
        ready,
    };
    let mut errors = client.error_rx();
    let error_metrics = metrics.clone();
    managed.tasks.push(tokio::spawn(async move {
        loop {
            match errors.recv().await {
                Ok((error, _server)) => error_metrics.error_event(&format!("{:?}", error.kind())),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                    eprintln!("Fred error event receiver lost {count} events");
                    error_metrics.error_event("receiver_lag");
                }
                Err(_) => break,
            }
        }
    }));
    if let Some((drained, lagged)) = counters {
        let mut invalidations = client.invalidation_rx();
        managed.tasks.push(tokio::spawn(async move {
            loop {
                match invalidations.recv().await {
                    Ok(_) => {
                        drained.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                        lagged.fetch_add(count, Ordering::Relaxed);
                    }
                    Err(_) => break,
                }
            }
        }));
    }
    if let Some(prefix) = tracking_prefix {
        let mut reconnects = client.reconnect_rx();
        let listener = client.clone();
        let metrics = metrics.clone();
        managed.tasks.push(tokio::spawn(async move {
            loop {
                match reconnects.recv().await {
                    Ok(_) => {
                        let result = listener
                            .start_tracking(vec![prefix.clone()], true, false, false, false)
                            .await;
                        metrics.tracking(result.is_ok());
                        if let Err(error) = &result {
                            eprintln!("Tracking registration failed: {error}");
                        }
                        let _ = ready_tx.send(Some(result.map_err(|error| error.to_string())));
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(count)) => {
                        metrics.tracking(false);
                        let _ = ready_tx
                            .send(Some(Err(format!("lost {count} reconnect notifications"))));
                    }
                    Err(_) => break,
                }
            }
        }));
    } else {
        let _ = ready_tx.send(Some(Ok(())));
    }
    managed.router = Some(client.connect());
    let result = async {
        tokio::time::timeout(timeout + timeout, client.wait_for_connect())
            .await
            .context("connection setup timed out")?
            .context("failed to initialize fred client")?;
        managed.wait_ready(timeout).await
    }
    .await;
    if let Err(error) = result {
        let stage = if !centralized {
            "multi_endpoint_setup_stage_unavailable"
        } else if tls_enabled {
            observer.error_stage()
        } else {
            match error
                .downcast_ref::<fred::error::Error>()
                .map(|error| error.kind())
            {
                Some(fred::error::ErrorKind::IO) => "dns_tcp_or_transport",
                Some(fred::error::ErrorKind::Auth | fred::error::ErrorKind::Protocol) => {
                    "redis_initialization_or_tracking"
                }
                _ => "connection_setup_or_tracking",
            }
        };
        metrics.initial_error(stage);
        managed.abort().await;
        return Err(error);
    }
    Ok(managed)
}

fn emit_response(response: &JsonValue) -> Result<()> {
    println!("{}", serde_json::to_string(response)?);
    io::stdout().flush().context("failed to flush stdout")
}

fn emit_error(error: &anyhow::Error, runtime: &RuntimeState) -> Result<()> {
    let mut response = runtime.snapshot();
    response["status"] = json!("error");
    response["message"] = json!(format!("{error:#}"));
    emit_response(&response)
}

fn print_usage() {
    eprintln!(
        "\
bcast-listener [manual OPTIONS]
Default mode: one JSON command/response per line: setup, start_round, stats,
reconnect (cycles, concurrency), shutdown. See README.md for JSON examples.

Manual options:
  --redis-url URL              Required; redis:// plaintext or rediss:// verified TLS
  --listener-count N          Required
  --tracking-prefix PREFIX    Default bench:
  --acl-user-patterns SPEC     Semicolon-separated groups of comma-separated patterns
  --acl-password PASSWORD     Default benchpass
  --tls                       Enable verified TLS with a redis:// URL
  --cacert PATH               PEM CA file; otherwise use system roots
  --tls-provider aws-lc-rs     Explicit supported provider
  --tls-protocols LIST         TLSv1.2, TLSv1.3, or colon-separated list
  --tls-groups LIST            X25519 or X25519MLKEM768 (colon-separated allowed)
  --tls-ciphersuites LIST      TLS 1.3 IANA suite names, colon-separated
  --tls-session-resumption POLICY  enabled (default) or disabled
  --print-percentiles LIST    Comma-separated, default 50,99,99.9
  --connection-timeout-ms N   Default 10000; must be positive
  --reconnect-attempts N      Recovery attempts after connection loss; default 0 (off)
  --reconnect-cycles N        Bounded connection storm, then exit (default 0)
  --connect-concurrency N     Storm concurrency, default 1, maximum 256
  --duration-secs N           Listen for N seconds instead of waiting for Ctrl-C
  -h, --help                  Show help
Explicit groups and ciphersuites require --tls-protocols TLSv1.3."
    );
}

struct ManualModeConfig {
    setup: SetupConfig,
    reconnect_cycles: usize,
    concurrency: usize,
    duration_secs: Option<u64>,
}

fn parse_manual_mode_config(args: &[String]) -> Result<ManualModeConfig> {
    let mut config = json!({"tracking_prefix": "bench:"});
    let mut tls = serde_json::Map::new();
    let (mut cycles, mut concurrency, mut duration) = (0, 1, None);
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        if flag == "--tls" {
            tls.insert("enabled".into(), json!(true));
            continue;
        }
        if flag == "--help" || flag == "-h" {
            print_usage();
            std::process::exit(0);
        }
        let value = args
            .next()
            .ok_or_else(|| anyhow!("missing value for {flag}"))?;
        match flag.as_str() {
            "--redis-url" => config["redis_url"] = json!(value),
            "--listener-count" => config["listener_count"] = json!(value.parse::<usize>()?),
            "--tracking-prefix" => config["tracking_prefix"] = json!(value),
            "--acl-user-patterns" => {
                config["acl_user_patterns"] = json!(
                    value
                        .split(';')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                )
            }
            "--acl-password" => config["acl_password"] = json!(value),
            "--connection-timeout-ms" => {
                config["connection_timeout_ms"] = json!(value.parse::<u64>()?)
            }
            "--reconnect-attempts" => config["reconnect_attempts"] = json!(value.parse::<u32>()?),
            "--print-percentiles" => {
                config["print_percentiles"] = json!(
                    value
                        .split(',')
                        .map(str::parse::<f64>)
                        .collect::<std::result::Result<Vec<_>, _>>()?
                )
            }
            "--reconnect-cycles" => cycles = value.parse()?,
            "--connect-concurrency" => concurrency = value.parse()?,
            "--duration-secs" => duration = Some(value.parse()?),
            "--cacert" => {
                tls.insert("cacert".into(), json!(value));
            }
            "--tls-provider" => {
                tls.insert("provider".into(), json!(value));
            }
            "--tls-protocols" => {
                tls.insert("protocols".into(), json!(value));
            }
            "--tls-groups" => {
                tls.insert("groups".into(), json!(value));
            }
            "--tls-ciphersuites" => {
                tls.insert("ciphersuites".into(), json!(value));
            }
            "--tls-session-resumption" => {
                tls.insert("session_resumption".into(), json!(value));
            }
            _ => return Err(anyhow!("unknown argument: {flag}")),
        }
    }
    ensure!(cycles <= 1000, "reconnect cycles must be at most 1000");
    ensure!(
        (1..=256).contains(&concurrency),
        "connect concurrency must be in [1, 256]"
    );
    config["tls"] = json!(tls);
    Ok(ManualModeConfig {
        setup: serde_json::from_value(config).context("invalid manual options")?,
        reconnect_cycles: cycles,
        concurrency,
        duration_secs: duration,
    })
}

async fn run_manual_mode(args: &[String]) -> Result<()> {
    let config = parse_manual_mode_config(args)?;
    let mut runtime = RuntimeState::default();
    match runtime.setup(config.setup).await {
        Ok(mut response) => {
            response["mode"] = json!("manual");
            response["message"] = json!("listeners are ready");
            emit_response(&response)?;
        }
        Err(error) => {
            emit_error(&error, &runtime)?;
            return Err(error);
        }
    }
    if config.reconnect_cycles > 0 {
        match runtime
            .reconnect(config.reconnect_cycles, config.concurrency)
            .await
        {
            Ok(response) => emit_response(&response)?,
            Err(error) => {
                runtime.close_clients().await;
                emit_error(&error, &runtime)?;
                return Err(error);
            }
        }
    } else if let Some(seconds) = config.duration_secs {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(seconds)) => {},
            result = tokio::signal::ctrl_c() => { result?; },
        }
    } else {
        tokio::signal::ctrl_c()
            .await
            .context("failed while waiting for Ctrl-C")?;
    }
    emit_response(&runtime.handle_command(Command::Shutdown).await?)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    if matches!(args.first().map(String::as_str), Some("--help" | "-h")) {
        print_usage();
        return Ok(());
    }
    if args.first().map(String::as_str) == Some("manual") {
        return run_manual_mode(&args[1..]).await;
    }
    ensure!(args.is_empty(), "unknown mode; use --help");
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut runtime = RuntimeState::default();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let command = match serde_json::from_str::<Command>(&line) {
            Ok(command) => command,
            Err(error) => {
                emit_error(
                    &anyhow!(error).context("failed to decode command json"),
                    &runtime,
                )?;
                continue;
            }
        };
        let should_shutdown = matches!(command, Command::Shutdown);
        match runtime.handle_command(command).await {
            Ok(response) => emit_response(&response)?,
            Err(error) => emit_error(&error, &runtime)?,
        }
        if should_shutdown {
            return Ok(());
        }
    }
    runtime.close_clients().await;
    Ok(())
}

#[cfg(test)]
mod interface_tests {
    use super::*;

    #[test]
    fn original_setup_and_round_commands_remain_accepted() {
        let setup = r#"{"command":"setup","redis_url":"redis://localhost:6379/0","listener_count":2,"tracking_prefix":"bench:"}"#;
        assert!(serde_json::from_str::<Command>(setup).is_ok());
        assert!(
            serde_json::from_str::<Command>(&setup.replace("listener_count", "listener_counts"))
                .is_err()
        );
        let typo = setup.replace(
            r#""tracking_prefix":"#,
            r#""tls_groups":"X25519","tracking_prefix":"#,
        );
        assert!(serde_json::from_str::<Command>(&typo).is_err());
        assert!(serde_json::from_str::<Command>(r#"{"command":"start_round","round_id":"r1","round_prefix":"bench:r1:","expected_keys":100}"#).is_ok());
    }

    #[test]
    fn manual_tls_flags_map_to_json_policy() {
        let args = [
            "--redis-url",
            "rediss://localhost:6380",
            "--listener-count",
            "2",
            "--tls-groups",
            "X25519MLKEM768",
            "--tls-protocols",
            "TLSv1.3",
            "--print-percentiles",
            "50,99,100",
        ]
        .map(str::to_owned);
        let config = parse_manual_mode_config(&args).unwrap();
        assert_eq!(config.setup.tls.groups.as_deref(), Some("X25519MLKEM768"));
        assert_eq!(config.setup.print_percentiles, vec![50.0, 99.0, 100.0]);
    }
}
