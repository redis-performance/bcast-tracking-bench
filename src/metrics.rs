use hdrhistogram::Histogram;
use rustls::{ClientConnection, HandshakeKind, pki_types::ServerName};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    time::Instant,
};
use tokio_rustls::client::{HandshakeObservation, HandshakeObserver};

const WINDOW_SECONDS: u64 = 60;
const MAX_US: u64 = 3_600_000_000;

pub fn validate_percentiles(values: &[f64]) -> anyhow::Result<()> {
    anyhow::ensure!(!values.is_empty(), "print_percentiles must not be empty");
    anyhow::ensure!(values.len() <= 32, "at most 32 percentiles are supported");
    anyhow::ensure!(
        values
            .iter()
            .all(|p| p.is_finite() && (0.0..=100.0).contains(p)),
        "percentiles must be finite numbers in [0, 100]"
    );
    Ok(())
}

pub fn default_percentiles() -> Vec<f64> {
    vec![50.0, 99.0, 99.9]
}

#[derive(Clone)]
struct Latency {
    histogram: Histogram<u64>,
    max_us: Option<u64>,
    capped: u64,
}

impl Default for Latency {
    fn default() -> Self {
        Self {
            histogram: Histogram::new_with_bounds(1, MAX_US, 3).unwrap(),
            max_us: None,
            capped: 0,
        }
    }
}

impl Latency {
    fn record(&mut self, us: u64) {
        self.max_us = Some(self.max_us.unwrap_or(0).max(us));
        self.capped += u64::from(us > MAX_US);
        self.histogram.record(us.min(MAX_US)).unwrap();
    }

    fn snapshot(&self, percentiles: &[f64]) -> Value {
        let count = self.histogram.len();
        let mut values = serde_json::Map::new();
        let mut minimum = serde_json::Map::new();
        for &p in percentiles {
            let needed = if p == 100.0 {
                1
            } else {
                (100.0 / (100.0 - p) - 1e-6).ceil().max(1.0) as u64
            };
            values.insert(
                p.to_string(),
                if count >= needed {
                    json!(self.histogram.value_at_quantile(p / 100.0))
                } else {
                    Value::Null
                },
            );
            minimum.insert(p.to_string(), json!(needed));
        }
        json!({
            "observations": count, "max_us": self.max_us,
            "percentiles_us": values, "minimum_observations": minimum,
            "histogram_capped_observations": self.capped,
        })
    }
}

#[derive(Clone, Default)]
struct Outcomes {
    full: u64,
    resumed: u64,
    unknown: u64,
    failed: u64,
    cancelled: u64,
    repeat_attempts: u64,
    latency: Latency,
    reconnect_latency: Latency,
}

impl Outcomes {
    fn snapshot(&self, percentiles: &[f64]) -> Value {
        json!({
            "full": self.full, "resumed": self.resumed,
            "unknown_handshake_kind": self.unknown,
            "failed": self.failed, "cancelled": self.cancelled,
            "repeat_attempts": self.repeat_attempts,
            "latency": self.latency.snapshot(percentiles),
            "reconnect_latency": self.reconnect_latency.snapshot(percentiles),
        })
    }

    fn record(&mut self, kind: &str, repeat: bool, us: u64) {
        self.repeat_attempts += u64::from(repeat);
        match kind {
            "full" => self.full += 1,
            "resumed" => self.resumed += 1,
            "failed" => self.failed += 1,
            "cancelled" => self.cancelled += 1,
            _ => self.unknown += 1,
        }
        if !matches!(kind, "failed" | "cancelled") {
            self.latency.record(us);
            if repeat {
                self.reconnect_latency.record(us);
            }
        }
    }
}

#[derive(Clone)]
struct Data {
    started: u64,
    outcomes: Outcomes,
    seconds: BTreeMap<u64, Outcomes>,
    earlier_outcomes: u64,
    negotiated: BTreeMap<String, u64>,
    error_events: BTreeMap<String, u64>,
    initial_connection_errors: BTreeMap<String, u64>,
    tracking_registrations: u64,
    tracking_errors: u64,
    last_tls_error: Option<String>,
}

pub struct Metrics {
    origin: Instant,
    percentiles: Vec<f64>,
    data: Mutex<Data>,
}

impl Metrics {
    pub fn new(percentiles: Vec<f64>) -> Arc<Self> {
        Arc::new(Self {
            origin: Instant::now(),
            percentiles,
            data: Mutex::new(Data {
                started: 0,
                outcomes: Outcomes::default(),
                seconds: BTreeMap::new(),
                earlier_outcomes: 0,
                negotiated: BTreeMap::new(),
                error_events: BTreeMap::new(),
                initial_connection_errors: BTreeMap::new(),
                tracking_registrations: 0,
                tracking_errors: 0,
                last_tls_error: None,
            }),
        })
    }

    pub fn observer(self: &Arc<Self>, role: &str) -> Arc<Observer> {
        Arc::new(Observer {
            metrics: self.clone(),
            role: role.to_owned(),
            seen: Mutex::new(BTreeSet::new()),
            phase: Arc::new(AtomicU8::new(0)),
        })
    }

    pub fn tracking(&self, success: bool) {
        let mut data = self.data.lock().unwrap();
        if success {
            data.tracking_registrations += 1;
        } else {
            data.tracking_errors += 1;
        }
    }

    pub fn initial_error(&self, stage: &str) {
        *self
            .data
            .lock()
            .unwrap()
            .initial_connection_errors
            .entry(stage.to_owned())
            .or_default() += 1;
    }

    pub fn error_event(&self, kind: &str) {
        *self
            .data
            .lock()
            .unwrap()
            .error_events
            .entry(kind.to_owned())
            .or_default() += 1;
    }

    fn outcome(
        &self,
        kind: &str,
        repeat: bool,
        us: u64,
        negotiated: Option<Value>,
        error: Option<String>,
    ) {
        let mut data = self.data.lock().unwrap();
        let second = self.origin.elapsed().as_secs();
        data.outcomes.record(kind, repeat, us);
        data.seconds
            .entry(second)
            .or_default()
            .record(kind, repeat, us);
        while data
            .seconds
            .first_key_value()
            .is_some_and(|(&old, _)| old + WINDOW_SECONDS <= second)
        {
            let (_, old) = data.seconds.pop_first().unwrap();
            data.earlier_outcomes +=
                old.full + old.resumed + old.unknown + old.failed + old.cancelled;
        }
        if let Some(value) = negotiated {
            *data.negotiated.entry(value.to_string()).or_default() += 1;
        }
        if error.is_some() {
            data.last_tls_error = error;
        }
    }

    pub fn snapshot(&self) -> Value {
        let data = self.data.lock().unwrap().clone();
        let completed = data.outcomes.full
            + data.outcomes.resumed
            + data.outcomes.unknown
            + data.outcomes.failed
            + data.outcomes.cancelled;
        let negotiated: Vec<Value> = data
            .negotiated
            .iter()
            .map(|(key, count)| {
                let mut value: Value = serde_json::from_str(key).unwrap();
                value["connections"] = json!(count);
                value
            })
            .collect();
        let seconds: Vec<Value> = data
            .seconds
            .iter()
            .map(|(second, outcomes)| {
                let mut value = outcomes.snapshot(&self.percentiles);
                value["elapsed_second"] = json!(second);
                value
            })
            .collect();
        let mut handshakes = data.outcomes.snapshot(&self.percentiles);
        handshakes["started"] = json!(data.started);
        handshakes["in_progress"] = json!(data.started - completed);
        handshakes["intervals"] = json!({
            "window_seconds": WINDOW_SECONDS, "earlier_outcomes": data.earlier_outcomes,
            "seconds": seconds,
        });
        json!({
            "handshakes": handshakes, "negotiated": negotiated,
            "last_tls_error": data.last_tls_error,
            "fred_error_events_by_kind": data.error_events,
            "initial_connection_failures_by_stage": data.initial_connection_errors,
            "tracking_registrations": data.tracking_registrations,
            "tracking_registration_errors": data.tracking_errors,
        })
    }
}

pub struct Observer {
    metrics: Arc<Metrics>,
    role: String,
    seen: Mutex<BTreeSet<(String, std::net::SocketAddr)>>,
    phase: Arc<AtomicU8>,
}

impl Observer {
    pub fn reset_phase(&self) {
        self.phase.store(0, Ordering::Relaxed);
    }

    pub fn error_stage(&self) -> &'static str {
        match self.phase.load(Ordering::Relaxed) {
            0 => "dns_tcp_or_pre_tls",
            1 | 3 | 4 => "tls_handshake",
            _ => "redis_initialization_or_tracking",
        }
    }
}

impl HandshakeObserver for Observer {
    fn started(
        &self,
        domain: &ServerName<'_>,
        peer: Option<std::net::SocketAddr>,
    ) -> Box<dyn HandshakeObservation> {
        self.phase.store(1, Ordering::Relaxed);
        let server_name = domain.to_str().into_owned();
        let repeat = peer.is_some_and(|addr| {
            !self
                .seen
                .lock()
                .unwrap()
                .insert((server_name.clone(), addr))
        });
        self.metrics.data.lock().unwrap().started += 1;
        Box::new(Observation {
            metrics: self.metrics.clone(),
            role: self.role.clone(),
            server_name,
            peer,
            repeat,
            start: Instant::now(),
            finished: false,
            phase: self.phase.clone(),
        })
    }
}

struct Observation {
    metrics: Arc<Metrics>,
    role: String,
    server_name: String,
    peer: Option<std::net::SocketAddr>,
    repeat: bool,
    start: Instant,
    finished: bool,
    phase: Arc<AtomicU8>,
}

impl HandshakeObservation for Observation {
    fn finished(&mut self, result: Result<&ClientConnection, &io::Error>) {
        let us = self.start.elapsed().as_micros().min(u64::MAX as u128) as u64;
        self.finished = true;
        self.phase
            .store(if result.is_ok() { 2 } else { 3 }, Ordering::Relaxed);
        match result {
            Ok(connection) => {
                let kind = match connection.handshake_kind() {
                    Some(HandshakeKind::Full | HandshakeKind::FullWithHelloRetryRequest) => "full",
                    Some(HandshakeKind::Resumed) => "resumed",
                    _ => "unknown",
                };
                let certificate = connection.peer_certificates().and_then(|certs| certs.first())
                    .and_then(|der| x509_parser::parse_x509_certificate(der.as_ref()).ok())
                    .map(|(_, cert)| json!({
                        "public_key_algorithm_oid": cert.public_key().algorithm.algorithm.to_id_string(),
                        "signature_algorithm_oid": cert.signature_algorithm.algorithm.to_id_string(),
                    }));
                let negotiated = json!({
                    "role": self.role.split(':').next().unwrap_or(&self.role),
                    "server_name": self.server_name,
                    "peer": self.peer,
                    "protocol": connection.protocol_version().map(|v| format!("{v:?}")),
                    "cipher_suite": connection.negotiated_cipher_suite().map(|v| format!("{:?}", v.suite())),
                    "group": connection.negotiated_key_exchange_group().map(|v| format!("{:?}", v.name())),
                    "handshake_kind": connection.handshake_kind().map(|kind| format!("{kind:?}")),
                    "certificate": certificate,
                    "source": "rustls ClientConnection after successful handshake",
                });
                self.metrics
                    .outcome(kind, self.repeat, us, Some(negotiated), None);
            }
            Err(error) => {
                self.metrics
                    .outcome("failed", self.repeat, us, None, Some(error.to_string()))
            }
        }
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        if !self.finished {
            self.phase.store(4, Ordering::Relaxed);
            self.metrics
                .outcome("cancelled", self.repeat, 0, None, None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_require_enough_samples_and_max_is_always_available() {
        let mut latency = Latency::default();
        assert_eq!(latency.snapshot(&[99.0])["max_us"], Value::Null);
        for value in 1..=100 {
            latency.record(value);
        }
        let row = latency.snapshot(&[50.0, 99.0, 99.9, 100.0]);
        assert_eq!(row["observations"], 100);
        assert_eq!(row["max_us"], 100);
        assert_eq!(row["percentiles_us"]["99"], 99);
        assert_eq!(row["percentiles_us"]["99.9"], Value::Null);
        assert_eq!(row["minimum_observations"]["99.9"], 1000);
        assert!(validate_percentiles(&[f64::NAN]).is_err());
        assert!(validate_percentiles(&[]).is_err());
    }

    #[test]
    fn interval_eviction_keeps_whole_run_totals() {
        let mut metrics = Metrics::new(vec![100.0]);
        for (second, kind) in [(0, "full"), (1, "failed"), (60, "resumed"), (61, "full")] {
            Arc::get_mut(&mut metrics).unwrap().origin =
                Instant::now() - std::time::Duration::from_secs(second);
            metrics.data.lock().unwrap().started += 1;
            metrics.outcome(kind, second > 0, 20, None, None);
        }
        let snapshot = metrics.snapshot();
        let summary = &snapshot["handshakes"];
        assert_eq!(summary["started"], 4);
        assert_eq!(summary["latency"]["observations"], 3);
        assert_eq!(summary["intervals"]["earlier_outcomes"], 2);
        assert_eq!(summary["intervals"]["seconds"].as_array().unwrap().len(), 2);
        assert_eq!(summary["intervals"]["seconds"][0]["elapsed_second"], 60);
        assert_eq!(summary["reconnect_latency"]["observations"], 2);
    }

    #[tokio::test]
    async fn transport_observer_records_failure_and_cancellation() {
        let metrics = Metrics::new(default_percentiles());
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config))
            .with_handshake_observer(metrics.observer("test:0"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let io = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let pending = connector.connect(ServerName::try_from("localhost").unwrap(), io);
        assert_eq!(metrics.snapshot()["handshakes"]["in_progress"], 1);
        drop(pending);
        drop(peer);
        let io = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        drop(peer);
        assert!(
            connector
                .connect(ServerName::try_from("localhost").unwrap(), io)
                .await
                .is_err()
        );
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["handshakes"]["started"], 2);
        assert_eq!(snapshot["handshakes"]["failed"], 1);
        assert_eq!(snapshot["handshakes"]["cancelled"], 1);
        assert_eq!(snapshot["handshakes"]["in_progress"], 0);
        assert_eq!(snapshot["handshakes"]["latency"]["observations"], 0);
    }

    #[test]
    fn first_connections_to_distinct_shard_ports_are_not_repeats() {
        let metrics = Metrics::new(default_percentiles());
        let observer = metrics.observer("listener:0");
        let name = ServerName::try_from("localhost").unwrap();
        for port in [6379, 6380, 6379] {
            drop(observer.started(
                &name,
                Some(std::net::SocketAddr::from(([127, 0, 0, 1], port))),
            ));
        }
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["handshakes"]["started"], 3);
        assert_eq!(snapshot["handshakes"]["repeat_attempts"], 1);
    }

    #[test]
    fn failed_and_cancelled_handshakes_are_not_latency_samples() {
        let metrics = Metrics::new(default_percentiles());
        let observer = metrics.observer("listener:0");
        let name = ServerName::try_from("localhost").unwrap();
        let mut first = observer.started(&name, Some("127.0.0.1:6379".parse().unwrap()));
        assert_eq!(metrics.snapshot()["handshakes"]["in_progress"], 1);
        first.finished(Err(&io::Error::other("test failure")));
        drop(first);
        drop(observer.started(&name, Some("127.0.0.1:6379".parse().unwrap())));
        let summary = metrics.snapshot();
        let handshakes = &summary["handshakes"];
        assert_eq!(handshakes["started"], 2);
        assert_eq!(handshakes["failed"], 1);
        assert_eq!(handshakes["cancelled"], 1);
        assert_eq!(handshakes["repeat_attempts"], 1);
        assert_eq!(handshakes["in_progress"], 0);
        assert_eq!(handshakes["latency"]["observations"], 0);
    }
}
