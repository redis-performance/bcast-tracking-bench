# bcast-listener

A Redis RESP3 `CLIENT TRACKING ON BCAST` listener helper built with
[fred](https://crates.io/crates/fred). Use it interactively or drive it through
line-delimited JSON. It counts **invalidation messages**, not individual keys.

## Build and requirements

- Stable Rust 1.88+ and a C compiler/CMake for the AWS-LC TLS backend.
- Redis 6+ for plaintext or ordinary TLS tracking.
- For hybrid experiments, a TLS endpoint supporting TLS 1.3 and
  `X25519MLKEM768`. Check the actual server build: a Redis version number alone
  does **not** establish support for the `tls-groups` setting.

```sh
cargo build --release --locked
cargo test --locked
```

The binary is `target/release/bcast-listener`. TLS uses rustls and its explicit
`aws-lc-rs` provider. No OpenSSL installation is needed for the client. The
locked versions and build toolchain are included in responses.

## Plaintext and ordinary TLS

Manual mode listens until Ctrl-C, or until `--duration-secs` expires:

```sh
target/release/bcast-listener manual \
  --redis-url redis://127.0.0.1:6379/0 --listener-count 100 \
  --tracking-prefix bench:
```

For an **already-running** TLS server, use its certificate hostname and CA:

```sh
target/release/bcast-listener manual \
  --redis-url rediss://redis.example.test:6380/0 --listener-count 100 \
  --cacert /path/to/redis-ca.pem --duration-secs 30
```

`rediss://` enables TLS; `--tls` also enables it with a `redis://` URL. Without
`--cacert`, system roots are used. A supplied CA file replaces those roots.
Certificate chain and hostname verification are always enabled. There is no
insecure mode. Ordinary TLS retains rustls's supported protocol, cipher,
group and resumption defaults. Plaintext URLs stay plaintext, and TLS-specific
settings on a plaintext connection are rejected.

## Matched classical and hybrid runs

These examples assume **one already-running server** accepting both groups,
the same verified classical certificate, and `TLS_AES_128_GCM_SHA256`. Run the
same external writer workload and keep listener count, prefix, topology and
server settings fixed. Replace the hostname and CA path with your endpoint's
values:

```sh
for group in X25519 X25519MLKEM768; do
  target/release/bcast-listener manual \
    --redis-url rediss://redis.example.test:6380/0 \
    --listener-count 100 --tracking-prefix bench: --duration-secs 30 \
    --cacert /path/to/redis-ca.pem --tls-provider aws-lc-rs \
    --tls-protocols TLSv1.3 --tls-groups "$group" \
    --tls-ciphersuites TLS_AES_128_GCM_SHA256 \
    --tls-session-resumption disabled \
    --print-percentiles 50,99,99.9,100 > "$group-persistent.jsonl"
done
```

A single group name is a strict offer. `X25519MLKEM768` does not permit
classical fallback. A colon-separated group list permits any group in that
list; it is not a strict single-group experiment. Explicit groups and cipher
suites require `--tls-protocols TLSv1.3`. Unknown providers, groups, suites,
protocols and session policies fail before connection attempts. The supported
provider name is `aws-lc-rs`, not an OpenSSL provider name.

For an existing **single-group** endpoint, the other group's strict command
must fail. Check the error response's handshake failure count and empty
negotiated list. A wrong CA or a hostname absent from the certificate must
also fail. The integration suite exercises these cases.

To measure a bounded connection storm against that same running server:

```sh
target/release/bcast-listener manual \
  --redis-url rediss://redis.example.test:6380/0 --listener-count 4 \
  --cacert /path/to/redis-ca.pem --tls-provider aws-lc-rs \
  --tls-protocols TLSv1.3 --tls-groups X25519MLKEM768 \
  --tls-ciphersuites TLS_AES_128_GCM_SHA256 \
  --tls-session-resumption disabled --reconnect-cycles 100 \
  --connect-concurrency 4 --print-percentiles 50,99,99.9,100 \
  > hybrid-storm.jsonl
```

This opens four initial listener connections, then 400 replacement
connections, registers tracking on each, and exits. With no failures or
additional topology connections, expect 404 full TLS handshakes. Use
`X25519` for the matched classical run. `startup_duration_ms` and
`connection_storm.duration_seconds` include Redis setup and scheduling;
**neither is TLS latency**. Storm results separate invalidations received
during the storm from the subsequent steady listening interval.

## CLI options

`--redis-url` and `--listener-count` are required in manual mode.

| Option | Default / behavior |
| --- | --- |
| `--tracking-prefix PREFIX` | `bench:`; sent as a Redis tracking PREFIX filter |
| `--acl-user-patterns SPEC` | Semicolon-separated groups of comma-separated key patterns; create one ACL user per group and distribute listeners round-robin |
| `--acl-password PASSWORD` | `benchpass`; password for those users |
| `--tls` | Off unless the URL enables TLS |
| `--cacert PATH` | System trust roots when omitted |
| `--tls-provider NAME` | Explicit `aws-lc-rs`; other providers rejected |
| `--tls-protocols LIST` | Library defaults; supports `TLSv1.2`, `TLSv1.3`, or both separated by `:` |
| `--tls-groups LIST` | Library defaults; explicit `X25519`, `X25519MLKEM768`, or both separated by `:` |
| `--tls-ciphersuites LIST` | Library defaults; explicit TLS 1.3 IANA names separated by `:`: `TLS_AES_128_GCM_SHA256`, `TLS_AES_256_GCM_SHA384`, `TLS_CHACHA20_POLY1305_SHA256` |
| `--tls-session-resumption POLICY` | `enabled`; use `disabled` for full-handshake comparisons |
| `--print-percentiles LIST` | `50,99,99.9`; comma-separated finite values in [0,100], maximum 32 entries |
| `--connection-timeout-ms N` | 10000; positive connection/Redis setup timeout |
| `--reconnect-attempts N` | 0 (automatic recovery off, as before); positive number bounds Fred's recovery attempts, with 100 ms delay plus library jitter |
| `--reconnect-cycles N` | 0; positive values run a storm and exit, maximum 1000 cycles |
| `--connect-concurrency N` | 1; maximum 256 simultaneous listener setups during a storm; initial setup stays sequential |
| `--duration-secs N` | Wait for Ctrl-C when omitted; only used without a storm |
| `-h`, `--help` | Show help |

Admin ACL creation and every listener receive the same TLS configuration.
ACL users remain on the server after shutdown, as in the original helper.
Credentials are neither echoed nor included in result metadata.

## JSON stdin/stdout interface

With no subcommand, send one JSON object per line. Stdout contains only JSON;
diagnostics go to stderr. Existing `setup`, `start_round` and `shutdown`
commands remain supported. New settings are optional:

```json
{"command":"setup","redis_url":"rediss://redis.example.test:6380/0","listener_count":4,"tracking_prefix":"bench:","tls":{"cacert":"/path/to/redis-ca.pem","provider":"aws-lc-rs","protocols":"TLSv1.3","groups":"X25519MLKEM768","ciphersuites":"TLS_AES_128_GCM_SHA256","session_resumption":"disabled"},"print_percentiles":[50,99,99.9,100],"reconnect_attempts":10,"run_metadata":{"server_crypto":"OpenSSL version from server operator","topology":"single Redis primary","writer":"describe the external workload"}}
{"command":"start_round","round_id":"r1","round_prefix":"bench:r1:","expected_keys":100}
{"command":"stats"}
{"command":"reconnect","cycles":100,"concurrency":4}
{"command":"stats"}
{"command":"shutdown"}
```

`tls.enabled` is the JSON equivalent of `--tls`. Other top-level options are
`acl_user_patterns` (array of pattern groups), `acl_password`,
`connection_timeout_ms`, and `reconnect_attempts`. Unknown fields are rejected
so a misspelled TLS setting cannot silently select defaults.

`start_round` labels the round and resets the throughput interval. As before,
`round_prefix` and `expected_keys` do not implement per-key verification or
change the setup prefix. `stats` reads cumulative measurements without
resetting TLS counters. `reconnect` closes and replaces the listeners in
bounded batches, waits for tracking registration, and resets the throughput
interval after completion. Start a new process for a different setup/policy.
Errors return `status: "error"`, a message and any available measurements;
manual mode also exits nonzero. EOF closes clients.

## Reading measurements

Every TLS connection is observed automatically, including admin setup,
listeners, planned replacements and Fred's recovery connections. Measurement
starts inside `tokio-rustls::TlsConnector::connect`, **after TCP connects and
before rustls constructs the handshake**, and ends when the TLS future
completes, before AUTH, HELLO, SELECT or tracking registration. No Redis
command latency is used as a TLS estimate.

- `tls.requested` records configuration; `tls.measurements.negotiated` records
  actual protocol, suite, key-exchange group, handshake kind and certificate
  public-key/signature algorithm OIDs, grouped by role and server name with
  connection counts. Absent negotiated data is `null`, never inferred from
  the requested group. TLS 1.2 resumption can omit the negotiated group.
- `tls.measurements.handshakes` contains `started`, `full`, `resumed`,
  `failed`, `cancelled`, `in_progress` and `unknown_handshake_kind`. A TCP
  refusal is not a TLS attempt. Dropped/timed-out handshake futures count as
  cancelled; they do not become successful samples or fabricated failures.
- `latency` includes successful full and resumed handshakes only:
  `observations`, exact `max_us`, configured `percentiles_us` and per-percentile
  `minimum_observations`. Empty rows have a null maximum. Tail percentiles are
  null until at least `ceil(100/(100-p))` observations exist: p99 needs 100,
  p99.9 needs 1000. p100 needs one observation. Histograms use three significant
  digits and cap at one hour (reported in `histogram_capped_observations`);
  the raw maximum is uncapped and can differ from histogram p100.
- `intervals.seconds` has nonempty one-second outcome buckets, retaining the
  60-second window ending at the last outcome. `earlier_outcomes` counts
  outcomes outside that window. Whole-run counters/histograms retain all
  observations. Each bucket also has successful `reconnect_latency` with its
  own sample threshold. `repeat_attempts` counts resolved/cancelled subsequent
  attempts on one logical connector to the same TLS server name and peer IP/port.
  Initial connections to other shards count separately. Extra Fred connections to
  the same address may share a connector.
- `initial_connection_failures_by_stage` separates failures before TLS
  (`dns_tcp_or_pre_tls`), during TLS, and after TLS during Redis initialization
  or registration for standalone clients. A multi-endpoint setup cannot be
  classified reliably from this hook and is explicitly labelled unavailable.
  Fred's asynchronous error events are separately reported
  by error kind; its generic IO/timeout events do not reliably distinguish
  TCP, DNS and established-connection failures. Event counts are not added to
  handshake failures. Detailed TCP-attempt timing/counts are unavailable.
- `tracking_registrations` includes successful initial and recovery BCAST
  registrations; failures have a separate counter. Recovery is asynchronous:
  invalidations during a disconnect or before re-registration may be lost.
  Receiver lag is reported separately. Throughput counts drained messages,
  not keys or writer operations, and TLS collection is outside that hot path.

Responses also record the client, Fred, rustls, AWS-LC wrapper/sys versions,
target architecture, rustc version, configured topology/seeds (without
credentials), workload parameters and `INFO server`
from the first listener when permitted. The server crypto library is not
exposed by Fred/Redis INFO and is recorded as unavailable. Put independently
collected server crypto version, certificate fingerprint, server group policy,
hardware/topology and writer settings in `run_metadata`; these are explicitly
labelled **supplied**, not observed. For multi-node runs collect those details
for every endpoint. TLS policy follows Fred's connector on cluster/sentinel
paths too; integration coverage below is for standalone Redis.

## Transport extension and integration tests

Fred 10.1.0 has a configurable TLS connector but no handshake-completion
observer. The small [connector adapter](transport-observer/src/lib.rs) supplies the
concrete type Fred accepts and calls the unmodified upstream Tokio-Rustls
connector. Cargo pins that implementation to the commit published as 0.26.6.
The adapter starts observation after TCP connection, classifies the returned
TLS result, and accounts for cancellation when the future is dropped.
The provider is constructed explicitly and is not installed process-globally.

The integration suite creates a new CA and RSA certificate for each run. It
checks `CONFIG GET tls-groups`, tests strict classical and hybrid offers with
the identical certificate/suite, incompatible pairs, CA/hostname failures,
plaintext, ordinary TLS/TLS 1.2, session resumption, admin ACL creation,
BCAST delivery and re-registration after both planned and forced reconnects.
It runs isolated local servers; the usage examples above require no server
setup or changes.

```sh
cargo build --locked
cargo test --locked
docker build -f tests/Dockerfile.redis -t bcast-tracking-tls-test:local .
python3 tests/tls_integration.py
```

The test image uses `redis:8.6` as its base and builds a pinned Redis revision
with `tls-groups` support. Test results, observed negotiation and server
build/certificate evidence are written to `target/tls-integration-results.json`.
Temporary containers and CA material are removed at the end.
