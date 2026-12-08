use anyhow::{Context, Result, bail, ensure};
use fred::prelude::{Config, ServerConfig};
use rustls::{
    ClientConfig, RootCertStore,
    client::Resumption,
    pki_types::{CertificateDer, pem::PemObject},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_rustls::{TlsConnector, client::HandshakeObserver};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TlsOptions {
    pub enabled: bool,
    pub cacert: Option<String>,
    pub protocols: Option<String>,
    pub groups: Option<String>,
    pub ciphersuites: Option<String>,
    pub provider: Option<String>,
    pub session_resumption: Option<String>,
}

pub struct Transport {
    pub base: Config,
    pub tls: Option<Arc<ClientConfig>>,
    pub requested: TlsOptions,
}

impl Transport {
    pub fn new(url: &str, options: TlsOptions) -> Result<Self> {
        let (scheme, rest) = url
            .split_once("://")
            .context("Redis URL must include a scheme")?;
        let plain_scheme = match scheme {
            "rediss" => "redis",
            "rediss-cluster" => "redis-cluster",
            "rediss-sentinel" => "redis-sentinel",
            "valkeys" => "valkey",
            "valkeys-cluster" => "valkey-cluster",
            "valkeys-sentinel" => "valkey-sentinel",
            other => other,
        };
        let enabled = options.enabled || plain_scheme != scheme;
        let configured = options.cacert.is_some()
            || options.protocols.is_some()
            || options.groups.is_some()
            || options.ciphersuites.is_some()
            || options.provider.is_some()
            || options.session_resumption.is_some();
        ensure!(
            enabled || !configured,
            "TLS settings require --tls / tls.enabled or a rediss:// URL"
        );
        // Avoid Fred's implicit process-global rustls provider while parsing TLS URLs.
        let base = Config::from_url(&format!("{plain_scheme}://{rest}"))
            .map_err(|_| anyhow::anyhow!("invalid Redis URL"))?;
        let tls = if enabled {
            Some(Arc::new(build_config(&options)?))
        } else {
            None
        };
        Ok(Self {
            base,
            tls,
            requested: options,
        })
    }

    pub fn topology(&self) -> Value {
        let endpoint = |server: &fred::types::config::Server| json!({"host": server.host.to_string(), "port": server.port});
        match &self.base.server {
            ServerConfig::Centralized { server } => {
                json!({"kind": "centralized", "endpoint": endpoint(server)})
            }
            ServerConfig::Clustered { hosts, .. } => {
                json!({"kind": "cluster", "seeds": hosts.iter().map(endpoint).collect::<Vec<_>>()})
            }
            ServerConfig::Sentinel {
                hosts,
                service_name,
            } => {
                json!({"kind": "sentinel", "seeds": hosts.iter().map(endpoint).collect::<Vec<_>>(), "service_name": service_name})
            }
        }
    }

    pub fn config(&self, observer: Arc<dyn HandshakeObserver>) -> Config {
        let mut config = self.base.clone();
        if let Some(tls) = &self.tls {
            config.tls = Some(
                TlsConnector::from(tls.clone())
                    .with_handshake_observer(observer)
                    .into(),
            );
        }
        config
    }
}

fn build_config(options: &TlsOptions) -> Result<ClientConfig> {
    ensure!(
        options.provider.as_deref().is_none_or(|p| p == "aws-lc-rs"),
        "unsupported TLS provider; this build supports aws-lc-rs"
    );
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    let versions = match options.protocols.as_deref() {
        None => rustls::DEFAULT_VERSIONS.to_vec(),
        Some("TLSv1.3") => vec![&rustls::version::TLS13],
        Some("TLSv1.2") => vec![&rustls::version::TLS12],
        Some("TLSv1.2:TLSv1.3" | "TLSv1.3:TLSv1.2") => rustls::DEFAULT_VERSIONS.to_vec(),
        Some(value) => bail!("unsupported TLS protocols: {value}"),
    };
    if let Some(groups) = &options.groups {
        ensure!(
            options.protocols.as_deref() == Some("TLSv1.3"),
            "explicit TLS groups require protocols TLSv1.3"
        );
        provider.kx_groups = groups
            .split(':')
            .map(|group| match group {
                "X25519" => Ok(rustls::crypto::aws_lc_rs::kx_group::X25519),
                "X25519MLKEM768" => Ok(rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768),
                _ => bail!("unsupported TLS group: {group}; supported: X25519, X25519MLKEM768"),
            })
            .collect::<Result<Vec<_>>>()?;
    }
    if let Some(suites) = &options.ciphersuites {
        ensure!(
            options.protocols.as_deref() == Some("TLSv1.3"),
            "explicit TLS ciphersuites require protocols TLSv1.3"
        );
        provider.cipher_suites = suites
            .split(':')
            .map(|suite| {
                use rustls::crypto::aws_lc_rs::cipher_suite::*;
                match suite {
                    "TLS_AES_128_GCM_SHA256" => Ok(TLS13_AES_128_GCM_SHA256),
                    "TLS_AES_256_GCM_SHA384" => Ok(TLS13_AES_256_GCM_SHA384),
                    "TLS_CHACHA20_POLY1305_SHA256" => Ok(TLS13_CHACHA20_POLY1305_SHA256),
                    _ => bail!("unsupported TLS 1.3 ciphersuite: {suite}"),
                }
            })
            .collect::<Result<Vec<_>>>()?;
    }
    let mut roots = RootCertStore::empty();
    if let Some(path) = &options.cacert {
        let certs = CertificateDer::pem_file_iter(path).context("failed to read CA PEM file")?;
        for cert in certs {
            roots
                .add(cert.context("invalid CA PEM")?)
                .context("invalid CA certificate")?;
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        let (valid, _) = roots.add_parsable_certificates(native.certs);
        ensure!(
            valid > 0,
            "no usable system CA certificates: {:?}",
            native.errors
        );
    }
    ensure!(!roots.is_empty(), "CA file contains no certificates");
    let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&versions)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    match options.session_resumption.as_deref() {
        None | Some("enabled") => {}
        Some("disabled") => config.resumption = Resumption::disabled(),
        Some(value) => {
            bail!("unsupported TLS session resumption policy: {value}; use enabled or disabled")
        }
    }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plaintext_is_unchanged_and_tls_options_never_silently_enable_tls() {
        assert!(
            Transport::new("redis://localhost:6379/0", TlsOptions::default())
                .unwrap()
                .tls
                .is_none()
        );
        let options = TlsOptions {
            groups: Some("X25519".into()),
            ..Default::default()
        };
        assert!(Transport::new("redis://localhost:6379", options).is_err());
    }

    #[test]
    fn invalid_policies_fail_before_connecting() {
        for options in [
            TlsOptions {
                provider: Some("ring".into()),
                ..Default::default()
            },
            TlsOptions {
                protocols: Some("TLSv1".into()),
                ..Default::default()
            },
            TlsOptions {
                groups: Some("X25519".into()),
                ..Default::default()
            },
            TlsOptions {
                protocols: Some("TLSv1.3".into()),
                groups: Some("typo".into()),
                ..Default::default()
            },
            TlsOptions {
                protocols: Some("TLSv1.3".into()),
                ciphersuites: Some("typo".into()),
                ..Default::default()
            },
        ] {
            assert!(Transport::new("rediss://localhost:6379", options).is_err());
        }
    }
}
