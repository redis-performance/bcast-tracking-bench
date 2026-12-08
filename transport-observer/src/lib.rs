//! Instrument the client connector Fred accepts; upstream owns all TLS I/O.
use rustls::{pki_types::ServerName, ClientConfig};
use std::{io, sync::Arc};
use tokio::net::TcpStream;
pub use upstream::rustls;
pub mod client {
    use super::*;
    pub use upstream::client::TlsStream;
    pub trait HandshakeObserver: Send + Sync {
        fn started(
            &self,
            domain: &ServerName<'_>,
            peer: Option<std::net::SocketAddr>,
        ) -> Box<dyn HandshakeObservation>;
    }
    pub trait HandshakeObservation: Send + Sync + Unpin {
        fn finished(&mut self, result: Result<&rustls::ClientConnection, &io::Error>);
    }
}

#[derive(Clone)]
pub struct TlsConnector {
    inner: upstream::TlsConnector,
    observer: Option<Arc<dyn client::HandshakeObserver>>,
}

impl From<Arc<ClientConfig>> for TlsConnector {
    fn from(config: Arc<ClientConfig>) -> Self {
        Self {
            inner: upstream::TlsConnector::from(config),
            observer: None,
        }
    }
}

impl TlsConnector {
    pub fn with_handshake_observer(mut self, observer: Arc<dyn client::HandshakeObserver>) -> Self {
        self.observer = Some(observer);
        self
    }
    pub fn connect(
        &self,
        domain: ServerName<'static>,
        io: TcpStream,
    ) -> impl std::future::Future<Output = io::Result<client::TlsStream<TcpStream>>> {
        let observation = self
            .observer
            .as_ref()
            .map(|o| o.started(&domain, io.peer_addr().ok()));
        let handshake = self.inner.connect(domain, io);
        async move {
            let result = handshake.await;
            if let Some(mut observation) = observation {
                observation.finished(result.as_ref().map(|stream| stream.get_ref().1));
            }
            result
        }
    }
}
