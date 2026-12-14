//! Dedicated mutually authenticated Raft listener for non-loopback peers.
//! The client and operator HTTP routes never pass through this service.

use std::{
    collections::BTreeMap, io::ErrorKind, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{Extension, Router};
use clap::Args;
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use openraft::BasicNode;
use rustls::{
    ClientConfig, DigitallySignedStruct, Error as TlsError, RootCertStore, ServerConfig,
    SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        verify_server_name,
    },
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject},
    server::{ParsedCertificate, WebPkiClientVerifier},
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};
use tokio_rustls::TlsAcceptor;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONNECTIONS: usize = 64;

#[derive(Debug, Default, Args)]
pub(super) struct TransportArgs {
    /// Listen here for encrypted peer RPCs. Defaults to this node's catalog address.
    #[arg(long)]
    peer_bind: Option<SocketAddr>,
    /// PEM roots of the dedicated cluster CA. Requires a certificate and key.
    #[arg(long)]
    tls_ca: Option<PathBuf>,
    /// PEM chain with `clientAuth`, `serverAuth`, advertised IP and DNS `node-N.emberlog`.
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// PEM private key matching the leaf certificate.
    #[arg(long)]
    tls_key: Option<PathBuf>,
}

pub(super) type Clients = BTreeMap<u64, reqwest::Client>;

pub(super) struct Transport {
    pub client: Clients,
    pub server: Option<PeerServer>,
}

pub(super) struct PeerServer {
    listener: TcpListener,
    acceptor: TlsAcceptor,
    names: Arc<Identities>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PeerId(pub u64);

fn client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
}

impl TransportArgs {
    pub fn enabled(&self) -> bool {
        self.peer_bind.is_some()
            || self.tls_ca.is_some()
            || self.tls_cert.is_some()
            || self.tls_key.is_some()
    }

    pub async fn prepare(
        &self,
        advertised: SocketAddr,
        id: u64,
        members: &BTreeMap<u64, BasicNode>,
    ) -> Result<Transport> {
        let names = Arc::new(Identities::new(members)?);
        ensure!(
            members
                .get(&id)
                .is_some_and(|n| n.addr == advertised.to_string()),
            "advertised peer address does not match node ID"
        );
        if !self.enabled() {
            for member in members.values() {
                ensure!(
                    member.addr.parse::<SocketAddr>()?.ip().is_loopback(),
                    "all non-loopback peers require mutual TLS"
                );
            }
            let local = client().build()?;
            return Ok(Transport {
                client: members.keys().map(|id| (*id, local.clone())).collect(),
                server: None,
            });
        }

        let (Some(ca), Some(cert), Some(key)) = (&self.tls_ca, &self.tls_cert, &self.tls_key)
        else {
            anyhow::bail!("peer TLS requires --tls-ca, --tls-cert and --tls-key together");
        };
        let bind = self.peer_bind.unwrap_or(advertised);
        ensure!(bind.port() != 0, "the peer listener needs a fixed port");

        let mut roots = RootCertStore::empty();
        for root in CertificateDer::pem_file_iter(ca).context("reading --tls-ca")? {
            roots.add(root?)?;
        }
        let roots = Arc::new(roots);
        let chain = CertificateDer::pem_file_iter(cert)
            .context("reading --tls-cert")?
            .collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(key).context("reading --tls-key")?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let inbound =
            WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build()?;
        let outbound =
            WebPkiServerVerifier::builder_with_provider(roots, provider.clone()).build()?;
        // Fail startup on the wrong key, node, chain, validity or EKU instead
        // of bootstrapping a voter that cannot participate in a quorum.
        let leaf = chain.first().context("missing --tls-cert leaf")?;
        ensure!(
            names.identify(leaf)?.0 == id,
            "TLS certificate belongs to another node"
        );
        let now = UnixTime::now();
        inbound.verify_client_cert(leaf, &chain[1..], now)?;
        outbound.verify_server_cert(leaf, &chain[1..], &advertised.ip().into(), &[], now)?;

        let mut clients = BTreeMap::new();
        for &target in members.keys() {
            let verifier = PinnedServer {
                verifier: outbound.clone(),
                names: names.clone(),
                target,
            };
            let config = ClientConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_client_auth_cert(chain.clone(), key.clone_key())?;
            clients.insert(
                target,
                client()
                    .https_only(true)
                    .tls_backend_preconfigured(config)
                    .build()?,
            );
        }
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(inbound)
            .with_single_cert(chain, key)?;
        let server = PeerServer {
            listener: TcpListener::bind(bind)
                .await
                .with_context(|| format!("binding Raft peer listener {bind}"))?,
            acceptor: TlsAcceptor::from(Arc::new(config)),
            names,
        };
        Ok(Transport {
            client: clients,
            server: Some(server),
        })
    }
}

// A single CA may sign all nodes, and several processes can share an IP.
// Require a unique DNS identity within the catalog in addition to the IP SAN.
#[derive(Debug)]
struct Identities(BTreeMap<u64, (ServerName<'static>, ServerName<'static>)>);

impl Identities {
    fn new(members: &BTreeMap<u64, BasicNode>) -> Result<Self> {
        let mut names = BTreeMap::new();
        for (&id, node) in members {
            let dns = ServerName::try_from(format!("node-{id}.emberlog"))?;
            let address: SocketAddr = node.addr.parse()?;
            names.insert(id, (dns, address.ip().into()));
        }
        Ok(Self(names))
    }

    fn identify(&self, leaf: &CertificateDer<'_>) -> Result<PeerId, TlsError> {
        let cert = ParsedCertificate::try_from(leaf)?;
        let mut matched = self
            .0
            .iter()
            .filter(|(_, (dns, _))| verify_server_name(&cert, dns).is_ok());
        let Some((&id, (_, ip))) = matched.next() else {
            return Err(TlsError::General(
                "unknown Raft certificate identity".into(),
            ));
        };
        if matched.next().is_some() {
            return Err(TlsError::General(
                "ambiguous Raft certificate identity".into(),
            ));
        }
        verify_server_name(&cert, ip)?;
        Ok(PeerId(id))
    }
}

// Always delegate chain, endpoint and signature validation to rustls. This
// verifier only adds the target ID check before any RPC bytes can be sent.
#[derive(Debug)]
struct PinnedServer {
    verifier: Arc<WebPkiServerVerifier>,
    names: Arc<Identities>,
    target: u64,
}

impl ServerCertVerifier for PinnedServer {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        let verified = self.verifier.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )?;
        if self.names.identify(end_entity)?.0 != self.target {
            return Err(TlsError::General("unexpected Raft peer ID".into()));
        }
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.verifier.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.verifier.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier.supported_verify_schemes()
    }
}

impl PeerServer {
    pub async fn serve(self, router: Router) -> Result<()> {
        // Dropping the service drops the set and aborts its connections.
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                Some(result) = tasks.join_next() => {
                    if let Err(error) = result? {
                        tracing::debug!(%error, "peer connection closed");
                    }
                }
                accepted = self.listener.accept(), if tasks.len() < MAX_CONNECTIONS => {
                    let stream = match accepted {
                        Ok((stream, _)) => stream,
                        Err(e) if matches!(e.kind(), ErrorKind::ConnectionAborted
                            | ErrorKind::ConnectionReset | ErrorKind::Interrupted) => continue,
                        Err(e) => return Err(e.into()),
                    };
                    let acceptor = self.acceptor.clone();
                    let names = self.names.clone();
                    let app = router.clone();
                    tasks.spawn(async move {
                        stream.set_nodelay(true)?;
                        let tls = timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await??;
                        let leaf = tls.get_ref().1.peer_certificates()
                            .and_then(|certs| certs.first()).context("missing peer certificate")?;
                        let id = names.identify(leaf)?;
                        let service = TowerToHyperService::new(app.layer(Extension(id)));
                        http1::Builder::new()
                            .timer(TokioTimer::new())
                            .header_read_timeout(Duration::from_secs(15))
                            .serve_connection(TokioIo::new(tls), service).await?;
                        Ok::<_, anyhow::Error>(())
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn partial_credentials_and_unencrypted_remote_peers_are_rejected() {
        let local: SocketAddr = "127.0.0.1:4101".parse().unwrap();
        let mut catalog = BTreeMap::from([(1, BasicNode::new(local.to_string()))]);
        let partial = TransportArgs {
            peer_bind: Some(local),
            ..TransportArgs::default()
        };
        assert!(partial.prepare(local, 1, &catalog).await.is_err());
        catalog.insert(2, BasicNode::new("192.0.2.1:4102"));
        assert!(
            TransportArgs::default()
                .prepare(local, 1, &catalog)
                .await
                .is_err()
        );
    }
}
