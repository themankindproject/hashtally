//! The TLS of the peer port: mutual, under the group's own authority.
//!
//! Both ends present a certificate and both check the other's against the
//! authority's (`--peer-ca`), whether they dial or accept: a connection from
//! anything that the group's authority did not sign is refused in the
//! handshake, before a byte of the protocol. TLS 1.3 only, on ring, with
//! AES-128-GCM first (every node of the group is a machine of the same
//! build, so there is no one to be compatible with, and it is the suite
//! that runs fastest on a CPU with AES instructions) and `ChaCha20` after it.
//!
//! The name a node checks a certificate for is one for the whole group
//! (`--peer-name`, `hashtally-peer` unless told otherwise), not the address it
//! was dialed at: the certificates need no address, and a node can move.

use std::path::Path;
use std::sync::Arc;

use rustls::crypto::{CryptoProvider, ring};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// What a node needs to speak TLS to its peers: to accept, to dial, and the
/// name a dialed peer's certificate must carry.
#[derive(Clone)]
pub(crate) struct Tls {
    pub(crate) acceptor: TlsAcceptor,
    pub(crate) connector: TlsConnector,
    pub(crate) name: ServerName<'static>,
}

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tls")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

#[allow(
    deprecated,
    reason = "rustls deprecates its ring provider for lack of post-quantum key exchange, which needs aws-lc; \
              the peer port is inside the group's private network, and ring is what the build has"
)]
pub(crate) fn provider() -> Arc<CryptoProvider> {
    let mut provider = ring::default_provider();
    provider.cipher_suites = vec![
        ring::cipher_suite::TLS13_AES_128_GCM_SHA256,
        ring::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
    ];
    Arc::new(provider)
}

fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let found = CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if found.is_empty() {
        return Err(format!("{}: no certificate in the file", path.display()));
    }
    Ok(found)
}

impl Tls {
    /// Read the authority at `ca`, this node's certificate chain at `cert`
    /// and its key at `key`, all PEM, and build both configurations.
    ///
    /// # Errors
    ///
    /// A message naming the file that cannot be read or holds none of what it
    /// should, a key that does not belong to the certificate, a name that is
    /// not a DNS name.
    pub(crate) fn load(ca: &Path, cert: &Path, key: &Path, name: &str) -> Result<Self, String> {
        let mut roots = RootCertStore::empty();
        for root in certificates(ca)? {
            roots
                .add(root)
                .map_err(|e| format!("{}: {e}", ca.display()))?;
        }
        let roots = Arc::new(roots);
        let chain = certificates(cert)?;
        let key =
            PrivateKeyDer::from_pem_file(key).map_err(|e| format!("{}: {e}", key.display()))?;
        let provider = provider();
        let versions = &[&rustls::version::TLS13];

        let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(|e| format!("{}: {e}", ca.display()))?;
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(versions)
            .map_err(|e| e.to_string())?
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(|e| format!("{}: {e}", cert.display()))?;
        let client = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(|e| format!("{}: {e}", cert.display()))?;
        let name = ServerName::try_from(name.to_owned())
            .map_err(|e| format!("--peer-name {name:?}: {e}"))?;
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(server)),
            connector: TlsConnector::from(Arc::new(client)),
            name,
        })
    }
}
