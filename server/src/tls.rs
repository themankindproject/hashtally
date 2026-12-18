//! TLS on the client port: there is no other way to reach it.
//!
//! The port speaks TLS 1.3 and nothing else (HTTP/1.1 inside), on rustls with
//! ring, AES-128-GCM first and `ChaCha20` after it, the suites of the peer port
//! ([`crate::raft`]'s transport). A connection that does not begin with a TLS
//! handshake, plain HTTP included, is closed at its first bytes; one that offers
//! only TLS 1.2 is refused in the handshake. Callers are not asked for a
//! certificate: they authenticate with a token (see [`crate::auth`]). The server
//! answers every name with its one certificate, which the deployment issues
//! for the names callers use (the group's name and the node's own) under the
//! group's authority, the one callers trust.
//!
//! There is no switch to turn this off, in a flag, the file, the environment
//! or a feature of the build: a node that is not given its certificate and key
//! does not listen (see [`crate::run`]), and the one thing the library does to
//! serve a router is [`serve_on`]. Tests and local development use certificates
//! of an authority made for them (`examples/dev_credentials.rs`).
//!
//! **Certificate and key** are PEM files read at start and looked at again with
//! the tokens (see [`crate::auth`]): a node that is given new files, by the
//! renewal of the certificate or its key, serves the new certificate to the
//! next connection, with no restart; files that do not make a certificate with
//! its key are refused and the old ones stay.
//!
//! **Handshakes** run on tasks of their own, so that a caller that is slow at
//! it holds up nobody else's, each for 5 s at most and 512 at a time; past that
//! a connection is closed unanswered and counted.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use rustls::ServerConfig;
use rustls::crypto::{CryptoProvider, ring};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

use crate::auth::{Auth, Handshake, Watch, What};

/// How long a handshake may take.
const HANDSHAKE: Duration = Duration::from_secs(5);

/// Handshakes under way at once.
const MAX_HANDSHAKES: usize = 512;

/// Finished connections waiting for the server to take them.
const BACKLOG: usize = 128;

/// The crypto provider of both ports: TLS 1.3's two AEAD suites, AES-128-GCM
/// first (every node is of one build, and it is the suite that runs fastest on
/// a CPU with AES instructions).
#[allow(
    deprecated,
    reason = "rustls deprecates its ring provider for lack of post-quantum key exchange, which \
              needs aws-lc; the ports are inside the group's private network, and ring is what \
              the build has"
)]
pub(crate) fn provider() -> Arc<CryptoProvider> {
    let mut provider = ring::default_provider();
    provider.cipher_suites = vec![
        ring::cipher_suite::TLS13_AES_128_GCM_SHA256,
        ring::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
    ];
    Arc::new(provider)
}

/// The certificates of the PEM file `path`; at least one.
pub(crate) fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let found = CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if found.is_empty() {
        return Err(format!("{}: no certificate in the file", path.display()));
    }
    Ok(found)
}

/// The certificate in force: what every handshake is answered with.
struct Current(ArcSwap<CertifiedKey>);

impl fmt::Debug for Current {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Current").finish_non_exhaustive()
    }
}

impl ResolvesServerCert for Current {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.load_full())
    }
}

/// The client port's certificate and key, the TLS configuration built on
/// them, and the files they come from.
pub struct ClientTls {
    acceptor: TlsAcceptor,
    current: Arc<Current>,
    cert: PathBuf,
    key: PathBuf,
    watch: Watch,
}

impl fmt::Debug for ClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientTls")
            .field("cert", &self.cert)
            .finish_non_exhaustive()
    }
}

/// The certificate and key of two PEM files' text, checked to belong together.
fn certified(
    cert: &Path,
    cert_pem: &[u8],
    key: &Path,
    key_pem: &[u8],
) -> Result<CertifiedKey, String> {
    let chain = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", cert.display()))?;
    if chain.is_empty() {
        return Err(format!("{}: no certificate in the file", cert.display()));
    }
    let der =
        PrivateKeyDer::from_pem_slice(key_pem).map_err(|e| format!("{}: {e}", key.display()))?;
    CertifiedKey::from_der(chain, der, &provider())
        .map_err(|e| format!("{} and {}: {e}", cert.display(), key.display()))
}

impl ClientTls {
    /// Read the certificate chain at `cert` and its key at `key` (PEM files) and
    /// build the configuration of the client port.
    ///
    /// # Errors
    ///
    /// A message naming the file that cannot be read or holds none of what it
    /// should, or a key that is not the certificate's.
    pub fn load(cert: &Path, key: &Path) -> Result<Self, String> {
        let files = read_files(cert, key)?;
        let current = Arc::new(Current(ArcSwap::from_pointee(certified(
            cert, &files[0], key, &files[1],
        )?)));
        let mut config = ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| e.to_string())?
            .with_no_client_auth()
            .with_cert_resolver(current.clone());
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            current,
            cert: cert.to_owned(),
            key: key.to_owned(),
            watch: Watch::new(&files),
        })
    }

    /// Read the files again; if they are not what was last read, serve the
    /// certificate they hold from the next connection on. `Ok(true)` when it
    /// changed. Files that do not make a certificate and its key change
    /// nothing and are an error, which is logged (once for as long as it goes
    /// on) and counted.
    ///
    /// # Errors
    ///
    /// The message of what is wrong with the files.
    pub(crate) fn reload(&self, auth: &Auth) -> Result<bool, String> {
        auth.reload_with(
            What::Certificate,
            &self.watch,
            || read_files(&self.cert, &self.key),
            |files| certified(&self.cert, &files[0], &self.key, &files[1]),
            |certified| {
                self.current.0.store(Arc::new(certified));
                Vec::new()
            },
        )
    }

    /// Take connections from `tcp`, hand each its handshake and give the ones that
    /// finish to whoever serves the returned listener. Counts go to `auth`'s
    /// statistics.
    pub(crate) fn listen(&self, tcp: TcpListener, auth: Arc<Auth>) -> io::Result<Listener> {
        let local = tcp.local_addr()?;
        let (send, incoming) = mpsc::channel(BACKLOG);
        let accepting = tokio::spawn(accept_loop(tcp, self.acceptor.clone(), send, auth));
        Ok(Listener {
            local,
            incoming,
            accepting,
        })
    }
}

/// The two files, as read.
fn read_files(cert: &Path, key: &Path) -> Result<Vec<Vec<u8>>, String> {
    [cert, key]
        .into_iter()
        .map(|path| std::fs::read(path).map_err(|e| format!("{}: {e}", path.display())))
        .collect()
}

/// A listener of TLS connections, as `axum::serve` takes it: every one it gives
/// is through its handshake.
#[derive(Debug)]
pub(crate) struct Listener {
    local: SocketAddr,
    incoming: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    accepting: JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

impl axum::serve::Listener for Listener {
    type Io = TlsStream<TcpStream>;
    /// The caller's address: no one reads it, and no line of the log names it.
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.incoming.recv().await {
            Some(accepted) => accepted,
            // The accepting task ended: nothing more will come.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local)
    }
}

/// Accept TCP connections for ever (until the listener is dropped) and give
/// each a task for its handshake.
async fn accept_loop(
    tcp: TcpListener,
    acceptor: TlsAcceptor,
    send: mpsc::Sender<(TlsStream<TcpStream>, SocketAddr)>,
    auth: Arc<Auth>,
) {
    let room = Arc::new(Semaphore::new(MAX_HANDSHAKES));
    loop {
        let accepted = tokio::select! {
            () = send.closed() => return,
            accepted = tcp.accept() => accepted,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(e) => {
                use io::ErrorKind::{ConnectionAborted, ConnectionReset};
                // A connection that was gone before it was taken is nothing;
                // anything else (no file descriptors left, say) is waited out.
                if !matches!(e.kind(), ConnectionAborted | ConnectionReset) {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                continue;
            }
        };
        let Ok(permit) = room.clone().try_acquire_owned() else {
            auth.stats.handshake(Handshake::Shed);
            continue;
        };
        // Answers are small; Nagle's delay would only hold them back.
        let _ = stream.set_nodelay(true);
        let (acceptor, send, auth) = (acceptor.clone(), send.clone(), auth.clone());
        tokio::spawn(async move {
            let handshake = tokio::time::timeout(HANDSHAKE, acceptor.accept(stream)).await;
            drop(permit);
            match handshake {
                Ok(Ok(tls)) => {
                    auth.stats.handshake(Handshake::Done);
                    let _ = send.send((tls, peer)).await;
                }
                Ok(Err(e)) => auth.handshake_failed(Handshake::Failed, &e),
                Err(_) => auth.handshake_failed(
                    Handshake::TimedOut,
                    &io::Error::new(io::ErrorKind::TimedOut, "the handshake took too long"),
                ),
            }
        });
    }
}
