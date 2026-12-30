//! Certificates for tests: a group's authority, and the certificates it signs.

#![allow(
    dead_code,
    reason = "each test that includes this file uses a part of it"
)]

use std::fs;
use std::path::{Path, PathBuf};

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};

/// A certificate authority that makes the certificates of the nodes.
pub struct Authority {
    issuer: CertifiedIssuer<'static, KeyPair>,
}

/// The paths of a node's PEM files.
#[derive(Clone, Debug)]
pub struct Files {
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

impl Authority {
    pub fn new(name: &str) -> Self {
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("parameters");
        params.distinguished_name.push(DnType::CommonName, name);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let key = KeyPair::generate().expect("a key");
        Self {
            issuer: CertifiedIssuer::self_signed(params, key).expect("an authority"),
        }
    }

    /// The authority's certificate, PEM.
    pub fn pem(&self) -> String {
        self.issuer.pem()
    }

    /// A certificate and its key (PEM) for a node that answers to the DNS
    /// names `names`, usable to serve and to dial.
    pub fn issue(&self, names: &[&str]) -> (String, String) {
        self.issue_until(names, None)
    }

    /// [`Authority::issue`], ending at `not_after` (Unix seconds) if it is given.
    pub fn issue_until(&self, names: &[&str], not_after: Option<i64>) -> (String, String) {
        let mut params =
            CertificateParams::new(names.iter().map(ToString::to_string).collect::<Vec<_>>())
                .expect("parameters");
        params
            .distinguished_name
            .push(DnType::CommonName, names.first().copied().unwrap_or("node"));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        if let Some(end) = not_after {
            params.not_after = time::OffsetDateTime::from_unix_timestamp(end).expect("a time");
        }
        let key = KeyPair::generate().expect("a key");
        let cert = params
            .signed_by(&key, &*self.issuer)
            .expect("a certificate");
        (cert.pem(), key.serialize_pem())
    }

    /// Write the authority's certificate and a node's certificate and key
    /// into `dir`, as `<name>-ca.pem`, `<name>.pem` and `<name>-key.pem`.
    pub fn write(&self, dir: &Path, name: &str, names: &[&str]) -> Files {
        fs::create_dir_all(dir).expect("a directory");
        let (cert, key) = self.issue(names);
        let files = Files {
            ca: dir.join(format!("{name}-ca.pem")),
            cert: dir.join(format!("{name}.pem")),
            key: dir.join(format!("{name}-key.pem")),
        };
        fs::write(&files.ca, self.pem()).expect("the authority");
        fs::write(&files.cert, cert).expect("the certificate");
        fs::write(&files.key, key).expect("the key");
        files
    }
}
