//! Credentials for running a node on your own machine: an authority, a
//! certificate for `localhost` and the loopback addresses signed by it, and a
//! tokens file with two tokens for each role.
//!
//! ```text
//! cargo run --example dev_credentials -- DIR
//! hashtally-server --dir catalog --listen 127.0.0.1:8080 \
//!     --tls-cert DIR/node.pem --tls-key DIR/node-key.pem --tokens DIR/tokens
//! ```
//!
//! writes `ca.pem` (what a client trusts), `node.pem` and `node-key.pem` (what
//! the node serves) and `tokens` (what the node reads; a client takes the one
//! of its role from it). Everything is made fresh each time, for a local run;
//! none of it belongs on a node that people use: a deployment has its own
//! authority and its own tokens (see the Security section of the README).

use std::fmt::Write as _;
use std::path::Path;

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use ring::rand::{SecureRandom, SystemRandom};

/// The roles a node's tokens are for.
const ROLES: [&str; 4] = ["search", "write", "admin", "metrics"];

/// A token: 43 characters of the URL-safe alphabet, 256 bits.
fn token(random: &SystemRandom) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut bytes = [0u8; 43];
    random.fill(&mut bytes).expect("random bytes");
    bytes
        .iter()
        .map(|b| char::from(ALPHABET[usize::from(b & 63)]))
        .collect()
}

/// Write `text` to `path`, readable by the owner alone where there are owners.
fn put(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn main() {
    let Some(dir) = std::env::args().nth(1) else {
        eprintln!("usage: dev_credentials DIR");
        std::process::exit(2);
    };
    let dir = Path::new(&dir);
    std::fs::create_dir_all(dir).expect("the directory");

    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params
        .distinguished_name
        .push(DnType::CommonName, "hashtally development authority");
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let authority = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();

    let mut params = CertificateParams::new(vec![
        "localhost".to_owned(),
        "127.0.0.1".to_owned(),
        "::1".to_owned(),
    ])
    .unwrap();
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    // OpenSSL's strict verification, which Python 3.13 and later turn on, wants
    // the certificate to say which key signed it.
    params.use_authority_key_identifier_extension = true;
    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, &authority).unwrap();

    let random = SystemRandom::new();
    let mut tokens =
        String::from("# ROLE TOKEN: two tokens at most for each role, one at least.\n");
    for role in ROLES {
        for _ in 0..2 {
            let _ = writeln!(tokens, "{role} {}", token(&random));
        }
    }
    put(&dir.join("ca.pem"), &authority.pem());
    put(&dir.join("node.pem"), &cert.pem());
    put(&dir.join("node-key.pem"), &key.serialize_pem());
    put(&dir.join("tokens"), &tokens);
    println!(
        "wrote ca.pem, node.pem, node-key.pem and tokens to {}",
        dir.display()
    );
}
