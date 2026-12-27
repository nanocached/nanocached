#![cfg(feature = "tls")]

use std::sync::Arc;

use nanocached::{NanocachedClient, Options};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::rustls::crypto::{aws_lc_rs, CryptoProvider};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{CipherSuite, ServerConfig};
use tokio_rustls::TlsAcceptor;

const CA_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/tls-test-ca.pem"
);
const SERVER_CERT_PEM: &str = include_str!("fixtures/tls-test-server.pem");
const SERVER_KEY_PEM: &str = include_str!("fixtures/tls-test-server-key.pem");

fn acceptor() -> TlsAcceptor {
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut SERVER_CERT_PEM.as_bytes())
            .map(|cert| cert.unwrap())
            .collect();
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut SERVER_KEY_PEM.as_bytes())
        .unwrap()
        .unwrap();
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

async fn connect_and_report_cipher_suite() -> CipherSuite {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut stream = acceptor().accept(tcp).await.unwrap();
        while stream.read_u8().await.unwrap() != b'\n' {}
        stream.write_all(b"OnT\n").await.unwrap();
        stream.flush().await.unwrap();
        let (_, connection) = stream.get_ref();
        connection.negotiated_cipher_suite().unwrap().suite()
    });

    let options = Options::new()
        .addresses([("127.0.0.1", port)])
        .tls(true)
        .ca(CA_PATH);
    let client = NanocachedClient::connect(options).await.unwrap();
    let suite = server.await.unwrap();
    client.close().await;
    suite
}

#[tokio::test]
async fn tls_connects_with_two_providers_compiled_in_and_uses_an_installed_one() {
    assert!(CryptoProvider::get_default().is_none());
    connect_and_report_cipher_suite().await;

    let only_suite = CipherSuite::TLS13_CHACHA20_POLY1305_SHA256;
    let mut provider = aws_lc_rs::default_provider();
    provider
        .cipher_suites
        .retain(|suite| suite.suite() == only_suite);
    provider.install_default().unwrap();

    assert_eq!(connect_and_report_cipher_suite().await, only_suite);
}
