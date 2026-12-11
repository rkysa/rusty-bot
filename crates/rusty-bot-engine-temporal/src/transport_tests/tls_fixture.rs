//! Test-only certificates and an HTTP/2 gateway to a disposable local Temporal frontend.

use http_body_util::{BodyExt, Empty, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    client::conn::http2 as upstream,
    server::conn::http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    collections::BTreeSet,
    fs,
    net::SocketAddr,
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use temporalio_client::{ClientTlsOptions, TlsOptions};
use tokio::{
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        RootCertStore, ServerConfig,
        crypto::ring,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::WebPkiClientVerifier,
    },
};

const CONFIG: &str = "\
[req]
distinguished_name = dn
[dn]
[ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
[server]
basicConstraints = CA:FALSE
extendedKeyUsage = serverAuth
subjectAltName = IP:127.0.0.1
[client]
basicConstraints = CA:FALSE
extendedKeyUsage = clientAuth
";

pub(super) struct TestPki {
    ca: Vec<u8>,
    unrelated_ca: Vec<u8>,
    server_cert: Vec<u8>,
    server_key: Vec<u8>,
    client: ClientTlsOptions,
}

impl TestPki {
    pub(super) fn issue() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::write(root.join("test.cnf"), CONFIG).unwrap();
        for ca in ["ca", "unrelated"] {
            openssl(
                root,
                &[
                    "req",
                    "-config",
                    "test.cnf",
                    "-extensions",
                    "ca",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-subj",
                    &format!("/CN=Rusty Bot fixture {ca}"),
                    "-days",
                    "1",
                    "-set_serial",
                    "1",
                    "-keyout",
                    &format!("{ca}.key"),
                    "-out",
                    &format!("{ca}.pem"),
                ],
            );
        }
        for (role, serial) in [("server", "2"), ("client", "3")] {
            let key = format!("{role}.key");
            openssl(
                root,
                &[
                    "req",
                    "-config",
                    "test.cnf",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-subj",
                    &format!("/CN=Rusty Bot fixture {role}"),
                    "-keyout",
                    &key,
                    "-out",
                    "leaf.csr",
                ],
            );
            openssl(
                root,
                &[
                    "x509",
                    "-req",
                    "-in",
                    "leaf.csr",
                    "-CA",
                    "ca.pem",
                    "-CAkey",
                    "ca.key",
                    "-set_serial",
                    serial,
                    "-days",
                    "1",
                    "-extfile",
                    "test.cnf",
                    "-extensions",
                    role,
                    "-out",
                    &format!("{role}.pem"),
                ],
            );
        }
        let read = |name| fs::read(root.join(name)).unwrap();
        Self {
            ca: read("ca.pem"),
            unrelated_ca: read("unrelated.pem"),
            server_cert: read("server.pem"),
            server_key: read("server.key"),
            client: ClientTlsOptions::builder()
                .client_cert(read("client.pem"))
                .client_private_key(read("client.key"))
                .build(),
        }
    }

    pub(super) fn client_tls(
        &self,
        mtls: bool,
        trust_server: bool,
        domain: Option<&str>,
    ) -> TlsOptions {
        TlsOptions::builder()
            .server_root_ca_cert(if trust_server {
                self.ca.clone()
            } else {
                self.unrelated_ca.clone()
            })
            .maybe_client_tls_options(mtls.then(|| self.client.clone()))
            .maybe_domain(domain.map(str::to_owned))
            .build()
    }

    pub(super) fn server_tls(&self, require_client: bool) -> ServerConfig {
        let provider = Arc::new(ring::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap();
        let builder = if require_client {
            let mut roots = RootCertStore::empty();
            roots
                .add(CertificateDer::from_pem_slice(&self.ca).unwrap())
                .unwrap();
            builder.with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                    .build()
                    .unwrap(),
            )
        } else {
            builder.with_no_client_auth()
        };
        let mut server = builder
            .with_single_cert(
                vec![CertificateDer::from_pem_slice(&self.server_cert).unwrap()],
                PrivateKeyDer::from_pem_slice(&self.server_key).unwrap(),
            )
            .unwrap();
        server.alpn_protocols = vec![b"h2".to_vec()];
        server
    }
}

fn openssl(dir: &Path, args: &[&str]) {
    let output = Command::new("openssl")
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .current_dir(dir)
        .args(args)
        .output()
        .expect("install OpenSSL to run the local Temporal TLS tests");
    assert!(
        output.status.success(),
        "test certificate setup failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

pub(super) struct Gateway {
    pub(super) address: SocketAddr,
    pub(super) admitted: Arc<Mutex<BTreeSet<String>>>,
    task: JoinHandle<()>,
}

impl Gateway {
    pub(super) async fn start(
        backend: SocketAddr,
        tls: ServerConfig,
        bearer: Option<&'static str>,
    ) -> Self {
        assert!(
            backend.ip().is_loopback(),
            "test gateway only connects to loopback"
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(tls));
        let admitted = Arc::new(Mutex::new(BTreeSet::new()));
        let calls = admitted.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    connected = listener.accept() => {
                        let (stream, _) = connected.unwrap();
                        let acceptor = acceptor.clone();
                        let calls = calls.clone();
                        connections.spawn(async move {
                            if let Ok(Ok(tls)) = timeout(Duration::from_secs(5), acceptor.accept(stream)).await {
                                forward(tls, backend, bearer, calls).await;
                            }
                        });
                    }
                    result = connections.join_next(), if !connections.is_empty() => {
                        result.unwrap().unwrap();
                    }
                }
            }
        });
        Self {
            address,
            admitted,
            task,
        }
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type ProxyBody = UnsyncBoxBody<Bytes, hyper::Error>;

async fn forward(
    stream: tokio_rustls::server::TlsStream<TcpStream>,
    backend: SocketAddr,
    bearer: Option<&'static str>,
    admitted: Arc<Mutex<BTreeSet<String>>>,
) {
    let Ok(socket) = TcpStream::connect(backend).await else {
        return;
    };
    let Ok((sender, upstream)) =
        upstream::handshake(TokioExecutor::new(), TokioIo::new(socket)).await
    else {
        return;
    };
    let service = service_fn(move |mut request: Request<Incoming>| {
        let mut sender = sender.clone();
        let admitted = admitted.clone();
        async move {
            // Never forward credentials to the plaintext test frontend.
            let supplied = request.headers_mut().remove(hyper::header::AUTHORIZATION);
            if bearer
                .is_some_and(|expected| supplied.as_ref().is_none_or(|actual| actual != expected))
            {
                return Ok::<Response<ProxyBody>, hyper::Error>(
                    Response::builder()
                        .header("content-type", "application/grpc")
                        .header("grpc-status", "16") // UNAUTHENTICATED
                        .body(
                            Empty::<Bytes>::new()
                                .map_err(|never| match never {})
                                .boxed_unsync(),
                        )
                        .unwrap(),
                );
            }
            let path = request.uri().path_and_query().expect("gRPC path");
            admitted.lock().unwrap().insert(path.path().to_owned());
            *request.uri_mut() = format!("http://{backend}{path}").parse().unwrap();
            sender
                .send_request(request)
                .await
                .map(|reply| reply.map(BodyExt::boxed_unsync))
        }
    });
    tokio::select! {
        _ = upstream => (),
        _ = http2::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service) => (),
    }
}
