use std::{
    net::{SocketAddr, TcpListener as StdTcpListener},
    sync::Arc,
    thread,
};

use rama::{
    Layer, Service,
    crypto::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    graceful::WeakScope,
    http::{
        layer::{compression::CompressionLayer, error_handling::ErrorHandlerLayer},
        server::HttpServer,
        service::web::Router,
    },
    net::{address::SocketAddress, tls::ApplicationProtocol},
    quic::{Endpoint, ServerConfig, TransportConfig, tls::TlsOptions},
    tcp::server::TcpListener,
    tls::{
        rustls::server::TlsAcceptorLayer,
        server::{ServerAuthData, TlsServerConfig},
    },
};
use tokio::{
    runtime::{Builder, Handle},
    task::JoinSet,
};

use super::{App, application};

const CERT_PATH: &str = "/certs/server.crt";
const KEY_PATH: &str = "/certs/server.key";

const HTTP: SocketAddress = SocketAddress::default_ipv4(8080);
const BACKEND: SocketAddress = SocketAddress::local_ipv4(8080);
const HTTPS: SocketAddress = SocketAddress::default_ipv4(8081);
const H2C: SocketAddress = SocketAddress::default_ipv4(8082);
const H2: SocketAddress = SocketAddress::default_ipv4(8443);
const H3: SocketAddress = SocketAddress::default_ipv6(8443);
const BACKEND_H2C: SocketAddress = SocketAddress::local_ipv4(8082);

// The tuned workers share one accept queue per port. Bind before starting
// them, then register a clone with Rama in each worker's Tokio runtime.
struct Listeners {
    cleartext: Option<StdTcpListener>,
    h2c: Option<StdTcpListener>,
    https: Option<StdTcpListener>,
    h2: Option<StdTcpListener>,
}

pub fn run() {
    let tuned = std::env::var_os("RAMA_TUNED").is_some();
    let edge = std::env::var_os("RAMA_EDGE").is_some();
    let runtime = if tuned {
        Builder::new_current_thread()
    } else {
        Builder::new_multi_thread()
    }
    .enable_all()
    .build()
    .unwrap();
    let router = Arc::new(runtime.block_on(application(edge, tuned)));
    let tls = load_tls_config();
    assert!(!edge || tls.is_some(), "edge requires certificates");

    let backend = std::env::var_os("RAMA_BACKEND").is_some();
    let bind = |addr: SocketAddress| {
        StdTcpListener::bind(SocketAddr::from(addr)).expect("bind TCP listener")
    };
    let sockets = Listeners {
        cleartext: (!edge).then(|| bind(if backend { BACKEND } else { HTTP })),
        h2c: (!edge).then(|| bind(if backend { BACKEND_H2C } else { H2C })),
        https: (!edge && tls.is_some()).then(|| bind(HTTPS)),
        h2: tls.as_ref().map(|_| bind(H2)),
    };
    let workers = if tuned {
        thread::available_parallelism().unwrap().get()
    } else {
        1
    };
    thread::scope(|scope| {
        let mut handles = vec![runtime.handle().clone()];
        for _ in 1..workers {
            let router = router.clone();
            let tls = tls.clone();
            let sockets = &sockets;
            let worker = Builder::new_current_thread().enable_all().build().unwrap();
            handles.push(worker.handle().clone());
            scope.spawn(move || {
                worker.block_on(serve(router, tls, sockets, vec![]));
            });
        }
        runtime.block_on(serve(router, tls, &sockets, handles));
    });
}

async fn serve(
    router: Arc<Router<Arc<App>>>,
    tls: Option<TlsServerConfig>,
    sockets: &Listeners,
    quic_workers: Vec<Handle>,
) {
    let app = Arc::new((CompressionLayer::new(), ErrorHandlerLayer::new()).into_layer(router));
    // HttpArena stops the container between runs. No drain phase is needed.
    let scope = WeakScope::detached();
    let mut tasks = JoinSet::new();
    let listener = |socket: &StdTcpListener| {
        TcpListener::try_from_std_tcp_listener(socket.try_clone().unwrap(), scope.clone())
            .expect("register TCP listener")
    };
    if let Some(socket) = &sockets.cleartext {
        let auto = HttpServer::auto(scope.clone()).service(app.clone());
        tasks.spawn(listener(socket).serve(auto));
    }
    let h2 = HttpServer::new_h2(scope.clone()).service(app.clone());
    if let Some(socket) = &sockets.h2c {
        tasks.spawn(listener(socket).serve(h2.clone()));
    }
    if let Some(tls) = &tls {
        if let Some(socket) = &sockets.https {
            let h1 = HttpServer::new_http1(scope.clone()).service(app.clone());
            let accept = TlsAcceptorLayer::new(tls.clone().with_alpn_http_1());
            tasks.spawn(listener(socket).serve(accept.into_layer(h1)));
        }
        if let Some(socket) = &sockets.h2 {
            let accept = TlsAcceptorLayer::new(tls.clone().with_alpn_http_2());
            tasks.spawn(listener(socket).serve(accept.into_layer(h2)));
        }
    }

    // One endpoint owns the UDP socket and dispatches incoming QUIC connections.
    if !quic_workers.is_empty()
        && let Some(tls) = tls
    {
        let server = HttpServer::new_http3(scope.clone());
        let mut transport = TransportConfig::default();
        server.http3().configure_transport(&mut transport).unwrap();
        let tls = tls.with_alpn([ApplicationProtocol::HTTP_3].into_iter().collect());
        let mut config = ServerConfig::try_from_rama_tls(&tls, TlsOptions::default()).unwrap();
        config.set_transport_config(Arc::new(transport));
        let ep = Endpoint::build(scope.clone())
            .with_server_config(config)
            .bind_address(H3)
            .await
            .unwrap();
        let svc = server.service(app);
        if quic_workers.len() == 1 {
            tasks.spawn(ep.serve(scope, svc));
        } else {
            // Tuned workers have independent runtimes. Dispatch each handshake
            // and its connection together so the work stays on one worker.
            tasks.spawn(async move {
                for worker in quic_workers.iter().cycle() {
                    let Some(incoming) = ep.accept().await else {
                        break;
                    };
                    let svc = svc.clone();
                    worker.spawn(async move {
                        if let Ok(conn) = incoming.await {
                            let _ = svc.serve(conn).await;
                        }
                    });
                }
            });
        }
    }
    panic!("listener exited: {:?}", tasks.join_next().await);
}

fn load_tls_config() -> Option<TlsServerConfig> {
    let cert_chain = CertificateDer::pem_file_iter(CERT_PATH)
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let key = PrivateKeyDer::from_pem_file(KEY_PATH).ok()?;
    Some(TlsServerConfig::new().with_server_auth(ServerAuthData::new(cert_chain, key)))
}
