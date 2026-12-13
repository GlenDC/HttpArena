use std::{sync::Arc, time::Duration};

use rama::{
    Layer, Service,
    crypto::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    graceful::WeakScope,
    http::{
        layer::{compression::CompressionLayer, error_handling::ErrorHandlerLayer},
        server::HttpServer,
        service::{
            fs::{ServeDir, ServeDirFileIo},
            web::{
                Router,
                extract::{Bytes, Path, Query, State},
                response::Json,
            },
        },
        ws::handshake::server::WebSocketAcceptor,
    },
    layer::ConsumeErrLayer,
    tcp::server::TcpListener,
    tls::{
        rustls::server::TlsAcceptorLayer,
        server::{ServerAuthData, TlsServerConfig},
    },
};
use serde::{Deserialize, Serialize};

const DATASET_PATH: &str = "/data/dataset.json";
const STATIC_DIR: &str = "/data/static";
const CERT_PATH: &str = "/certs/server.crt";
const KEY_PATH: &str = "/certs/server.key";

#[derive(Deserialize)]
struct Rating {
    score: i64,
    count: i64,
}

#[derive(Deserialize)]
struct DatasetItem {
    id: i64,
    name: Box<str>,
    category: Box<str>,
    price: i64,
    quantity: i64,
    active: bool,
    tags: Box<[Box<str>]>,
    rating: Rating,
}

#[derive(Serialize)]
struct ProcessedRating {
    score: i64,
    count: i64,
}

#[derive(Serialize)]
struct ProcessedItem<'a> {
    id: i64,
    name: &'a str,
    category: &'a str,
    price: i64,
    quantity: i64,
    active: bool,
    tags: &'a [Box<str>],
    rating: ProcessedRating,
    total: i64,
}

#[derive(Serialize)]
struct JsonResponse<'a> {
    items: Vec<ProcessedItem<'a>>,
    count: usize,
}

#[derive(Deserialize)]
struct SumQuery {
    a: Option<i64>,
    b: Option<i64>,
}

#[derive(Deserialize)]
struct JsonQuery {
    m: Option<i64>,
}

#[derive(Deserialize)]
struct JsonPath {
    count: usize,
}

#[derive(Deserialize)]
struct DelayPath {
    ms: u64,
}

type Dataset = &'static [DatasetItem];

fn load_dataset() -> Dataset {
    let items: Vec<DatasetItem> = std::fs::read(DATASET_PATH)
        .ok()
        .and_then(|raw| serde_json::from_slice(&raw).ok())
        .unwrap_or_default();
    // leaked once so responses borrow the items instead of cloning them
    Box::leak(items.into_boxed_slice())
}

fn sum(query: &SumQuery) -> i64 {
    query.a.unwrap_or(0) + query.b.unwrap_or(0)
}

async fn baseline_get(Query(query): Query<SumQuery>) -> String {
    sum(&query).to_string()
}

async fn baseline_post(Query(query): Query<SumQuery>, Bytes(body): Bytes) -> String {
    let body = std::str::from_utf8(&body)
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(0);
    (sum(&query) + body).to_string()
}

async fn delay(Path(DelayPath { ms }): Path<DelayPath>) -> String {
    if ms > 0 {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    ms.to_string()
}

async fn json(
    State(state): State<Arc<App>>,
    Path(JsonPath { count }): Path<JsonPath>,
    Query(JsonQuery { m }): Query<JsonQuery>,
) -> Json<JsonResponse<'static>> {
    let dataset = state.dataset;
    let m = m.unwrap_or(1);
    let items: Vec<_> = dataset[..count.min(dataset.len())]
        .iter()
        .map(|item| ProcessedItem {
            id: item.id,
            name: &item.name,
            category: &item.category,
            price: item.price,
            quantity: item.quantity,
            active: item.active,
            tags: &item.tags,
            rating: ProcessedRating {
                score: item.rating.score,
                count: item.rating.count,
            },
            total: item.price * item.quantity * m,
        })
        .collect();
    let count = items.len();
    Json(JsonResponse { items, count })
}

async fn echo(Bytes(body): Bytes) -> rama::bytes::Bytes {
    body
}

fn load_tls_config() -> Option<TlsServerConfig> {
    let cert_chain = CertificateDer::pem_file_iter(CERT_PATH)
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let key = PrivateKeyDer::from_pem_file(KEY_PATH).ok()?;
    Some(TlsServerConfig::new().with_server_auth(ServerAuthData::new(cert_chain, key)))
}

mod db;
mod gateway;
mod grpc;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

struct App {
    dataset: Dataset,
    db: db::Database,
}

#[derive(Deserialize)]
struct Rotation {
    k: usize,
}

async fn round_trip(
    Query(Rotation { k }): Query<Rotation>,
    Json(mut doc): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    fn reorder(value: &mut serde_json::Value, k: usize) {
        use serde_json::Value;
        match value {
            Value::Array(values) => {
                let n = values.len();
                if n > 1 {
                    values.reverse();
                    values.rotate_right(k % n);
                }
                for v in values {
                    reorder(v, k);
                }
            }
            Value::Object(map) => {
                for v in map.values_mut() {
                    reorder(v, k);
                }
            }
            _ => {}
        }
    }
    reorder(&mut doc, k);
    Json(doc)
}

async fn application(edge: bool, tuned: bool) -> Router<Arc<App>> {
    let mut files = ServeDir::new(STATIC_DIR)
        .with_precompressed_br()
        .with_precompressed_gzip();
    if tuned {
        files = files.with_file_io(ServeDirFileIo::Worker);
    }
    let state = Arc::new(App {
        dataset: load_dataset(),
        db: db::Database::new().await,
    });
    let router = Router::new_with_state(state).with_endpoint_service("/static", files);
    if edge {
        return gateway::routes(router);
    }
    let router = if std::env::var_os("REDIS_URL").is_some() {
        router
            .with_get("/api/items/{id}", db::item)
            .with_post("/api/items/{id}", db::update)
            .with_get("/api/me", db::me)
    } else {
        router
    };
    router
        .with_get("/baseline11", baseline_get)
        .with_post("/baseline11", baseline_post)
        .with_get("/baseline2", baseline_get)
        .with_get("/delay/{ms}", delay)
        .with_get("/json/{count}", json)
        .with_post("/json", round_trip)
        .with_get("/async-db", db::range)
        .with_get("/fortunes", db::fortunes)
        .with_get("/public/baseline", baseline_get)
        .with_get("/public/json/{count}", json)
        .with_post("/benchmark.BenchmarkService/GetSum", grpc::server())
        .with_post("/echo", echo)
        .with_get(
            "/ws",
            ConsumeErrLayer::trace_as_debug()
                .into_layer(WebSocketAcceptor::new().into_echo_service()),
        )
}

fn main() {
    let tuned = std::env::var_os("RAMA_TUNED").is_some();
    let edge = std::env::var_os("RAMA_EDGE").is_some();
    let runtime = if tuned {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    }
    .enable_all()
    .build()
    .unwrap();
    let router = Arc::new(runtime.block_on(application(edge, tuned)));
    let tls = load_tls_config();
    assert!(!edge || tls.is_some(), "edge requires certificates");

    let mut ports = vec![];
    if !edge {
        ports.extend([8080, 8082]);
    }
    if tls.is_some() {
        if !edge {
            ports.push(8081);
        }
        ports.push(8443);
    }
    // Only the edge should be able to reach the authenticated backend.
    let host = if std::env::var_os("RAMA_BACKEND").is_some() {
        "127.0.0.1"
    } else {
        "0.0.0.0"
    };
    let sockets: Vec<_> = ports
        .into_iter()
        .map(|port| {
            let socket = std::net::TcpListener::bind((host, port)).unwrap();
            (port, socket)
        })
        .collect();
    let workers = if tuned {
        std::thread::available_parallelism().unwrap().get()
    } else {
        1
    };
    std::thread::scope(|scope| {
        let mut handles = vec![runtime.handle().clone()];
        for _ in 1..workers {
            let router = router.clone();
            let tls = tls.clone();
            let sockets = &sockets;
            let worker = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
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
    sockets: &[(u16, std::net::TcpListener)],
    quic_workers: Vec<tokio::runtime::Handle>,
) {
    let app = Arc::new((CompressionLayer::new(), ErrorHandlerLayer::new()).into_layer(router));
    let scope = WeakScope::detached();
    let mut tasks = tokio::task::JoinSet::new();
    for (port, socket) in sockets {
        let listener =
            TcpListener::try_from_std_tcp_listener(socket.try_clone().unwrap(), scope.clone())
                .unwrap();
        match port {
            8080 => {
                tasks.spawn(listener.serve(HttpServer::auto(scope.clone()).service(app.clone())))
            }
            8082 => {
                tasks.spawn(listener.serve(HttpServer::new_h2(scope.clone()).service(app.clone())))
            }
            8081 => {
                let h1 = HttpServer::new_http1(scope.clone()).service(app.clone());
                let accept = TlsAcceptorLayer::new(tls.clone().unwrap().with_alpn_http_1());
                tasks.spawn(listener.serve(accept.into_layer(h1)))
            }
            8443 => {
                let h2 = HttpServer::new_h2(scope.clone()).service(app.clone());
                let accept = TlsAcceptorLayer::new(tls.clone().unwrap().with_alpn_http_2());
                tasks.spawn(listener.serve(accept.into_layer(h2)))
            }
            _ => unreachable!(),
        };
    }

    // One endpoint owns the UDP socket and dispatches incoming QUIC connections.
    if !quic_workers.is_empty()
        && let Some(tls) = tls
    {
        use rama::{
            net::tls::ApplicationProtocol,
            quic::{Endpoint, ServerConfig, TransportConfig, tls::TlsOptions},
        };
        let server = HttpServer::new_http3(scope.clone());
        let mut transport = TransportConfig::default();
        server.http3().configure_transport(&mut transport).unwrap();
        let tls = tls.with_alpn([ApplicationProtocol::HTTP_3].into_iter().collect());
        let mut config = ServerConfig::try_from_rama_tls(&tls, TlsOptions::default()).unwrap();
        config.set_transport_config(Arc::new(transport));
        let ep = Endpoint::build(scope)
            .with_server_config(config)
            .bind_address("[::]:8443".parse::<std::net::SocketAddr>().unwrap())
            .await
            .unwrap();
        let svc = server.service(app);
        tasks.spawn(async move {
            let mut workers = quic_workers.iter().cycle();
            while let Some(incoming) = ep.accept().await {
                let svc = svc.clone();
                workers.next().unwrap().spawn(async move {
                    if let Ok(conn) = incoming.await {
                        let _ = svc.serve(conn).await;
                    }
                });
            }
        });
    }
    panic!("listener exited: {:?}", tasks.join_next().await);
}
