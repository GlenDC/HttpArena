use std::{sync::Arc, time::Duration};

use rama::{
    Layer,
    http::{
        Response,
        service::{
            fs::{ServeDir, ServeDirFileIo},
            web::{
                Router,
                extract::{Bytes, Path, Query, State},
                response::{IntoResponse, Json},
            },
        },
        ws::handshake::server::WebSocketAcceptor,
    },
    layer::ConsumeErrLayer,
};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

mod db;
mod gateway;
mod grpc;
mod server;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

struct App {
    dataset: Vec<DatasetItem>,
    db: db::Database,
}

const DATASET_PATH: &str = "/data/dataset.json";
const STATIC_DIR: &str = "/data/static";

fn main() {
    server::run();
}

#[derive(Clone, Copy, Deserialize, Serialize)]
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
struct ProcessedItem<'a> {
    id: i64,
    name: &'a str,
    category: &'a str,
    price: i64,
    quantity: i64,
    active: bool,
    tags: &'a [Box<str>],
    rating: Rating,
    total: i64,
}

#[derive(Serialize)]
struct JsonResponse<T> {
    items: T,
    count: usize,
}

// Serialize each borrowed item directly into Rama's JSON response buffer.
struct Items<I>(I);

impl<I> Serialize for Items<I>
where
    I: Iterator + Clone,
    I::Item: Serialize,
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.clone())
    }
}

fn json_items(items: impl ExactSizeIterator<Item = impl Serialize> + Clone) -> Response {
    Json(JsonResponse {
        count: items.len(),
        items: Items(items),
    })
    .into_response()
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

fn load_dataset() -> Vec<DatasetItem> {
    std::fs::read(DATASET_PATH)
        .ok()
        .and_then(|raw| serde_json::from_slice(&raw).ok())
        .unwrap_or_default()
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
) -> Response {
    let dataset = &state.dataset;
    let m = m.unwrap_or(1);
    json_items(
        dataset[..count.min(dataset.len())]
            .iter()
            .map(|item| ProcessedItem {
                id: item.id,
                name: &item.name,
                category: &item.category,
                price: item.price,
                quantity: item.quantity,
                active: item.active,
                tags: &item.tags,
                rating: item.rating,
                total: item.price * item.quantity * m,
            }),
    )
}

async fn echo(Bytes(body): Bytes) -> rama::bytes::Bytes {
    body
}

#[derive(Deserialize)]
struct Rotation {
    k: usize,
}

async fn round_trip(
    Query(Rotation { k }): Query<Rotation>,
    Json(mut doc): Json<Value>,
) -> Json<Value> {
    fn reorder(value: &mut Value, k: usize) {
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
