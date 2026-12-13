use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use askama::Template;
use deadpool_postgres::{Manager, Pool};
use rama::{
    error::BoxError,
    http::{
        Request, Response, StatusCode,
        service::web::{
            extract::{Path, Query, State},
            response::{Html, IntoResponse, Json},
        },
    },
};
use redis::{AsyncCommands, aio::ConnectionManager};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio_postgres::{NoTls, Row};

use super::App;

type Shard = Mutex<HashMap<String, (Instant, Value)>>;

pub struct Database {
    pool: Option<Pool>,
    redis: Option<ConnectionManager>,
    // Serialize fills and writes for the same key so a concurrent miss cannot
    // restore stale data after an update has invalidated both cache levels.
    shards: Vec<Shard>,
}

impl Database {
    pub async fn new() -> Self {
        let pool = std::env::var("DATABASE_URL").ok().map(|url| {
            let size = std::env::var("DATABASE_MAX_CONN").map_or(256, |s| s.parse().unwrap());
            Pool::builder(Manager::new(url.parse().unwrap(), NoTls))
                .max_size(size)
                .build()
                .unwrap()
        });
        let redis = match std::env::var("REDIS_URL") {
            Ok(url) => Some(
                redis::Client::open(url)
                    .unwrap()
                    .get_connection_manager()
                    .await
                    .unwrap(),
            ),
            Err(_) => None,
        };
        Self {
            pool,
            redis,
            shards: (0..1024).map(|_| Mutex::default()).collect(),
        }
    }

    async fn client(&self) -> Result<deadpool_postgres::Client, BoxError> {
        Ok(self
            .pool
            .as_ref()
            .ok_or("DATABASE_URL is unset")?
            .get()
            .await?)
    }

    async fn range(&self, query: Range) -> Result<Vec<Value>, BoxError> {
        let limit = query.limit.unwrap_or(50).clamp(1, 50);
        let rows = self.client().await?.query(
            "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count
             FROM items WHERE price BETWEEN $1 AND $2 LIMIT $3",
            &[&query.min.unwrap_or(10), &query.max.unwrap_or(50), &limit]).await?;
        Ok(rows.iter().map(item_json).collect())
    }

    async fn fortunes(&self) -> Result<String, BoxError> {
        let rows = self
            .client()
            .await?
            .query("SELECT id, message FROM fortune", &[])
            .await?;
        let mut rows: Vec<(i32, String)> =
            rows.iter().map(|row| (row.get(0), row.get(1))).collect();
        rows.push((0, "Additional fortune added at request time.".into()));
        rows.sort_unstable_by(|a, b| a.1.cmp(&b.1));
        Ok(Fortunes { rows }.render()?)
    }

    fn shard(&self, id: i32) -> &Shard {
        &self.shards[id as usize % self.shards.len()]
    }

    async fn read(&self, id: i32, user: bool) -> Result<Response, BoxError> {
        let (key, ttl) = if user {
            (format!("user:{id}"), 30)
        } else {
            (format!("item:{id}"), 1)
        };
        let mut cache = self.shard(id).lock().await;
        let now = Instant::now();
        if let Some((expires, value)) = cache.get(&key)
            && *expires > now
        {
            return Ok(cached(value, "HIT"));
        }
        let mut redis = self.redis.clone().ok_or("REDIS_URL is unset")?;
        let raw: Option<String> = redis.get(&key).await?;
        let (value, status) = if let Some(raw) = raw {
            (serde_json::from_str(&raw)?, "HIT")
        } else {
            let client = self.client().await?;
            let value = if user {
                let row = client
                    .query_one("SELECT id,name,email,plan FROM users WHERE id=$1", &[&id])
                    .await?;
                json!({
                    "id": row.get::<_, i32>(0),
                    "name": row.get::<_, &str>(1),
                    "email": row.get::<_, &str>(2),
                    "plan": row.get::<_, &str>(3),
                })
            } else {
                let row = client.query_one(
                    "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count
                     FROM items WHERE id=$1", &[&id]
                ).await?;
                item_json(&row)
            };
            let () = redis
                .set_ex(&key, serde_json::to_string(&value)?, ttl)
                .await?;
            (value, "MISS")
        };
        let response = cached(&value, status);
        cache.insert(key, (now + Duration::from_secs(ttl), value));
        Ok(response)
    }

    async fn update(&self, id: i32, body: Update) -> Result<StatusCode, BoxError> {
        let mut cache = self.shard(id).lock().await;
        let mut redis = self.redis.clone().ok_or("REDIS_URL is unset")?;
        let count = self
            .client()
            .await?
            .execute(
                "UPDATE items SET name=$2,price=$3,quantity=$4 WHERE id=$1",
                &[&id, &body.name, &body.price, &body.quantity],
            )
            .await?;
        if count == 0 {
            return Ok(StatusCode::NOT_FOUND);
        }
        let key = format!("item:{id}");
        cache.remove(&key);
        let _: usize = redis.del(key).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}

fn cached(value: &Value, status: &'static str) -> Response {
    let mut res = Json(value).into_response();
    res.headers_mut().insert("x-cache", status.parse().unwrap());
    res
}

fn item_json(row: &Row) -> Value {
    json!({
        "id": row.get::<_, i32>(0),
        "name": row.get::<_, &str>(1),
        "category": row.get::<_, &str>(2),
        "price": row.get::<_, i32>(3),
        "quantity": row.get::<_, i32>(4),
        "active": row.get::<_, bool>(5),
        "tags": row.get::<_, Value>(6),
        "rating": {
            "score": row.get::<_, i32>(7),
            "count": row.get::<_, i32>(8),
        },
    })
}

#[derive(Deserialize)]
pub struct Range {
    min: Option<i32>,
    max: Option<i32>,
    limit: Option<i64>,
}

#[derive(Template)]
#[template(path = "fortunes.html")]
struct Fortunes {
    rows: Vec<(i32, String)>,
}

#[derive(Deserialize)]
pub struct ItemPath {
    id: i32,
}

#[derive(Deserialize)]
pub struct Update {
    name: String,
    price: i32,
    quantity: i32,
}

fn failure(err: BoxError) -> Response {
    eprintln!("database: {err}");
    StatusCode::INTERNAL_SERVER_ERROR.into_response()
}

#[derive(Serialize)]
pub struct Items {
    count: usize,
    items: Vec<Value>,
}

pub async fn range(State(app): State<Arc<App>>, Query(query): Query<Range>) -> Json<Items> {
    let items = app.db.range(query).await.unwrap_or_default();
    Json(Items {
        count: items.len(),
        items,
    })
}

pub async fn fortunes(State(app): State<Arc<App>>) -> Response {
    app.db
        .fortunes()
        .await
        .map(|s| Html(s).into_response())
        .unwrap_or_else(failure)
}

pub async fn item(State(app): State<Arc<App>>, Path(path): Path<ItemPath>) -> Response {
    app.db.read(path.id, false).await.unwrap_or_else(failure)
}

pub async fn me(State(app): State<Arc<App>>, request: Request) -> Response {
    let Some(id) = request
        .headers()
        .get("x-user-id")
        .and_then(|v| v.to_str().ok()?.parse().ok())
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    app.db.read(id, true).await.unwrap_or_else(failure)
}

pub async fn update(
    State(app): State<Arc<App>>,
    Path(path): Path<ItemPath>,
    Json(body): Json<Update>,
) -> Response {
    app.db
        .update(path.id, body)
        .await
        .map(IntoResponse::into_response)
        .unwrap_or_else(failure)
}
