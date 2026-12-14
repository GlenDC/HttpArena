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
        HeaderValue, Request, Response, StatusCode,
        service::web::{
            extract::{Path, Query, State},
            response::{Html, IntoResponse, Json},
        },
    },
};
use redis::{AsyncCommands, aio::ConnectionManager};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio_postgres::{
    NoTls, Row,
    types::{FromSql, Json as PgJson},
};

use super::{App, Rating, json_items};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    Item(i32),
    User(i32),
}

#[derive(Serialize)]
#[serde(untagged)]
enum Cached {
    Item(Item<String>),
    User(User),
}

type Shard = Mutex<HashMap<Key, (Instant, Cached)>>;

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

    async fn range(&self, query: Range) -> Result<Vec<Row>, BoxError> {
        let limit = query.limit.unwrap_or(50).clamp(1, 50);
        let client = self.client().await?;
        // Prepared once per connection, as the database guide recommends.
        let range = client.prepare_cached(
            "SELECT id, name, category, price, quantity, active, tags, rating_score, rating_count
             FROM items WHERE price BETWEEN $1 AND $2 LIMIT $3").await?;
        let rows = client
            .query(
                &range,
                &[&query.min.unwrap_or(10), &query.max.unwrap_or(50), &limit],
            )
            .await?;
        Ok(rows)
    }

    async fn fortunes(&self) -> Result<String, BoxError> {
        let client = self.client().await?;
        let fortunes = client
            .prepare_cached("SELECT id, message FROM fortune")
            .await?;
        let rows = client.query(&fortunes, &[]).await?;
        let mut rows = rows
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .chain([(0, "Additional fortune added at request time.")])
            .collect::<Vec<(i32, &str)>>();
        rows.sort_unstable_by_key(|row| row.1);
        Ok(Fortunes { rows }.render()?)
    }

    fn shard(&self, id: i32) -> &Shard {
        &self.shards[id as usize % self.shards.len()]
    }

    async fn read(&self, key: Key) -> Result<Response, BoxError> {
        let (id, prefix, ttl) = match key {
            Key::User(id) => (id, "user", 30),
            Key::Item(id) => (id, "item", 1),
        };
        let mut cache = self.shard(id).lock().await;
        let now = Instant::now();
        if let Some((expires, value)) = cache.get(&key)
            && *expires > now
        {
            return Ok(cached(value, "HIT"));
        }
        let mut redis = self.redis.clone().ok_or("REDIS_URL is unset")?;
        let redis_key = format!("{prefix}:{id}");
        let raw: Option<Vec<u8>> = redis.get(&redis_key).await?;
        let (value, status) = if let Some(raw) = raw {
            let value = match key {
                Key::User(_) => Cached::User(serde_json::from_slice(&raw)?),
                Key::Item(_) => Cached::Item(serde_json::from_slice(&raw)?),
            };
            (value, "HIT")
        } else {
            let client = self.client().await?;
            let value = match key {
                Key::User(_) => {
                    let user = client
                        .prepare_cached("SELECT id,name,email,plan FROM users WHERE id=$1")
                        .await?;
                    let row = client.query_one(&user, &[&id]).await?;
                    Cached::User(User {
                        id: row.get(0),
                        name: row.get(1),
                        email: row.get(2),
                        plan: row.get(3),
                    })
                }
                Key::Item(_) => {
                    let item = client
                        .prepare_cached(
                            "SELECT id, name, category, price, quantity, active, tags,
                                    rating_score, rating_count FROM items WHERE id=$1",
                        )
                        .await?;
                    let row = client.query_one(&item, &[&id]).await?;
                    Cached::Item(Item::from(&row))
                }
            };
            let () = redis
                .set_ex(redis_key, serde_json::to_vec(&value)?, ttl)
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
        let client = self.client().await?;
        let update = client
            .prepare_cached("UPDATE items SET name=$2,price=$3,quantity=$4 WHERE id=$1")
            .await?;
        let count = client
            .execute(&update, &[&id, &body.name, &body.price, &body.quantity])
            .await?;
        if count == 0 {
            return Ok(StatusCode::NOT_FOUND);
        }
        cache.remove(&Key::Item(id));
        let _: usize = redis.del(format!("item:{id}")).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}

fn cached(value: &Cached, status: &'static str) -> Response {
    let mut res = Json(value).into_response();
    res.headers_mut()
        .insert("x-cache", HeaderValue::from_static(status));
    res
}

#[derive(Serialize, Deserialize)]
struct User {
    id: i32,
    name: String,
    email: String,
    plan: String,
}

#[derive(Serialize, Deserialize)]
struct Item<T> {
    id: i32,
    name: T,
    category: T,
    price: i32,
    quantity: i32,
    active: bool,
    tags: Vec<String>,
    rating: Rating,
}

impl<'a, T: FromSql<'a>> From<&'a Row> for Item<T> {
    fn from(row: &'a Row) -> Self {
        Self {
            id: row.get(0),
            name: row.get(1),
            category: row.get(2),
            price: row.get(3),
            quantity: row.get(4),
            active: row.get(5),
            tags: row.get::<_, PgJson<Vec<String>>>(6).0,
            rating: Rating {
                score: row.get::<_, i32>(7).into(),
                count: row.get::<_, i32>(8).into(),
            },
        }
    }
}

#[derive(Deserialize)]
pub struct Range {
    min: Option<i32>,
    max: Option<i32>,
    limit: Option<i64>,
}

#[derive(Template)]
#[template(path = "fortunes.html")]
struct Fortunes<'a> {
    rows: Vec<(i32, &'a str)>,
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

pub async fn range(State(app): State<Arc<App>>, Query(query): Query<Range>) -> Response {
    let rows = app.db.range(query).await.unwrap_or_default();
    json_items(rows.iter().map(Item::<&str>::from))
}

pub async fn fortunes(State(app): State<Arc<App>>) -> Response {
    app.db
        .fortunes()
        .await
        .map(|s| Html(s).into_response())
        .unwrap_or_else(failure)
}

pub async fn item(State(app): State<Arc<App>>, Path(path): Path<ItemPath>) -> Response {
    app.db
        .read(Key::Item(path.id))
        .await
        .unwrap_or_else(failure)
}

pub async fn me(State(app): State<Arc<App>>, request: Request) -> Response {
    let Some(id) = request
        .headers()
        .get("x-user-id")
        .and_then(|v| v.to_str().ok()?.parse().ok())
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    app.db.read(Key::User(id)).await.unwrap_or_else(failure)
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
