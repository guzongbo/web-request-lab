use axum::{
    extract::{ConnectInfo, Json, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info};
use url::Url;

#[derive(Debug, Serialize, Deserialize)]
struct KeyValue {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct ProxyRequest {
    method: String,
    url: String,
    params: Vec<KeyValue>,
    headers: Vec<KeyValue>,
    body: Option<String>,
}

#[derive(Debug, Serialize)]
struct ProxyResponse {
    ok: bool,
    status: u16,
    status_text: String,
    duration_ms: u128,
    headers: Vec<KeyValue>,
    body: String,
    error: Option<String>,
}

#[derive(Clone)]
struct AppState {
    limiter: Arc<RateLimiter>,
}

struct RateLimiter {
    windows: Mutex<HashMap<String, WindowState>>,
}

struct WindowState {
    start: u64,
    count: u32,
}

impl RateLimiter {
    fn new() -> Self {
        Self {
            windows: Mutex::new(HashMap::new()),
        }
    }

    async fn check(&self, key: &str, limit: u32, window_secs: u64) -> Result<(), String> {
        let now = current_unix_seconds();
        let mut guard = self.windows.lock().await;
        let entry = guard
            .entry(key.to_string())
            .or_insert(WindowState { start: now, count: 0 });

        if now.saturating_sub(entry.start) >= window_secs {
            entry.start = now;
            entry.count = 0;
        }

        entry.count += 1;
        if entry.count > limit {
            return Err(format!("触发限流：每分钟最多 {} 次请求", limit));
        }

        Ok(())
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    let state = AppState {
        limiter: Arc::new(RateLimiter::new()),
    };

    let app = Router::new()
        .route("/api/request", post(handle_request))
        .route("/api/health", get(health))
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        )
        .with_state(state);

    let addr = "0.0.0.0:8080";
    info!("启动服务: http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("绑定端口失败");
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .await
        .expect("服务启动失败");
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn handle_request(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<ProxyRequest>,
) -> impl IntoResponse {
    let started = Instant::now();
    let client_ip = extract_client_ip(&headers)
        .unwrap_or_else(|| addr.ip().to_string());

    if let Err(message) = state.limiter.check(&client_ip, 60, 60).await {
        return error_response(message, started.elapsed().as_millis(), StatusCode::TOO_MANY_REQUESTS);
    }

    let method = match parse_method(&payload.method) {
        Ok(method) => method,
        Err(message) => {
            return error_response(message, started.elapsed().as_millis(), StatusCode::BAD_REQUEST)
        }
    };

    let url = match build_url(&payload.url, &payload.params) {
        Ok(url) => url,
        Err(message) => {
            return error_response(message, started.elapsed().as_millis(), StatusCode::BAD_REQUEST)
        }
    };

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(5))
        .build();

    let client = match client {
        Ok(client) => client,
        Err(err) => {
            error!("创建客户端失败: {}", err);
            return error_response(
                "创建 HTTP 客户端失败".to_string(),
                started.elapsed().as_millis(),
                StatusCode::BAD_REQUEST,
            );
        }
    };

    let mut request = client.request(method, url);

    for header in &payload.headers {
        if header.key.trim().is_empty() {
            continue;
        }
        match parse_header(header) {
            Ok((name, value)) => {
                request = request.header(name, value);
            }
            Err(message) => {
                return error_response(message, started.elapsed().as_millis(), StatusCode::BAD_REQUEST);
            }
        }
    }

    if let Some(body) = &payload.body {
        if !body.trim().is_empty() {
            request = request.body(body.clone());
        }
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(err) => {
            error!("请求失败: {}", err);
            return error_response(
                format!("请求失败: {}", err),
                started.elapsed().as_millis(),
                StatusCode::BAD_REQUEST,
            );
        }
    };

    let status = response.status();
    let mut headers = Vec::new();
    for (name, value) in response.headers().iter() {
        let value = value.to_str().unwrap_or("").to_string();
        headers.push(KeyValue {
            key: name.to_string(),
            value,
        });
    }

    let body = match response.text().await {
        Ok(body) => body,
        Err(err) => {
            error!("读取响应失败: {}", err);
            return error_response(
                format!("读取响应失败: {}", err),
                started.elapsed().as_millis(),
                StatusCode::BAD_REQUEST,
            );
        }
    };

    let duration_ms = started.elapsed().as_millis();

    let payload = ProxyResponse {
        ok: status.is_success(),
        status: status.as_u16(),
        status_text: status
            .canonical_reason()
            .unwrap_or("")
            .to_string(),
        duration_ms,
        headers,
        body,
        error: None,
    };

    (StatusCode::OK, Json(payload))
}

fn parse_method(input: &str) -> Result<Method, String> {
    let normalized = input.trim().to_uppercase();
    Method::from_bytes(normalized.as_bytes()).map_err(|_| "不支持的请求方法".to_string())
}

fn build_url(raw: &str, params: &[KeyValue]) -> Result<Url, String> {
    let mut url = Url::parse(raw).map_err(|_| "URL 解析失败，请检查输入".to_string())?;
    {
        let mut pairs = url.query_pairs_mut();
        for param in params {
            if param.key.trim().is_empty() {
                continue;
            }
            pairs.append_pair(param.key.trim(), param.value.trim());
        }
    }
    Ok(url)
}

fn parse_header(header: &KeyValue) -> Result<(HeaderName, HeaderValue), String> {
    let name = header
        .key
        .trim()
        .parse::<HeaderName>()
        .map_err(|_| format!("Header 名称不合法: {}", header.key))?;
    let value = header
        .value
        .trim()
        .parse::<HeaderValue>()
        .map_err(|_| format!("Header 值不合法: {}", header.value))?;
    Ok((name, value))
}

fn error_response(
    message: String,
    duration_ms: u128,
    status: StatusCode,
) -> (StatusCode, Json<ProxyResponse>) {
    let payload = ProxyResponse {
        ok: false,
        status: 0,
        status_text: "".to_string(),
        duration_ms,
        headers: Vec::new(),
        body: "".to_string(),
        error: Some(message),
    };
    (status, Json(payload))
}

fn extract_client_ip(headers: &HeaderMap) -> Option<String> {
    let header_value = headers
        .get("x-forwarded-for")
        .or_else(|| headers.get("x-real-ip"))?;
    let value = header_value.to_str().ok()?;
    value
        .split(',')
        .next()
        .map(|ip| ip.trim().to_string())
        .filter(|ip| !ip.is_empty())
}

fn current_unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}
