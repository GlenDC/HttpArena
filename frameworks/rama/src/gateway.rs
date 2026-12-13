use super::App;
use rama::{
    Layer, Service,
    graceful::WeakScope,
    http::{
        Body, Request, StatusCode, Version,
        client::EasyHttpWebClient,
        conn::TargetHttpVersion,
        header::{AUTHORIZATION, HOST},
        layer::{
            remove_header::{RemoveRequestHeaderLayer, RemoveResponseHeaderLayer},
            rewrite_uri::RewriteUriLayer,
        },
        service::web::{Router, response::IntoResponse},
    },
    layer::AddInputExtensionLayer,
    net::{Protocol, uri::UriMatchReplaceOrigin},
};
use std::sync::Arc;

pub fn routes(router: Router<Arc<App>>) -> Router<Arc<App>> {
    let client = EasyHttpWebClient::connector_builder(WeakScope::detached())
        .with_default_tcp_connector()
        .with_default_dns_connector()
        .without_proxy_support()
        .without_tls_support()
        .with_default_http_connector()
        .with_default_connection_pool()
        .build_client();
    let auth = Arc::new(client.clone());
    let upstream = Arc::new(
        (
            RemoveRequestHeaderLayer::hop_by_hop(),
            RemoveRequestHeaderLayer::exact(HOST),
            RewriteUriLayer::new(UriMatchReplaceOrigin::new(
                Protocol::HTTP,
                "127.0.0.1:8080"
                    .parse::<rama::net::address::HostWithOptPort>()
                    .unwrap(),
            )),
            AddInputExtensionLayer::new(TargetHttpVersion(Version::HTTP_11)),
            RemoveResponseHeaderLayer::hop_by_hop(),
        )
            .into_layer(client),
    );

    router.with_not_found(move |mut request: Request| {
        let auth = auth.clone();
        let upstream = upstream.clone();
        async move {
            request.headers_mut().remove("x-user-id");
            if request
                .uri()
                .path()
                .is_some_and(|p| p.as_encoded_str().starts_with("/api/"))
            {
                let mut check = Request::new(Body::empty());
                *check.uri_mut() = "http://127.0.0.1:9090/_auth".parse().unwrap();
                if let Some(token) = request.headers_mut().remove(AUTHORIZATION) {
                    check.headers_mut().insert(AUTHORIZATION, token);
                }
                let Ok(verified) = auth.serve(check).await else {
                    return StatusCode::BAD_GATEWAY.into_response();
                };
                if verified.status() != StatusCode::OK {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                let Some(user) = verified.headers().get("x-user-id") else {
                    return StatusCode::BAD_GATEWAY.into_response();
                };
                request.headers_mut().insert("x-user-id", user.clone());
            }
            upstream
                .serve(request)
                .await
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
        }
    })
}
