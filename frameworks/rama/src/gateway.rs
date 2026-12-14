use std::{num::NonZeroUsize, sync::Arc};

use rama::{
    Layer, Service,
    graceful::WeakScope,
    http::{
        Body, Request, StatusCode, Version,
        client::{EasyHttpWebClient, HttpPooledConnectorConfig},
        conn::TargetHttpVersion,
        header::{AUTHORIZATION, HOST},
        layer::{
            remove_header::{RemoveRequestHeaderLayer, RemoveResponseHeaderLayer},
            rewrite_uri::RewriteUriLayer,
        },
        service::web::{Router, response::IntoResponse},
    },
    layer::AddInputExtensionLayer,
    net::{
        Protocol,
        address::{HostWithOptPort, SocketAddress},
        client::pool::multiplex::SaturationPolicy,
        uri::{Uri, UriMatchReplaceOrigin},
    },
};

use super::App;

const UPSTREAM: HostWithOptPort = HostWithOptPort::local_ipv4_with_port(8080);
const AUTH: SocketAddress = SocketAddress::local_ipv4(9090);

// Requests beyond this many upstream connections wait for one, as a reverse
// proxy's keepalive pool does: a cold burst does not dial one per stream.
const MAX_UPSTREAM_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(128).unwrap();

pub fn routes(router: Router<Arc<App>>) -> Router<Arc<App>> {
    let client = EasyHttpWebClient::connector_builder(WeakScope::detached())
        .with_default_tcp_connector()
        .with_default_dns_connector()
        .without_proxy_support()
        .without_tls_support()
        .with_default_http_connector()
        .with_connection_pool(HttpPooledConnectorConfig {
            max_connections_per_id: Some(MAX_UPSTREAM_CONNECTIONS),
            saturation_policy: SaturationPolicy::Wait,
            ..Default::default()
        })
        .build_client();
    let auth_uri = Uri::from_authority(Protocol::HTTP, AUTH).with_path("/_auth");
    let auth = Arc::new((client.clone(), auth_uri));
    let upstream = Arc::new(
        (
            RemoveRequestHeaderLayer::hop_by_hop(),
            RemoveRequestHeaderLayer::exact(HOST),
            RewriteUriLayer::new(UriMatchReplaceOrigin::new(Protocol::HTTP, UPSTREAM)),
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
            if request.uri().path().is_some_and(|p| p.has_prefix("api")) {
                let (client, uri) = auth.as_ref();
                let mut check = Request::get(uri.clone()).body(Body::empty()).unwrap();
                if let Some(token) = request.headers_mut().remove(AUTHORIZATION) {
                    check.headers_mut().insert(AUTHORIZATION, token);
                }
                let Ok(verified) = client.serve(check).await else {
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
