//! Optional HTTP metrics listener. Scraping never acquires a database lock.
use crate::store::Store;
use axum::{Router, extract::State, http::header, routing::get};
use std::io;
use tokio::net::TcpListener;

pub async fn serve(listener: TcpListener, store: Store) -> io::Result<()> {
    serve_until_shutdown(listener, store, tokio_util::sync::CancellationToken::new()).await
}

pub async fn serve_until_shutdown(
    listener: TcpListener,
    store: Store,
    shutdown: tokio_util::sync::CancellationToken,
) -> io::Result<()> {
    let router = Router::new()
        .route("/metrics", get(metrics))
        .with_state(store);
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
}
async fn metrics(State(store): State<Store>) -> ([(header::HeaderName, &'static str); 1], String) {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        store.prometheus_metrics(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        time::{Duration, timeout},
    };
    #[tokio::test]
    #[ignore = "binds a loopback TCP port"]
    async fn http_exposes_prometheus_and_rejects_other_routes_and_methods() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(serve(listener, Store::default()));
        for (method, path, status) in [
            ("GET", "/metrics", "200 OK"),
            ("GET", "/missing", "404 Not Found"),
            ("POST", "/metrics", "405 Method Not Allowed"),
        ] {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    format!(
                        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let mut reply = String::new();
            timeout(Duration::from_secs(2), stream.read_to_string(&mut reply))
                .await
                .unwrap()
                .unwrap();
            assert!(reply.starts_with(&format!("HTTP/1.1 {status}")));
            if status == "200 OK" {
                assert!(reply.contains("content-type: text/plain; version=0.0.4"));
                assert!(reply.contains("# TYPE kiqme_connected_clients gauge"));
                assert!(reply.contains("kiqme_connections_total 0"));
            }
        }
        task.abort();
    }
}
