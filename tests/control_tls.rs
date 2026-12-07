//! Exercise the real TLS listener with a freshly generated loopback test certificate.
use std::{
    future::poll_fn,
    net::{SocketAddr, TcpListener},
    process::{Child, Command, Stdio},
    time::Duration,
};
use stratum_relay::rpc::{Empty, fleet_control_client::FleetControlClient};
use tokio::time::{sleep, timeout};
use tonic::{
    Code,
    body::Body,
    codegen::{Service, http},
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn endpoint(addr: SocketAddr, name: &str, ca: &str) -> Endpoint {
    Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .domain_name(name)
                .ca_certificate(Certificate::from_pem(ca)),
        )
        .unwrap()
}
async fn scrape(mut channel: Channel, token: Option<&str>) -> http::StatusCode {
    let mut request = http::Request::builder().method("GET").uri("/metrics");
    if let Some(token) = token {
        request = request.header(http::header::AUTHORIZATION, token);
    }
    poll_fn(|cx| channel.poll_ready(cx)).await.unwrap();
    channel
        .call(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}
#[tokio::test]
async fn tls_fleet_status_and_metrics_require_the_configured_bearer() {
    let ports: [_; 4] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let [fleet, control, inlet, pool] = ports.each_ref().map(|p| p.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem");
    let key = dir.path().join("key.pem");
    let config = dir.path().join("fleet.toml");
    let rcgen::CertifiedKey {
        cert: server_cert,
        signing_key,
    } = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    let trust_anchor = server_cert.pem();
    std::fs::write(&cert, &trust_anchor).unwrap();
    std::fs::write(&key, signing_key.serialize_pem()).unwrap();
    std::fs::write(
        &config,
        format!(
            r#"
control="{control}"
[cluster]
endpoint="https://{fleet}"
listen="{fleet}"
[[inlets]]
name="asic"
listen="{inlet}"
initial_pool="witness"
[[pools]]
name="witness"
address="{pool}"
"#
        ),
    )
    .unwrap();
    drop(ports);
    let _process = Process(
        Command::new(env!("CARGO_BIN_EXE_stratum-relay"))
            .arg("balancer")
            .arg(config)
            .env("STRATUM_CLUSTER_CERT", cert)
            .env("STRATUM_CLUSTER_KEY", key)
            .env("STRATUM_CLUSTER_TOKEN", "local-test")
            .env("RUST_LOG", "error")
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    timeout(Duration::from_secs(8), async {
        let channel = loop {
            if let Ok(ch) = endpoint(fleet, "127.0.0.1", &trust_anchor).connect().await {
                break ch;
            }
            sleep(Duration::from_millis(30)).await;
        };
        assert!(
            endpoint(fleet, "wrong-host.invalid", &trust_anchor)
                .connect()
                .await
                .is_err()
        );
        let mut rpc = FleetControlClient::new(channel.clone());
        for token in [None, Some("Bearer wrong"), Some("Bearer local-test")] {
            let mut request = tonic::Request::new(Empty {});
            if let Some(value) = token {
                request
                    .metadata_mut()
                    .insert("authorization", value.parse().unwrap());
            }
            let status = rpc.status(request).await;
            let response = scrape(channel.clone(), token).await;
            if token == Some("Bearer local-test") {
                assert_eq!(status.unwrap().into_inner().pools.len(), 1);
                assert_eq!(response, http::StatusCode::OK);
            } else {
                assert_eq!(status.unwrap_err().code(), Code::Unauthenticated);
                assert_eq!(response, http::StatusCode::UNAUTHORIZED);
            }
        }
    })
    .await
    .expect("TLS coordinator unavailable or authorization hung");
}
