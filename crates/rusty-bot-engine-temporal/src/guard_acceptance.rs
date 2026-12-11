//! Local release checks. A child test binary is the worker; Temporal and the
//! external artifact outlive SIGKILL. The file fixture is not a production adapter.
mod bounded_load;
#[cfg(unix)]
mod process_loss;

use super::*;

fn loopback_address() -> String {
    let address = std::env::var("TEMPORAL_ADDRESS").expect("local TEMPORAL_ADDRESS");
    let url = temporalio_client::Url::parse(&address).unwrap();
    assert!(
        url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]")),
        "guard fixtures require a disposable loopback Temporal server"
    );
    address
}

pub(super) async fn connect(label: &str) -> test_support::TestServer {
    loopback_address();
    test_support::TestServer::connect(label).await
}

pub(super) fn options(queue: String) -> EngineOptions {
    EngineOptions {
        address: loopback_address(),
        namespace: std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        task_queue: queue,
        idle_timeout: Duration::from_secs(90),
    }
}
