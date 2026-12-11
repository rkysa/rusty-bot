//! Run only with a disposable Temporal dev server bound to IPv4 loopback.

use super::*;
use rusty_bot_session::MemorySessionStorage;
use std::net::SocketAddr;
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, TlsOptions, Url, WorkflowExecutionInfo,
    WorkflowFetchHistoryOptions, WorkflowHandle, errors::ClientConnectError, tonic::Code,
};
use temporalio_common::{
    protos::temporal::api::history::v1::history_event::Attributes,
    worker::{WorkerDeploymentOptions, WorkerDeploymentVersion},
};
use temporalio_sdk::{Runtime, WorkerOptions, runtime::PollerBehavior};
use tls_fixture::{Gateway, TestPki};

mod tls_fixture;

const RPC_PREFIX: &str = "/temporal.api.workflowservice.v1.WorkflowService/";
const API_KEY: &str = "disposable-temporal-fixture-key";
const WORKER_ID: &str = "rusty-secure-fixture-worker";

fn target() -> (SocketAddr, String) {
    let uri = Url::parse(
        &std::env::var("TEMPORAL_ADDRESS").expect("set a disposable loopback TEMPORAL_ADDRESS"),
    )
    .unwrap();
    assert_eq!(uri.host_str(), Some("127.0.0.1"));
    assert!(
        uri.scheme() == "http"
            && uri.username().is_empty()
            && uri.password().is_none()
            && uri.path() == "/"
            && uri.query().is_none()
            && uri.fragment().is_none()
    );
    (
        SocketAddr::from((
            [127, 0, 0, 1],
            uri.port().expect("set an explicit backend port"),
        )),
        std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
    )
}

async fn connect(
    gateway: &Gateway,
    tls: Option<TlsOptions>,
    token: Option<&str>,
) -> EngineResult<Connection> {
    let protocol = if tls.is_some() { "https" } else { "http" };
    let options = ConnectionOptions::new(Url::parse(&format!("{protocol}://{}", gateway.address))?)
        .maybe_tls_options(tls)
        .maybe_api_key(token.map(str::to_owned))
        .identity("rusty-secure-fixture-client")
        .connect_timeout(Duration::from_secs(3))
        .build();
    Ok(tokio::time::timeout(Duration::from_secs(6), Connection::connect(options)).await??)
}

#[tokio::test]
#[ignore = "requires OpenSSL and a disposable loopback Temporal dev server"]
async fn mtls_requires_trust_and_client_identity_then_runs_a_real_session() {
    let (backend, namespace) = target();
    let pki = TestPki::issue();
    let gateway = Gateway::start(backend, pki.server_tls(true), None).await;
    for (label, tls) in [
        (
            "no client certificate",
            Some(pki.client_tls(false, true, None)),
        ),
        ("wrong server CA", Some(pki.client_tls(true, false, None))),
        (
            "hostname mismatch",
            Some(pki.client_tls(true, true, Some("wrong.temporal.test"))),
        ),
        ("plaintext", None),
    ] {
        let err = connect(&gateway, tls, None).await.expect_err(label);
        assert!(
            err.downcast_ref::<ClientConnectError>().is_some(),
            "{label}: {err}"
        );
        assert!(
            gateway.admitted.lock().unwrap().is_empty(),
            "{label} reached Temporal"
        );
    }
    let connection = connect(&gateway, Some(pki.client_tls(true, true, None)), None)
        .await
        .unwrap();
    real_session(&gateway, connection, namespace).await;
}

#[tokio::test]
#[ignore = "requires OpenSSL and a disposable loopback Temporal dev server"]
async fn api_key_is_required_on_client_requests_and_worker_polls() {
    let (backend, namespace) = target();
    let pki = TestPki::issue();
    let gateway = Gateway::start(
        backend,
        pki.server_tls(false),
        Some("Bearer disposable-temporal-fixture-key"),
    )
    .await;
    for key in [None, Some("wrong-fixture-key")] {
        let err = connect(&gateway, Some(pki.client_tls(false, true, None)), key)
            .await
            .unwrap_err();
        match err.downcast_ref::<ClientConnectError>() {
            Some(ClientConnectError::SystemInfoCallError(status)) => {
                assert_eq!(status.code(), Code::Unauthenticated);
            }
            _ => panic!("expected gRPC authentication rejection, got {err}"),
        }
        assert!(gateway.admitted.lock().unwrap().is_empty());
    }
    let connection = connect(
        &gateway,
        Some(pki.client_tls(false, true, None)),
        Some(API_KEY),
    )
    .await
    .unwrap();
    real_session(&gateway, connection, namespace).await;
}

async fn real_session(gateway: &Gateway, connection: Connection, namespace: String) {
    let client = Client::new(connection, ClientOptions::new(&namespace).build()).unwrap();
    let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
    let queue = format!("rusty-secure-{}", uuid::Uuid::new_v4());
    let options = WorkerOptions::new(&queue)
        .max_cached_workflows(0)
        .workflow_task_poller_behavior(PollerBehavior::SimpleMaximum(1))
        .client_identity_override(WORKER_ID)
        .build();
    let storage = Arc::new(MemorySessionStorage::default());
    let model = Arc::new(tests::FakeModel::default());
    assert_rejects_independent_versioning(client.clone(), &queue, model.clone(), storage.clone());
    let engine = Engine::from_temporal_client(
        client.clone(),
        runtime,
        options,
        Duration::from_secs(60),
        model.clone(),
        storage.clone(),
    )
    .unwrap();
    let mut outcome = Ok::<(), EngineError>(());
    tokio::time::timeout(Duration::from_secs(40), engine.run_until(async {
        outcome = async {
            let session = engine.start_session(queue.clone(), "local-fixture-model".into()).await?;
            assert_eq!(session.send_request("secure-turn".into(), "secure fixture".into()).await?,
                TurnResult::Completed("reply to secure fixture; 0 prior messages".into()));
            assert!(session.close().await?.closing);
            let saved = storage.read(session.id()).await?;
            assert_eq!(saved.config.namespace, namespace);
            assert_eq!(saved.config.task_queue, queue);
            assert_eq!(saved.turns.len(), 1);
            let events = WorkflowHandle::<Client, super::chat_session_workflow::Run>::new(
                client,
                WorkflowExecutionInfo::builder()
                    .namespace(namespace.clone())
                    .workflow_id(session.workflow_id().to_owned())
                    .run_id(session.run_id().to_owned())
                    .build(),
            )
                .fetch_history(WorkflowFetchHistoryOptions::default())
                .into_events().await?;
            assert!(events.iter().any(|event| matches!(&event.attributes,
                Some(Attributes::WorkflowTaskStartedEventAttributes(start)) if start.identity == WORKER_ID
            )));
            Ok(())
        }.await;
    })).await.expect("secure session timed out").unwrap();
    outcome.unwrap();
    assert_eq!(model.requests.lock().unwrap().len(), 1);
    let admitted = gateway.admitted.lock().unwrap();
    for method in [
        "GetSystemInfo",
        "StartWorkflowExecution",
        "PollWorkflowTaskQueue",
        "PollActivityTaskQueue",
        "SignalWorkflowExecution",
        "GetWorkflowExecutionHistory",
    ] {
        assert!(
            admitted.contains(&format!("{RPC_PREFIX}{method}")),
            "missing secured RPC {method}"
        );
    }
}

fn assert_rejects_independent_versioning(
    client: Client,
    queue: &str,
    model: Arc<tests::FakeModel>,
    storage: Arc<MemorySessionStorage>,
) {
    let deployment = WorkerDeploymentOptions::new(
        WorkerDeploymentVersion::builder()
            .deployment_name("would-split-routing")
            .build_id("other")
            .build(),
    )
    .use_worker_versioning(true)
    .build();
    let options = WorkerOptions::new(queue)
        .deployment_options(deployment)
        .build();
    let result = Engine::from_temporal_client(
        client,
        Runtime::from_current_tokio(Default::default()).unwrap(),
        options,
        Duration::from_secs(60),
        model,
        storage,
    );
    assert_eq!(
        result.err().unwrap().to_string(),
        "configure worker versioning with Engine::with_worker_deployment"
    );
}
