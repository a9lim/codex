//! Verifies that when an in-flight `tools/call` future is dropped (the way a
//! turn interrupt aborts the tool task, or `active_time_timeout` drops the
//! operation on expiry), the client sends the server an MCP
//! `notifications/cancelled` instead of leaving the tool running orphaned.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use codex_rmcp_client::ElicitationAction;
use codex_rmcp_client::ElicitationResponse;
use codex_rmcp_client::LocalStdioServerLauncher;
use codex_rmcp_client::RmcpClient;
use codex_utils_cargo_bin::CargoBinError;
use futures::FutureExt as _;
use rmcp::model::CallToolResult;
use rmcp::model::ClientCapabilities;
use rmcp::model::Implementation;
use rmcp::model::InitializeRequestParams;
use rmcp::model::ProtocolVersion;
use serde_json::json;
use tokio::time::sleep;

fn stdio_server_bin() -> Result<PathBuf, CargoBinError> {
    codex_utils_cargo_bin::cargo_bin("test_stdio_server")
}

fn init_params() -> InitializeRequestParams {
    InitializeRequestParams::new(
        ClientCapabilities::default(),
        Implementation::new("codex-test", "0.0.0-test")
            .with_title("Codex rmcp tool-call cancellation test"),
    )
    .with_protocol_version(ProtocolVersion::V_2025_06_18)
}

async fn connected_client() -> anyhow::Result<RmcpClient> {
    let client = RmcpClient::new_stdio_client(
        stdio_server_bin()?.into(),
        Vec::<OsString>::new(),
        /*env*/ None,
        &[],
        /*cwd*/ None,
        Arc::new(LocalStdioServerLauncher::new(std::env::current_dir()?)),
    )
    .await?;

    client
        .initialize(
            init_params(),
            Some(Duration::from_secs(5)),
            Box::new(|_, _| {
                async {
                    Ok(ElicitationResponse {
                        action: ElicitationAction::Accept,
                        content: Some(json!({})),
                        meta: None,
                    })
                }
                .boxed()
            }),
        )
        .await?;
    Ok(client)
}

fn stat(result: &CallToolResult, key: &str) -> u64 {
    result
        .structured_content
        .as_ref()
        .and_then(|value| value.get(key))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or_else(|| panic!("cancel_stats result missing `{key}`: {result:?}"))
}

/// Poll `cancel_stats` until `key` reaches at least `target`, or fail.
async fn wait_for_stat(client: &RmcpClient, key: &str, target: u64) -> anyhow::Result<()> {
    for _ in 0..100 {
        let stats = client
            .call_tool(
                "cancel_stats".to_string(),
                None,
                None,
                Some(Duration::from_secs(5)),
            )
            .await?;
        if stat(&stats, key) >= target {
            return Ok(());
        }
        sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("timed out waiting for cancel_stats.{key} >= {target}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_tool_call_sends_cancellation() -> anyhow::Result<()> {
    let client = Arc::new(connected_client().await?);

    // Start a call that blocks on the server until it is cancelled.
    let probe_client = Arc::clone(&client);
    let probe = tokio::spawn(async move {
        probe_client
            .call_tool(
                "cancel_probe".to_string(),
                None,
                None,
                Some(Duration::from_secs(60)),
            )
            .await
    });

    // Wait until the server is actually inside the blocking call, so the abort
    // below drops the future while the request is in flight.
    wait_for_stat(&client, "started", 1).await?;

    // Drop the in-flight call the way a turn interrupt does, and wait for the
    // future (and thus its cancel-on-drop guard) to be torn down.
    probe.abort();
    assert!(probe.await.unwrap_err().is_cancelled());

    // The guard should have sent notifications/cancelled, which the server
    // observes by its request token firing.
    wait_for_stat(&client, "cancelled", 1).await?;
    Ok(())
}
