//! fork: the tools of one [`CapabilitySource`] by their own names, for the agent sessions that are told of this server as they
//! begin (ACP's `mcpServers`). The facade is for whatever runs on the host: its two tools, the servers of `mcp.json` and a
//! fixed port. This has none of that, and who has no session's token sees nothing.

use std::net::Ipv4Addr;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::{
    session::never::NeverSessionManager, StreamableHttpServerConfig, StreamableHttpService,
};
use rmcp::ErrorData as McpError;
use serde_json::Value;

use super::sources::{session_ctx_from_extensions, CapabilitySource, SessionTokens};

#[derive(Clone)]
struct ToolsServer {
    source: Arc<dyn CapabilitySource>,
    tokens: SessionTokens,
}

impl ServerHandler for ToolsServer {
    fn get_info(&self) -> ServerConfig {
        let mut server_info = Implementation::default();
        server_info.name = self.source.provider().into();
        server_info.version = env!("CARGO_PKG_VERSION").into();
        let mut info = ServerConfig::default();
        info.capabilities = ServerCapabilities::builder().enable_tools().build();
        info.server_info = server_info;
        info
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let session = session_ctx_from_extensions(&context.extensions, &self.tokens);
        let tools = session.map(|session| self.source.tools(Some(&session)));
        Ok(ListToolsResult { tools: tools.unwrap_or_default(), ..Default::default() })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        // An answer, not a 401: to that, an agent offers its user to log in.
        let Some(session) = session_ctx_from_extensions(&context.extensions, &self.tokens) else {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "This conversation is over.",
            )]).into());
        };
        let arguments = request.arguments.unwrap_or_default();
        let result = match self.source.call(Some(&session), &request.name, &arguments).await {
            Ok((value, is_error)) => {
                let text = match value {
                    Value::String(text) => text,
                    other => other.to_string(),
                };
                let content = vec![ContentBlock::text(text)];
                if is_error { CallToolResult::error(content) } else { CallToolResult::success(content) }
            }
            Err(e) => CallToolResult::error(vec![ContentBlock::text(super::redact_secrets(&format!("{e:#}")))]),
        };
        Ok(result.into())
    }
}

/// Serves them on a port of this machine that the system chooses, and says where: `http://127.0.0.1:<port>/mcp`.
pub async fn serve(source: Arc<dyn CapabilitySource>, tokens: SessionTokens) -> Result<String> {
    let server = ToolsServer { source, tokens };
    let service = StreamableHttpService::new(
        move || Ok(server.clone()),
        NeverSessionManager::default().into(),
        // As the facade's: each request stands by itself.
        StreamableHttpServerConfig::default().with_legacy_session_mode(false).with_json_response(true),
    );
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.context("no port to listen on")?;
    let url = format!("http://{}/mcp", listener.local_addr()?);
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, axum::Router::new().nest_service("/mcp", service)).await {
            tracing::error!(error = %e, "the server of the conversations' own tools ended");
        }
    });
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::sources::SessionCtx;
    use rmcp::model::Tool;
    use serde_json::{json, Map};

    /// Says who asks, or what `say` is.
    struct Echo;

    #[async_trait::async_trait]
    impl CapabilitySource for Echo {
        fn provider(&self) -> &str {
            "echo"
        }
        fn tools(&self, _: Option<&SessionCtx>) -> Vec<Tool> {
            vec![Tool::new("who", "Says who asks", Arc::new(Map::new()))]
        }
        async fn call(&self, ctx: Option<&SessionCtx>, tool: &str, args: &Map<String, Value>) -> Result<(Value, bool)> {
            anyhow::ensure!(tool == "who", "no {tool}, password=hunter2");
            let from = &ctx.unwrap().channel_id;
            Ok((args.get("say").cloned().unwrap_or_else(|| json!(format!("{from}\n\"a\""))), args.contains_key("fails")))
        }
    }

    async fn ask(url: &str, key: Option<&str>, method: &str, params: Value) -> (u16, Value) {
        let mut request = reqwest::Client::builder().no_proxy().build().unwrap().post(url)
            .header("accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
        if let Some(key) = key {
            request = request.bearer_auth(key);
        }
        let answer = request.send().await.unwrap();
        (answer.status().as_u16(), answer.json().await.unwrap_or_default())
    }

    #[tokio::test]
    async fn whoever_has_a_sessions_key_is_that_session_and_nobody_else_sees_anything() {
        let tokens = SessionTokens::new();
        let (seven, eight) = (tokens.mint("7"), tokens.mint("8"));
        let url = serve(Arc::new(Echo), tokens.clone()).await.unwrap();
        assert!(url.starts_with("http://127.0.0.1:") && url.ends_with("/mcp"), "{url}");
        let hello = json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}});
        let (status, hello) = ask(&url, Some(&seven), "initialize", hello).await;
        assert_eq!((status, &hello["result"]["serverInfo"]["name"]), (200, &json!("echo")));
        for key in [&seven, &eight] {
            let (_, list) = ask(&url, Some(key), "tools/list", json!({})).await;
            assert_eq!(list["result"]["tools"][0]["name"], "who");
        }
        let who = |arguments: Value| json!({"name": "who", "arguments": arguments});
        let said = |(status, answer): (u16, Value)| {
            assert_eq!(status, 200);
            let result = &answer["result"];
            (result["content"][0]["text"].as_str().unwrap().to_string(), result["isError"] == true)
        };
        assert_eq!(said(ask(&url, Some(&seven), "tools/call", who(json!({}))).await), ("7\n\"a\"".into(), false));
        assert_eq!(said(ask(&url, Some(&eight), "tools/call", who(json!({"fails": 1}))).await), ("8\n\"a\"".into(), true));
        assert_eq!(said(ask(&url, Some(&eight), "tools/call", who(json!({"say": {"a": 1}}))).await), (r#"{"a":1}"#.into(), false));
        let unknown = json!({"name": "what", "arguments": {}});
        assert_eq!(said(ask(&url, Some(&seven), "tools/call", unknown).await), ("no what, password=***".into(), true));
        tokens.revoke_token(&seven);
        for key in [None, Some("wrong"), Some(seven.as_str())] {
            let (status, list) = ask(&url, key, "tools/list", json!({})).await;
            assert_eq!((status, &list["result"]["tools"]), (200, &json!([])));
            assert_eq!(said(ask(&url, key, "tools/call", who(json!({}))).await), ("This conversation is over.".into(), true));
        }
        // Not for a web page that has a name of its own point here.
        let page = reqwest::Client::builder().no_proxy().build().unwrap().post(&url).header("host", "evil.example").bearer_auth(&eight);
        assert_eq!(page.send().await.unwrap().status(), 403);
    }
}
