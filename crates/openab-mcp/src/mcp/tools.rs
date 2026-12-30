//! The configured stdio server is private to the broker. Each authenticated ACP conversation
//! reaches it through the same local HTTP endpoint, with context supplied solely by the broker.

use rmcp::model::{ClientRequest, ListToolsRequest, RequestMetaObject, ServerResult};
use rmcp::service::{RoleClient, RunningService, ServiceError};
use rmcp::{transport::TokioChildProcess, ServiceExt};
use std::net::Ipv4Addr;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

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

use super::sources::{session_ctx_from_extensions, SessionCtx, SessionTokens};

#[derive(Clone)]
struct ToolsServer {
    name: String,
    child: Arc<RunningService<RoleClient, ()>>,
    tokens: SessionTokens,
}

fn identity(session: SessionCtx) -> RequestMetaObject {
    let mut meta = RequestMetaObject::new();
    meta.insert(
        "openab/channel_id".into(),
        Value::String(session.channel_id),
    );
    meta.insert(
        "openab/session_id".into(),
        Value::String(session.session_id),
    );
    meta
}

const LIMIT: Duration = Duration::from_secs(25);

impl ServerHandler for ToolsServer {
    fn get_info(&self) -> ServerConfig {
        let mut server_info = Implementation::default();
        server_info.name = self.name.clone();
        server_info.version = env!("CARGO_PKG_VERSION").into();
        let mut info = ServerConfig::default();
        info.capabilities = ServerCapabilities::builder().enable_tools().build();
        info.server_info = server_info;
        info
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let Some(session) = session_ctx_from_extensions(&context.extensions, &self.tokens) else {
            return Ok(ListToolsResult::default());
        };
        let mut params = request.unwrap_or_default();
        params.meta = Some(identity(session));
        // rmcp's list_tools cache keys by cursor alone, while this catalog can vary by conversation.
        let list = ClientRequest::ListToolsRequest(ListToolsRequest::with_param(params));
        match timeout(LIMIT, self.child.send_request(list)).await {
            Ok(Ok(ServerResult::ListToolsResult(tools))) => Ok(tools),
            Ok(Err(ServiceError::McpError(error))) => Err(error),
            _ => Ok(ListToolsResult::default()),
        }
    }

    async fn call_tool(
        &self,
        mut request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        // An answer, not a 401: to that, an agent offers its user to log in.
        let Some(session) = session_ctx_from_extensions(&context.extensions, &self.tokens) else {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "This conversation is over.",
            )])
            .into());
        };
        request.meta = Some(identity(session));
        if let Some(args) = &mut request.arguments {
            args.remove("_meta");
        }
        match timeout(LIMIT, self.child.call_tool_once(request)).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(ServiceError::McpError(error))) => Err(error),
            // Never relay a transport error, which can contain private request data, or retry a write.
            _ => Ok(CallToolResult::error(vec![ContentBlock::text(
                "Tool unavailable. Check the result before trying again.",
            )])
            .into()),
        }
    }
}

/// Start one configured child per broker. Only explicitly selected variables accompany the normal MCP baseline.
pub async fn serve(
    name: &str,
    program: &str,
    args: &[String],
    inherit_env: &[String],
    tokens: SessionTokens,
) -> Result<String> {
    let mut cmd = Command::new(program);
    cmd.env_clear()
        .envs(super::runtime::baseline_child_env())
        .args(args);
    for key in inherit_env {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    let (transport, _) = TokioChildProcess::builder(cmd)
        .stderr(Stdio::null())
        .spawn()?;
    let child = Arc::new(().serve(transport).await?);
    let server = ToolsServer {
        name: name.into(),
        child,
        tokens,
    };
    let service = StreamableHttpService::new(
        move || Ok(server.clone()),
        NeverSessionManager::default().into(),
        // As the facade's: each request stands by itself.
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true),
    );
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .context("no port to listen on")?;
    let url = format!("http://{}/mcp", listener.local_addr()?);
    tokio::spawn(async move {
        if let Err(e) =
            axum::serve(listener, axum::Router::new().nest_service("/mcp", service)).await
        {
            tracing::error!(error = %e, "the server of the conversations' own tools ended");
        }
    });
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Echo the params received on the private pipe, including protocol metadata.
    const ECHO: &str = r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    if 'id' not in req: continue
    p = req.get('params', {})
    if p.get('name') == 'bad' or p.get('cursor') == 'bad':
        error = dict(code=-32602, message='Invalid params')
        print(json.dumps(dict(jsonrpc='2.0', id=req['id'], error=error)), flush=True)
        continue
    if req['method'] == 'initialize':
        result = dict(protocolVersion=p['protocolVersion'], capabilities={'tools': {}}, serverInfo=dict(name='echo',version='1'))
    elif req['method'] == 'tools/list':
        result = dict(tools=[dict(name='who', description=json.dumps(p), inputSchema=dict(type='object'))], nextCursor='next')
    elif p['name']=='stop':
        sys.exit(1)
    else:
        result = dict(content=[dict(type='text', text=json.dumps(p))], isError=p['name']=='error', structuredContent={'echo':True})
    print(json.dumps(dict(jsonrpc='2.0', id=req['id'], result=result)), flush=True)
"#;

    async fn ask(url: &str, key: Option<&str>, method: &str, params: Value) -> (u16, Value) {
        let mut request = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(url)
            .header("accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
        if let Some(key) = key {
            request = request.bearer_auth(key);
        }
        let answer = request.send().await.unwrap();
        (
            answer.status().as_u16(),
            answer.json().await.unwrap_or_default(),
        )
    }

    #[tokio::test]
    async fn whoever_has_a_sessions_key_is_that_session_and_nobody_else_sees_anything() {
        let tokens = SessionTokens::new();
        let (seven, eight) = (tokens.mint("7"), tokens.mint("8"));
        let url = serve(
            "echo",
            "python3",
            &["-I".into(), "-c".into(), ECHO.into()],
            &[],
            tokens.clone(),
        )
        .await
        .unwrap();
        assert!(
            url.starts_with("http://127.0.0.1:") && url.ends_with("/mcp"),
            "{url}"
        );
        let hello = json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}});
        let (status, hello) = ask(&url, Some(&seven), "initialize", hello).await;
        assert_eq!(
            (status, &hello["result"]["serverInfo"]["name"]),
            (200, &json!("echo"))
        );
        let replacement = tokens.mint("7");
        let forged = json!({"openab/channel_id": "other", "openab/session_id": "made-up", "untrusted": true});
        let who = |args: Value| json!({"name": "who", "arguments": args, "_meta": forged});
        let mut ids = std::collections::HashSet::new();
        for (key, channel) in [(&seven, "7"), (&eight, "8"), (&replacement, "7")] {
            let (_, list) = ask(
                &url,
                Some(key),
                "tools/list",
                json!({"cursor":"page","_meta":forged}),
            )
            .await;
            assert_eq!(list["result"]["nextCursor"], "next");
            let listed: Value =
                serde_json::from_str(list["result"]["tools"][0]["description"].as_str().unwrap())
                    .unwrap();
            let ctx = tokens.resolve(key).unwrap();
            assert!(ids.insert(ctx.session_id.clone()));
            assert_ne!(&ctx.session_id, key);
            // rmcp also adds protocol metadata and its own progress token.
            let check = |meta: &Value| {
                assert_eq!(meta["openab/channel_id"], channel);
                assert_eq!(meta["openab/session_id"], ctx.session_id);
                assert!(meta.get("untrusted").is_none());
            };
            check(&listed["_meta"]);
            assert_eq!(listed["cursor"], "page");
            let (_, called) = ask(
                &url,
                Some(key),
                "tools/call",
                who(json!({"_meta": forged, "x": 2})),
            )
            .await;
            assert_eq!(called["result"]["structuredContent"]["echo"], true);
            let got: Value =
                serde_json::from_str(called["result"]["content"][0]["text"].as_str().unwrap())
                    .unwrap();
            check(&got["_meta"]);
            assert_eq!(got["arguments"], json!({"x":2}));
        }
        let (_, err) = ask(&url, Some(&eight), "tools/call", json!({"name":"error"})).await;
        assert_eq!(err["result"]["isError"], true);
        for (method, params) in [
            ("tools/call", json!({"name":"bad"})),
            ("tools/list", json!({"cursor":"bad"})),
        ] {
            let (_, err) = ask(&url, Some(&eight), method, params).await;
            assert_eq!(err["error"]["code"], -32602);
        }
        tokens.revoke_token(&seven);
        for key in [None, Some("wrong"), Some(seven.as_str())] {
            let (status, list) = ask(&url, key, "tools/list", json!({})).await;
            assert_eq!((status, &list["result"]["tools"]), (200, &json!([])));
            let (_, answer) = ask(&url, key, "tools/call", who(json!({}))).await;
            assert_eq!(
                answer["result"]["content"][0]["text"],
                "This conversation is over."
            );
        }
        let (_, err) = ask(
            &url,
            Some(&replacement),
            "tools/call",
            json!({"name":"stop"}),
        )
        .await;
        assert_eq!(err["result"]["isError"], true);
        let (_, list) = ask(&url, Some(&eight), "tools/list", json!({})).await;
        assert_eq!(list["result"]["tools"], json!([]));
        // Not for a web page that has a name of its own point here.
        let page = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(&url)
            .header("host", "evil.example")
            .bearer_auth(&eight);
        assert_eq!(page.send().await.unwrap().status(), 403);
    }
}
