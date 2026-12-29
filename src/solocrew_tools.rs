//! fork: the tools the conversations of a bot on a SoloCrew server have from OpenAB itself (`[discord] base_url`).

use std::sync::Arc;

use anyhow::{bail, Result};
use openab_core::acp::Tools;
use openab_core::{discord, solocrew_links};
use openab_mcp::mcp::sources::{CapabilitySource, SessionCtx, SessionTokens};
use openab_mcp::rmcp::model::Tool;
use serde_json::{json, Map, Value};

const READ: &str = "read_solocrew";

struct SoloCrewTools {
    http: serenity::http::Http,
    tools: Vec<Tool>,
}

impl SoloCrewTools {
    fn new(http: serenity::http::Http, site: &str) -> Self {
        let host = site.split_once("://").map_or(site, |(_, host)| host);
        let Value::Object(takes) = json!({
            "type": "object",
            "properties": {
                "link": {"type": "string", "description": "The whole link, as it was given"},
                "before": {"type": "string", "description": "For the messages before those of an answer: the number that answer gave"},
                "search": {"type": "string", "description": "For the messages of that chat, or the posts of that board, with these words"},
            },
            "required": ["link"],
        }) else {
            unreachable!("an object")
        };
        let about = format!("Read a SoloCrew link (a channel, thread, board or message). Use this for every link to this SoloCrew site; opening it as a web page only shows a login. Its links begin with {site}/channels/ or solocrew://{host}/channels/.");
        Self { http, tools: vec![Tool::new(READ, about, Arc::new(takes))] }
    }
}

#[async_trait::async_trait]
impl CapabilitySource for SoloCrewTools {
    fn provider(&self) -> &str {
        "solocrew"
    }

    fn requires_session(&self) -> bool {
        true
    }

    fn tools(&self, _: Option<&SessionCtx>) -> Vec<Tool> {
        self.tools.clone()
    }

    /// Where it is asked goes by the session, never by what the agent says.
    async fn call(&self, session: Option<&SessionCtx>, tool: &str, args: &Map<String, Value>) -> Result<(Value, bool)> {
        let Some(SessionCtx { channel_id: from }) = session else { bail!("no conversation") };
        if tool != READ {
            bail!("There is no tool {tool:?} here: {READ} is the one.");
        }
        // Some write a number as one, though it is asked for as text.
        let given = |name: &str| match args.get(name)? {
            Value::String(text) => Some(text.clone()),
            Value::Number(number) => Some(number.to_string()),
            _ => None,
        };
        let Some(link) = given("link") else { bail!("It takes a link.") };
        let (before, search) = (given("before"), given("search"));
        Ok(match solocrew_links::read(&self.http, from, &link, before.as_deref(), search.as_deref()).await {
            Ok(text) => (Value::String(text), false),
            Err(why) => (Value::String(why), true),
        })
    }
}

/// Their server, where the bot is on one. Without it the bot answers all the same.
pub async fn start(cfg: &openab_core::config::DiscordConfig, text_only: bool) -> Option<Tools> {
    if text_only {
        return None;
    }
    let tools = SoloCrewTools::new(discord::build_http(cfg), cfg.base_url.as_deref()?);
    let tokens = SessionTokens::new();
    match openab_mcp::mcp::tools::serve(Arc::new(tools), tokens.clone()).await {
        Ok(url) => Some(Tools { url, keys: Arc::new(crate::Registrar(tokens)) }),
        Err(e) => {
            tracing::warn!(error = %format!("{e:#}"), "conversations go without the tool that reads SoloCrew links");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A SoloCrew server that answers with what it was asked for.
    async fn site() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let site = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let mut length = 0;
                while !String::from_utf8_lossy(&buf[..length]).ends_with('}') {
                    length += sock.read(&mut buf[length..]).await.unwrap();
                }
                let request = String::from_utf8_lossy(&buf[..length]).to_string();
                let answer = json!({"text": request.split_once("\r\n\r\n").unwrap().1, "before": null}).to_string();
                let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", answer.len());
                let _ = sock.write_all((head + &answer).as_bytes()).await;
            }
        });
        site
    }

    #[tokio::test]
    async fn each_conversation_reads_for_the_channel_its_key_is_for_whatever_it_says() {
        let on = |site: Option<&str>| serde_json::from_value(json!({"bot_token": "fake-test-token", "base_url": site})).unwrap();
        assert!(start(&on(None), false).await.is_none(), "not on Discord");
        let site = site().await;
        let cfg = on(Some(&site));
        assert!(start(&cfg, true).await.is_none());
        let tools = start(&cfg, false).await.unwrap();
        let (here, there) = (tools.keys.mint("7"), tools.keys.mint("8"));
        let seen = Mutex::new(Vec::new());
        let ask = async |key: &str, method: &str, params: Value| {
            let request = reqwest::Client::builder().no_proxy().build().unwrap().post(&tools.url).bearer_auth(key)
                .header("accept", "application/json, text/event-stream")
                .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
            let text = request.send().await.unwrap().text().await.unwrap();
            seen.lock().unwrap().push(text.clone());
            serde_json::from_str::<Value>(&text).unwrap()["result"].take()
        };
        let list = ask(&here, "tools/list", json!({})).await;
        assert_eq!(list["tools"].as_array().unwrap().len(), 1);
        let about = list["tools"][0]["description"].as_str().unwrap();
        assert!(about.starts_with("Read a SoloCrew link (") && about.contains(&format!("{site}/channels/")), "{about}");
        assert!(about.contains(&format!("solocrew://{}/channels/", &site[7..])), "{about}");
        assert!(list["tools"][0]["inputSchema"]["properties"].get("from").is_none());
        let read = async |key: &str, arguments: Value| {
            let answer = ask(key, "tools/call", json!({"name": "read_solocrew", "arguments": arguments})).await;
            (answer["content"][0]["text"].as_str().unwrap().to_string(), answer["isError"] == true)
        };
        let asked = async |key: &str, arguments: Value| {
            let (text, is_error) = read(key, arguments).await;
            assert!(!is_error, "{text}");
            serde_json::from_str::<Value>(&text).unwrap()
        };
        assert_eq!(asked(&here, json!({"link": "l", "from": "8"})).await, json!({"link": "l", "from": "7"}));
        assert_eq!(
            asked(&there, json!({"link": "l", "before": 1586670099257884672_u64, "search": null})).await,
            json!({"link": "l", "from": "8", "before": "1586670099257884672"})
        );
        assert_eq!(read(&here, json!({})).await, ("It takes a link.".into(), true));
        let other = ask(&here, "tools/call", json!({"name": "delete_all", "arguments": {}})).await;
        assert_eq!(other["isError"], true);
        tools.keys.revoke(&here);
        assert!(read(&here, json!({"link": "l"})).await.1, "over");
        assert!(seen.lock().unwrap().iter().all(|text| !text.contains("fake-test-token") && !text.contains(&there)));
    }
}
