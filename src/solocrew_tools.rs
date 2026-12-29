//! fork: the tools the conversations of a bot on a SoloCrew server have from OpenAB itself (`[discord] base_url`).

use std::sync::Arc;

use anyhow::{bail, Result};
use openab_core::acp::Tools;
use openab_core::{discord, solocrew_keys::Keys, solocrew_links};
use openab_mcp::mcp::sources::{CapabilitySource, SessionCtx, SessionTokens};
use openab_mcp::rmcp::model::Tool;
use serde_json::{json, Map, Value};

const READ: &str = "read_solocrew";

struct SoloCrewTools {
    http: serenity::http::Http,
    tools: Vec<Tool>,
    keys: Option<Keys>,
}

impl SoloCrewTools {
    fn new(http: serenity::http::Http, site: &str, keys: Option<Keys>) -> Self {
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
        let mut tools = vec![Tool::new(READ, about, Arc::new(takes))];
        if keys.is_some() {
            tools.push(serde_json::from_str(include_str!("request-key.json"))
                .expect("packaged key request"));
        }
        Self { http, tools, keys }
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
    async fn call(
        &self,
        session: Option<&SessionCtx>,
        tool: &str,
        args: &Map<String, Value>,
    ) -> Result<(Value, bool)> {
        let Some(SessionCtx { channel_id: from }) = session else {
            bail!("no conversation")
        };
        if let ("request_key", Some(keys)) = (tool, &self.keys) {
            return Ok(match keys.ask(&self.http, from, args).await {
                Ok(text) => (json!(text), false),
                Err(reason) => (json!(reason), true),
            });
        }
        if tool != READ {
            bail!("No such SoloCrew tool.");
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
pub async fn start(
    cfg: &openab_core::config::DiscordConfig,
    text_only: bool,
    can_request_keys: bool,
) -> Option<Tools> {
    if text_only {
        return None;
    }
    let tools = SoloCrewTools::new(
        discord::build_http(cfg),
        cfg.base_url.as_deref()?,
        Keys::enabled(cfg, can_request_keys),
    );
    let tokens = SessionTokens::new();
    match openab_mcp::mcp::tools::serve(Arc::new(tools), tokens.clone()).await {
        Ok(url) => Some(Tools { url, keys: Arc::new(crate::Registrar(tokens)) }),
        Err(e) => {
            tracing::warn!(error = %format!("{e:#}"), "conversations go without the SoloCrew tools");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn request(tools: &Tools, seen: &Mutex<Vec<String>>, key: &str, method: &str, params: Value) -> Value {
        let request = reqwest::Client::builder().no_proxy().build().unwrap().post(&tools.url).bearer_auth(key)
            .header("accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
        let text = request.send().await.unwrap().text().await.unwrap();
        seen.lock().unwrap().push(text.clone());
        serde_json::from_str::<Value>(&text).unwrap()["result"].take()
    }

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
        assert!(start(&on(None), false, true).await.is_none(), "not on Discord");
        let site = site().await;
        let cfg = on(Some(&site));
        assert!(start(&cfg, true, true).await.is_none());
        let tools = start(&cfg, false, false).await.unwrap();
        let (here, there) = (tools.keys.mint("7"), tools.keys.mint("8"));
        let seen = Mutex::new(Vec::new());
        let ask = async |key: &str, method: &str, params: Value| {
            request(&tools, &seen, key, method, params).await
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

    #[tokio::test]
    async fn cards_use_only_the_current_channel_and_owner_and_clean_up_incomplete_details() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let site = format!("http://{}", listener.local_addr().unwrap());
        let cfg = serde_json::from_value(json!({"bot_token":"fake-test-token","base_url":site,"allowed_users":["3"],"locale":"ZH-TW"})).unwrap();
        let tools = start(&cfg, false, true).await.unwrap();
        let key = tools.keys.mint("7");
        let seen = Mutex::new(Vec::new());
        let send = async |method: &str, params: Value| {
            request(&tools, &seen, &key, method, params).await
        };
        let listing = send("tools/list", json!({})).await;
        let schema = listing["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "request_key")
            .unwrap();
        assert!(schema["inputSchema"]["properties"].get("value").is_none());
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, body) in [
                ("200 OK", ""),
                ("200 OK", r#"{"id":"20"}"#),
                ("204 No Content", ""),
                ("200 OK", r#"{"id":"21"}"#),
                ("403 Forbidden", ""),
                ("204 No Content", ""),
            ] {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0; 8192];
                let mut n = 0;
                loop {
                    let read = sock.read(&mut buf[n..]).await.unwrap();
                    assert_ne!(read, 0);
                    n += read;
                    if buf[..n].ends_with(b"}")
                        || (buf.starts_with(b"DELETE ") && buf[..n].ends_with(b"\r\n\r\n"))
                    {
                        break;
                    }
                }
                let raw = std::str::from_utf8(&buf[..n]).unwrap();
                let (header, data) = raw.split_once("\r\n\r\n").unwrap();
                let body_in = if data.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_str(data).unwrap()
                };
                requests.push((header.lines().next().unwrap().to_owned(), body_in));
                let reply = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(reply.as_bytes()).await.unwrap();
            }
            requests
        });
        let call = async |args: Value| {
            send("tools/call", json!({"name":"request_key","arguments":args})).await
        };
        let save = json!({"name":"INVENTORY_TOKEN","purpose":"Coffee Lab"});
        let mut once = save.clone();
        once["channel"] = json!("8");
        assert_eq!(call(once.clone()).await["isError"], true);
        once.as_object_mut().unwrap().remove("channel");
        once["command"] = json!({"program":"wc","args":["-c"],"destination":"Local inventory"});
        assert_ne!(call(once).await["isError"], true);
        assert_eq!(call(save).await["isError"], true);
        assert!(seen.lock().unwrap().iter().all(|text| !text.contains("fake-test-token")
            && !text.contains("INVENTORY_TOKEN") && !text.contains("Coffee Lab")));
        let mut requests = tokio::time::timeout(std::time::Duration::from_secs(4), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(requests.remove(0), requests[0], "recover using the original nonce");
        let path = "/api/v10/channels/7/messages";
        for i in [0, 2] {
            assert_eq!(requests[i].0, format!("POST {path} HTTP/1.1"));
            assert_eq!(
                requests[i].1["content"],
                "<@3> 🔑 需要金鑰。請勿在對話裡貼金鑰或密碼。"
            );
            assert_eq!(requests[i].1["allowed_mentions"], json!({"users":["3"]}));
            let body = requests[i].1.to_string();
            assert!(
                !body.contains("INVENTORY_TOKEN")
                    && !body.contains("Coffee Lab")
                    && !body.contains("wc")
            );
        }
        assert_eq!(
            requests[1].0,
            format!("PUT {path}/20/solocrew/details HTTP/1.1")
        );
        assert_eq!(requests[1].1["about"], "Coffee Lab");
        assert_eq!(
            serde_json::from_str::<Value>(requests[1].1["input"].as_str().unwrap()).unwrap()
                ["command"]["destination"],
            "Local inventory"
        );
        assert_eq!(requests[3].1["input"], "INVENTORY_TOKEN");
        assert_eq!(requests[4].0, format!("DELETE {path}/21 HTTP/1.1"));
    }
}
