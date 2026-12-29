//! Owner-only card details. The conversation, owner and server come from OpenAB, never the tool call.

use crate::{config::DiscordConfig, discord::base_url_client};
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use serenity::http::Http;
use std::{sync::LazyLock, time::Duration};
use uuid::Uuid;

pub struct Keys {
    owner: String,
    zh: bool,
}

fn snowflake(id: &str) -> bool {
    id.bytes().all(|c| c.is_ascii_digit()) && id.parse::<u64>().is_ok_and(|n| n > 0)
}

impl Keys {
    pub fn enabled(cfg: &DiscordConfig, enabled: bool) -> Option<Self> {
        let [owner] = cfg.allowed_users.as_slice() else {
            return None;
        };
        (enabled && cfg.base_url.is_some() && snowflake(owner)).then(|| Self {
            owner: owner.clone(),
            zh: cfg.chinese(),
        })
    }

    pub async fn ask(
        &self,
        http: &Http,
        from: &str,
        args: &Map<String, Value>,
    ) -> Result<&'static str, &'static str> {
        let Some(base) = http.proxy.as_deref().filter(|_| snowflake(from)) else {
            return Err("No SoloCrew conversation.");
        };
        let details = details(args).ok_or("Give an uppercase, non-reserved key name and a one-line purpose. For one use include a tool, arguments and destination. No shell, interpreter or key value.")?;
        let warning = if self.zh {
            "需要金鑰。請勿在對話裡貼金鑰或密碼。"
        } else {
            "Key requested. Never paste keys or passwords in chat."
        };
        let body = json!({
            "content": format!("<@{}> 🔑 {warning}", self.owner),
            "allowed_mentions": {"users":[self.owner]},
            "nonce": &Uuid::new_v4().simple().to_string()[..24],
        });
        let client = base_url_client(base);
        let history = format!("{base}/api/v10/channels/{from}/messages");
        let failed = "Could not leave a key request. Do not repeat it automatically.";
        let request = |r: reqwest::RequestBuilder| {
            r.header("authorization", http.token())
                .timeout(Duration::from_secs(20))
        };
        #[derive(Deserialize)]
        struct Posted {
            id: String,
        }
        // A lost response can leave an unanswerable prompt. The server deduplicates the same nonce.
        let post = async || {
            let response = request(client.post(&history))
                .json(&body)
                .send()
                .await
                .ok()?;
            if !response.status().is_success() {
                return Some(Err(failed));
            }
            let Posted { id } = response.json().await.ok()?;
            snowflake(&id).then_some(Ok(id))
        };
        let id = match post().await {
            Some(result) => result?,
            None => post().await.ok_or(failed)??,
        };
        let card = format!("{history}/{id}");
        let leave = async || {
            request(client.put(format!("{card}/solocrew/details")))
                .json(&details)
                .send()
                .await
        };
        let result = match leave().await {
            Err(_) => leave().await,
            got => got,
        };
        if !result.is_ok_and(|r| r.status().is_success()) {
            if !request(client.delete(card))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                tracing::warn!("Could not withdraw an incomplete key request");
            }
            return Err(failed);
        }
        Ok("Asked the owner. Wait for their reply to this card.")
    }
}

static HIDDEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]").unwrap());

fn details(args: &Map<String, Value>) -> Option<Value> {
    let name = args.get("name")?.as_str()?;
    let purpose = args.get("purpose")?.as_str()?;
    if !key_name(name)
        || purpose.trim().is_empty()
        || purpose.encode_utf16().count() > 1000
        || HIDDEN.is_match(purpose)
    {
        return None;
    }
    let input = match args.get("command") {
        None if args.len() == 2 => name.to_owned(),
        Some(command) if args.len() == 3 => {
            let command = validated(command.as_object()?)?;
            json!({"name":name,"command":command}).to_string()
        }
        _ => return None,
    };
    (input.encode_utf16().count() <= 8000).then(|| json!({"about":purpose,"input":input}))
}

fn key_name(name: &str) -> bool {
    const RESERVED: &str = "CLAUDE_CONFIG_DIR DISCORD_STATE_DIR DISCORD_BOT_TOKEN DISCORD_ACCESS_MODE CLAUDE_ENV_FILE
    CLAUDE_CODE_EFFORT_LEVEL CLAUDE_CODE_SHELL_PREFIX IFS PWD OLDPWD SHELLOPTS BASHOPTS UID EUID PPID PATH HOME SHELL USER LOGNAME TMPDIR TMUX TERM LANG NODE_OPTIONS ENV ZDOTDIR";
    name.len() <= 64
        && name.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
        && name
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
        && !RESERVED.split_ascii_whitespace().any(|word| word == name)
        && ![
            "SOLOCREW_",
            "CLAUDE_CODE_PLUGIN_",
            "DYLD_",
            "LC_",
            "GIT_",
            "BASH_",
            "BUN_",
            "TMUX_",
        ]
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

// Keep the same accepted command shapes as the desktop validator. Both run key-command.cases.json.
fn validated(command: &Map<String, Value>) -> Option<Value> {
    static TOOL: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,79}$").unwrap());
    static VERSION: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[-.]?[0-9]+(?:\.[0-9]+)*[mt]?$").unwrap());
    static VALUE_FLAG: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(?:-b|--(?:body|value|password|token|api-key|secret-value|access-token|auth-token)(?:=|$))").unwrap()
    });
    static ASSIGN: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[a-zA-Z_][a-zA-Z0-9_]*=").unwrap());
    const INTERPRETERS: &str = "sh bash dash ash zsh csh tcsh fish ksh mksh pdksh yash nushell nu pwsh powershell
    python pythonw pypy ipython node nodejs deno bun bunx tsx ts-node osascript osacompile swift swiftc swift-frontend xcrun
    perl ruby php lua luajit tclsh wish java jshell jsc js rscript r groovy kotlin elixir erl escript awk gawk nawk mawk sed expect
    env xargs command exec eval open script sudo su doas nohup nice timeout time arch chroot npx npm pnpm yarn make gmake
    lldb gdb wasi busybox uv uvx parallel watch";
    let via = match command.get("via") {
        Some(method) => method.as_str()?,
        None => "stdin",
    };
    let program = command.get("program")?.as_str()?;
    let destination = command.get("destination")?.as_str()?;
    let args = command.get("args")?.as_array()?;
    if command.len() != 3 + usize::from(command.contains_key("via"))
        || !matches!(via, "stdin" | "env")
        || !TOOL.is_match(program)
        || destination.trim().is_empty()
        || destination.encode_utf16().count() > 120
        || HIDDEN.is_match(destination)
        || args.len() > 128
    {
        return None;
    }
    let lower = program.to_ascii_lowercase();
    let tool = VERSION.replace(&lower, "");
    if INTERPRETERS
        .split_ascii_whitespace()
        .any(|word| word == tool)
    {
        return None;
    }
    for arg in args {
        let a = arg.as_str()?;
        if HIDDEN.is_match(a)
            || VALUE_FLAG.is_match(a)
            || matches!(lower.as_str(), "vercel" | "vc" | "fly" | "flyctl") && a.starts_with("-t")
            || ASSIGN.is_match(a) && !a.split_once('=').is_some_and(|(_, rhs)| rhs == "-")
        {
            return None;
        }
    }
    Some(json!({"program":program,"args":args,"via":via,"destination":destination}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_and_opt_in_must_both_be_unambiguous() {
        let mut cfg: DiscordConfig = serde_json::from_value(
            json!({"base_url":"http://127.0.0.1:9","bot_token":"test","allowed_users":["3"]}),
        )
        .unwrap();
        assert!(Keys::enabled(&cfg, false).is_none());
        assert!(Keys::enabled(&cfg, true).is_some());
        for ids in [vec![], vec!["3", "4"], vec!["owner"], vec!["0"]] {
            cfg.allowed_users = ids.into_iter().map(String::from).collect();
            assert!(Keys::enabled(&cfg, true).is_none());
        }
    }

    #[test]
    fn both_modes_accept_only_metadata() {
        let ask = |args: Value| details(args.as_object().unwrap());
        let mut args = json!({"name":"INVENTORY_TOKEN","purpose":"Daily inventory"});
        assert_eq!(
            ask(args.clone()),
            Some(json!({"input":"INVENTORY_TOKEN","about":"Daily inventory"}))
        );
        for (key, bad) in [
            ("name", "GIT_CONFIG"),
            ("name", "PATH"),
            ("name", "SOLOCREW_KEYS"),
            ("purpose", ""),
            ("purpose", "a\nb"),
            ("channel", "2"),
            ("owner", "3"),
            ("value", "x"),
        ] {
            let mut invalid = args.clone();
            invalid[key] = json!(bad);
            assert!(ask(invalid).is_none());
        }
        args["command"] =
            json!({"program":"wc","args":["-c"],"destination":"Local inventory check"});
        let details = ask(args.clone()).unwrap();
        let input: Value = serde_json::from_str(details["input"].as_str().unwrap()).unwrap();
        assert_eq!(input["command"]["via"], "stdin");
        args["command"]["value"] = json!("x");
        assert!(ask(args).is_none());
    }

    #[test]
    fn desktop_cases() {
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("key-command.cases.json")).unwrap();
        for (i, mut case) in cases.into_iter().enumerate() {
            let obj = case.as_object_mut().unwrap();
            let ok = obj.remove("ok").unwrap().as_bool().unwrap();
            let name = obj.remove("name").unwrap_or(json!("INVENTORY_TOKEN"));
            let purpose = obj.remove("purpose").unwrap_or(json!("Update inventory"));
            let args = json!({"name":name,"purpose":purpose,"command":obj});
            assert_eq!(details(args.as_object().unwrap()).is_some(), ok, "case {i}");
        }
    }
}
