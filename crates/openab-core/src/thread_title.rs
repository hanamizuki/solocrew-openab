//! fork: a thread the bot opened begins with the start of its first message for a name. Once the agent has made up a
//! title for the conversation, the thread takes that instead: once, and only while it is still called what the bot
//! called it.

use crate::adapter::{ChannelRef, ChatAdapter};
use crate::format::{shorten_at_word, without_ids_and_links};
use regex::Regex;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use tokio::sync::watch;

/// The titles an agent gives one session, as they come.
pub struct Titles {
    pub session: String,
    /// The last title of each session of the agent's process, by its ID: Codex titles its subagents' too.
    pub given: watch::Receiver<HashMap<String, String>>,
}

/// Whether the titles of an agent (`agentInfo.name`) are used. An agent is added once it was seen to title a
/// conversation in the language it is held in; codex-acp 2.13.0 did, in Chinese, Japanese and English.
pub(crate) fn are_used(agent_name: &str) -> bool {
    agent_name.contains("codex-acp")
}

/// Name `thread`, opened as `opened_as` for `prompt`, after the first of `titles` that will do. Ends with the agent's
/// process if none comes. `senders` is the JSON the agent read before the prompt.
pub(crate) async fn name_after(
    mut titles: Titles,
    adapter: Arc<dyn ChatAdapter>,
    thread: ChannelRef,
    opened_as: String,
    prompt: String,
    senders: Vec<String>,
) {
    while titles.given.changed().await.is_ok() {
        let given = titles.given.borrow_and_update().get(&titles.session).cloned();
        let Some(title) = given.and_then(|title| usable(&title, &opened_as, &prompt, &senders)) else {
            continue;
        };
        match rename(adapter.as_ref(), &thread, &opened_as, &prompt, &title).await {
            Ok(false) => {}
            Ok(true) => return,
            Err(e) => {
                tracing::warn!(thread = %thread.channel_id, error = %e, "couldn't name the thread after the agent's title");
                return;
            }
        }
    }
}

/// Whether that settles it; not where `title` has the channel's name in it, as the next one may do.
async fn rename(
    adapter: &dyn ChatAdapter,
    thread: &ChannelRef,
    opened_as: &str,
    prompt: &str,
    title: &str,
) -> anyhow::Result<bool> {
    if let Some(parent) = &thread.parent_id {
        let channel = adapter.channel_name(parent).await?;
        if channel.is_some_and(|name| names(title, &name) && !names(prompt, &name)) {
            return Ok(false);
        }
    }
    // Last, right before the rename: somebody may have named it in the meantime.
    if adapter.channel_name(&thread.channel_id).await?.as_deref() != Some(opened_as) {
        return Ok(true);
    }
    adapter.rename_thread(thread, title).await?;
    Ok(true)
}

/// `title` as a thread's name, or `None` where the start of the message is the better one.
fn usable(title: &str, opened_as: &str, prompt: &str, senders: &[String]) -> Option<String> {
    let (title, prompt) = (tidy(title), without_ids_and_links(prompt));
    let start = |text: &str| text.trim_end_matches(['.', '…']).to_lowercase();
    // The message, or as much of it as the thread is called by now; a shorter start may be a good title.
    let is_cut = title.ends_with("...") || title.ends_with('…');
    let as_long = start(&title).chars().count() >= start(opened_as).chars().count();
    let repeats = (is_cut || as_long) && prompt.to_lowercase().starts_with(&start(&title));
    if !title.contains(char::is_alphanumeric) || repeats || tells_of_sender(&title, &prompt, senders) {
        return None;
    }
    Some(shorten_at_word(&title, 60))
}

/// One line without Markdown or quotes around it.
fn tidy(title: &str) -> String {
    static START_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(?:#+|>|[-+])\s+").unwrap());
    let title = without_ids_and_links(title).replace(['*', '`'], "").replace("~~", "");
    let title = START_RE.replace(title.trim(), "");
    let inside = |(open, close): (char, char)| {
        let inner = title.strip_prefix(open)?.strip_suffix(close)?;
        // Not where the quotes are of two things: 「A」和「B」.
        (!inner.contains([open, close])).then(|| inner.trim().to_string())
    };
    [('"', '"'), ('\'', '\''), ('“', '”'), ('‘', '’'), ('「', '」'), ('『', '』'), ('«', '»'), ('_', '_')]
        .into_iter()
        .find_map(inside)
        .unwrap_or_else(|| title.to_string())
}

/// Whether `title` has something of what the agent read about the sender that the prompt itself doesn't: an ID, a
/// name, or words of the format it comes in.
fn tells_of_sender(title: &str, prompt: &str, senders: &[String]) -> bool {
    // Longer than a date, 20261227.
    static ID_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d{9,}").unwrap());
    let from_it = |what: &str| names(title, what) && !names(prompt, what);
    if ID_RE.find_iter(title).any(|id| !prompt.contains(id.as_str()))
        || ["sender_context", "openab"].into_iter().any(from_it)
    {
        return true;
    }
    senders.iter().any(|sender| {
        let Ok(serde_json::Value::Object(fields)) = serde_json::from_str(sender) else {
            return true;
        };
        fields.iter().any(|(key, value)| {
            let value = value.as_str().unwrap_or_default();
            // Keys of one word, `channel` say, are words a title may well have, and so is `you`, for the agent.
            (key.contains('_') && from_it(key))
                || (value != "you" && value.chars().count() > 1 && from_it(value))
                || (key.ends_with("_name") && parts_of_name(value).any(from_it))
        })
    })
}

/// What somebody may be called by: each word of a name, and a Chinese one without the family name.
fn parts_of_name(name: &str) -> impl Iterator<Item = &str> {
    let is_han = |c: char| matches!(c, '\u{4E00}'..='\u{9FFF}');
    name.split(|c: char| !c.is_alphanumeric())
        .flat_map(move |word| {
            let given = word.chars().next().filter(|_| word.chars().all(is_han)).map(|first| &word[first.len_utf8()..]);
            [Some(word), given]
        })
        .flatten()
        .filter(|part| part.chars().count() > 1)
}

/// Whether `text` has `what` as words of its own, in any case and with `_` and `-` for spaces.
fn names(text: &str, what: &str) -> bool {
    let plain = |text: &str| text.to_lowercase().replace(['_', '-'], " ");
    let (text, what) = (plain(text), plain(what));
    let in_word = |a: Option<char>, b: Option<char>| {
        a.zip(b).is_some_and(|(a, b)| a.is_ascii_alphanumeric() && b.is_ascii_alphanumeric())
    };
    !what.trim().is_empty()
        && text.match_indices(&what).any(|(at, _)| {
            !in_word(text[..at].chars().next_back(), what.chars().next())
                && !in_word(what.chars().next_back(), text[at + what.len()..].chars().next())
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::MessageRef;
    use anyhow::Result;
    use std::sync::Mutex;

    const SENDER: &str = r#"{"schema":"openab.sender.v1","sender_id":"1300000000000000101","sender_name":"awu1990","display_name":"Amy Wu 王小明","channel":"discord","channel_id":"1300000000000000202","is_bot":false}"#;

    fn title(title: &str, prompt: &str) -> Option<String> {
        usable(title, &crate::format::shorten_thread_name(prompt), prompt, &[SENDER.into()])
    }

    #[test]
    fn a_title_is_tidied() {
        for (given, name) in [
            ("電子報開信率\n驟降原因", "電子報開信率 驟降原因"),
            ("\"Houseplant newsletter\"", "Houseplant newsletter"),
            ("## **「開信率分析」**", "開信率分析"),
            ("_Weekend plans_", "Weekend plans"),
            ("「開信率」和「點擊率」", "「開信率」和「點擊率」"),
            ("Fix `parse_date` in [utils](https://example.com)", "Fix parse_date in utils"),
            (
                "Comparing the quarterly newsletter open rates with those of last year",
                "Comparing the quarterly newsletter open rates with those of...",
            ),
        ] {
            assert_eq!(title(given, "hi").as_deref(), Some(name));
        }
    }

    #[test]
    fn a_title_that_says_nothing_new_is_not_used() {
        assert_eq!(title(" ** ", "hi"), None);
        assert_eq!(title("...", "hi"), None);
        assert_eq!(title("---", "hi"), None);
        let long = "<@123> Compare the quarterly newsletter numbers with last year's, please";
        assert_eq!(title(long, long), None);
        // The start of a message can be what it is about.
        assert!(title("電子報開信率", "電子報開信率掉了一半，可能是什麼原因？").is_some());
        assert_eq!(title("Fix the login page", "fix the login page"), None);
        assert_eq!(title("Compare the quarterly...", "Compare the quarterly newsletter numbers with last year"), None);
    }

    #[test]
    fn nothing_about_the_sender_gets_into_a_name() {
        let prompt = "幫我想三個週末活動";
        for given in [
            // What codex-acp gives when it can't make a title up: all it was sent.
            &format!("<sender_context> {SENDER} </sender_context> {prompt}"),
            "Sender context 與週末活動",
            "Discord 週末活動",
            "Amy Wu 的週末活動",
            "給 amy 的週末活動",
            "awu1990 的週末活動",
            "小明的週末活動",
            "1300000000000000202 週末活動",
            "週末活動 130000000",
            "Handling sender_id and weekend plans",
            "OpenAB weekend plans",
        ] {
            assert_eq!(title(given, prompt), None, "{given}");
        }
        // Part of another word, or what the message itself is about.
        assert!(title("Family weekend plans", prompt).is_some());
        assert!(title("Dreamy weekend plans", prompt).is_some());
        assert!(title("Discord 機器人設定", "怎麼設定 discord 的機器人？").is_some());
        assert!(title("What sender_id means", "Explain sender_id to me").is_some());
        assert!(title("20261227 weekend plans", prompt).is_some());
        // A mention is no name, even one the message has.
        assert_eq!(title("Telling <@1300000000000000999> the plans", "tell <@1300000000000000999>").unwrap(), "Telling the plans");
        let you = SENDER.replace('}', r#","in_reply_to_user":"you"}"#);
        assert!(usable("What you need", "x", prompt, &[you]).is_some());
        // JSON that can't be read can't be checked for.
        assert_eq!(usable("Weekend plans", "x", prompt, &["{".into()]), None);
    }

    /// A server with one channel and a thread in it.
    struct Server {
        thread: &'static str,
        channel: &'static str,
        refuses: bool,
        renames: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl ChatAdapter for Server {
        fn platform(&self) -> &'static str {
            "discord"
        }
        fn message_limit(&self) -> usize {
            2000
        }
        async fn send_message(&self, channel: &ChannelRef, _: &str) -> Result<MessageRef> {
            Ok(MessageRef { channel: channel.clone(), message_id: "9".into() })
        }
        async fn create_thread(&self, _: &ChannelRef, _: &MessageRef, _: &str) -> Result<ChannelRef> {
            unreachable!()
        }
        async fn add_reaction(&self, _: &MessageRef, _: &str) -> Result<()> {
            Ok(())
        }
        async fn remove_reaction(&self, _: &MessageRef, _: &str) -> Result<()> {
            Ok(())
        }
        fn use_streaming(&self, _: bool) -> bool {
            false
        }
        async fn channel_name(&self, id: &str) -> Result<Option<String>> {
            Ok(Some(if id == "2" { self.channel } else { self.thread }.to_string()))
        }
        async fn rename_thread(&self, channel: &ChannelRef, title: &str) -> Result<()> {
            assert_eq!(channel.channel_id, "3");
            self.renames.lock().unwrap().push(title.to_string());
            if self.refuses { Err(anyhow::anyhow!("429")) } else { Ok(()) }
        }
    }

    /// What a thread opened as "hi" is renamed to when the agent gives `titles`, each with its session.
    async fn renames(thread: &'static str, channel: &'static str, refuses: bool, titles: &[(&str, &str)]) -> Vec<String> {
        let server = Arc::new(Server { thread, channel, refuses, renames: Mutex::default() });
        let (give, given) = watch::channel(HashMap::new());
        let place = ChannelRef {
            platform: "discord".into(),
            channel_id: "3".into(),
            thread_id: None,
            parent_id: Some("2".into()),
            origin_event_id: None,
        };
        let titles_of_s = Titles { session: "s".into(), given };
        let task = tokio::spawn(name_after(titles_of_s, server.clone(), place, "hi".into(), "hi".into(), vec![SENDER.into()]));
        for (session, title) in titles {
            give.send_modify(|given| {
                given.insert(session.to_string(), title.to_string());
            });
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
        }
        // The agent's process ends.
        drop(give);
        task.await.unwrap();
        let renames = server.renames.lock().unwrap().clone();
        renames
    }

    #[tokio::test]
    async fn a_thread_is_renamed_once_and_only_as_the_bot_left_it() {
        let two = [("s", "Weekend plans"), ("s", "Better plans")];
        assert_eq!(renames("hi", "juno", false, &two).await, ["Weekend plans"]);
        // Refused by the server: not tried again.
        assert_eq!(renames("hi", "juno", true, &two).await, ["Weekend plans"]);
        // Somebody named it.
        assert!(renames("Ben's plans", "juno", false, &two).await.is_empty());
        // The channel's name.
        assert_eq!(renames("hi", "weekend", false, &two).await, ["Better plans"]);
        // A subagent's title and one that won't do are passed over.
        let later = [("child", "Subtask"), ("s", "hi"), ("s", "Weekend plans")];
        assert_eq!(renames("hi", "juno", false, &later).await, ["Weekend plans"]);
        assert!(renames("hi", "juno", false, &[]).await.is_empty());
    }

    /// The first message of a thread, through the dispatcher and a CLI that gives its title once it has answered.
    /// Returns what the thread was renamed to.
    async fn first_turn(agent: &str, opened_as: Option<&str>, prompt: &str) -> Vec<String> {
        const CLI: &str = r#"while IFS= read -r l; do
id=$(printf '%s' "$l" | sed 's/.*"id":\([0-9]*\).*/\1/')
case "$l" in
*'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":'"$id"',"result":{"agentInfo":{"name":"AGENT"},"agentCapabilities":{}}}';;
*'"method":"session/new"'*) echo '{"jsonrpc":"2.0","id":'"$id"',"result":{"sessionId":"s-1"}}';;
*'"method":"session/prompt"'*)
  echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Done."}}}}'
  echo '{"jsonrpc":"2.0","id":'"$id"',"result":{"stopReason":"end_turn"}}'
  sleep 0.5
  echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s-1","update":{"sessionUpdate":"session_info_update","title":"Weekend plans"}}}';;
esac
done"#;
        let dir = tempfile::tempdir().unwrap();
        let agent = crate::config::AgentConfig {
            command: "sh".into(),
            args: vec!["-c".into(), CLI.replace("AGENT", agent)],
            working_dir: "/tmp".into(),
            ..Default::default()
        };
        let pool = crate::acp::SessionPool::new_in(agent, 1, 60, Default::default(), dir.path().to_path_buf());
        let router = Arc::new(crate::adapter::AdapterRouter::new(
            Arc::new(pool),
            crate::config::ReactionsConfig::default(),
            crate::markdown::TableMode::Off,
            crate::config::default_prompt_hard_timeout_secs(),
            crate::config::default_liveness_check_secs(),
            Default::default(),
            dir.path().to_path_buf(),
        ));
        let dispatcher = crate::dispatch::Dispatcher::with_idle_timeout(
            router,
            10,
            24_000,
            crate::dispatch::BatchGrouping::Thread,
            std::time::Duration::from_secs(60),
        );
        let server = Arc::new(Server { thread: "hi", channel: "juno", refuses: false, renames: Mutex::default() });
        let place = ChannelRef {
            platform: "discord".into(),
            channel_id: "3".into(),
            thread_id: None,
            parent_id: Some("2".into()),
            origin_event_id: None,
        };
        let message = crate::dispatch::BufferedMessage {
            sender_json: SENDER.into(),
            sender_name: "amy".into(),
            prompt: prompt.into(),
            extra_blocks: vec![],
            trigger_msg: MessageRef { channel: place.clone(), message_id: "3".into() },
            arrived_at: std::time::Instant::now(),
            estimated_tokens: 1,
            other_bot_present: false,
            recipient: None,
            is_request: false,
            may_go_unanswered: false,
            opened_as: opened_as.map(str::to_string),
        };
        dispatcher.submit("discord:3".into(), place, server.clone(), message).await.unwrap();
        // Past the agent's title, so that a second rename is seen.
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let renames = server.renames.lock().unwrap().clone();
        renames
    }

    #[tokio::test]
    async fn a_title_that_comes_after_the_answer_names_the_thread() {
        let codex = "@agentclientprotocol/codex-acp";
        let (named, others, unknown, own) = tokio::join!(
            first_turn(codex, Some("hi"), "hi"),
            // A thread the bot didn't open.
            first_turn(codex, None, "hi"),
            // An agent whose titles aren't used.
            first_turn("mock", Some("hi"), "hi"),
            // The owner's own title, over the agent's.
            first_turn(codex, Some("hi"), "[[title:Mine]]\nhi"),
        );
        assert_eq!(named, ["Weekend plans"]);
        assert!(others.is_empty() && unknown.is_empty());
        assert_eq!(own, ["Mine"]);
    }
}
