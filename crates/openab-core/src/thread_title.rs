//! fork: a thread the bot opened begins with the start of its first message for a name. Once the agent has made up a
//! title for the conversation, the thread takes that instead: once, and only while it is still called what the bot
//! called it.

use crate::adapter::{ChannelRef, ChatAdapter};
use crate::format::{is_cjk, shorten_at_word, without_ids_and_links};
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
    // The message, or as much of it as the thread is called by now; a shorter start may be a good title, and so may its
    // whole first clause.
    let is_cut = title.ends_with("...") || title.ends_with('…');
    let as_long = start(&title).chars().count() >= start(opened_as).chars().count();
    let is_clause = |rest: &str| rest.starts_with(|c| "，。！？；：,.!?;:".contains(c)) && rest.contains(char::is_alphanumeric);
    let said = prompt.to_lowercase();
    let repeats = said.strip_prefix(&start(&title)).is_some_and(|rest| is_cut || as_long && !is_clause(rest));
    let says_nothing = repeats || start(&title) == start(opened_as) || title.contains("://");
    if !title.contains(char::is_alphanumeric) || says_nothing || !same_language(&title, &prompt) || tells_of_sender(&title, &prompt, senders) {
        return None;
    }
    Some(shorten_at_word(&title, 60))
}

/// Whether `title` is written as `prompt` is: an agent asked in Chinese may still make up an English title. By the
/// letters alone, so it can't tell English from French. People mix English words into Chinese, more of them than Chinese
/// ones at times, so one or two characters are enough to ask for a title that has some: at worst the thread keeps the
/// start of the message. Anything goes for a prompt of a word or two, or a URL or code alone.
fn same_language(title: &str, prompt: &str) -> bool {
    static CODE_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"```.*?(?:```|$)|`[^`]*`|^https?://\S+$").unwrap());
    let count = |text: &str, is: fn(char) -> bool| text.chars().filter(|c| is(*c)).count();
    let words = CODE_RE.replace_all(prompt, " ");
    let (han, kana, hangul) = (count(&words, is_han), count(&words, is_kana), count(&words, is_hangul));
    // A URL, a path or a name in code is no word.
    let latin = words
        .split(|c: char| c.is_whitespace() || is_cjk(c) || is_hangul(c))
        .map(|word| word.trim_matches(|c: char| !c.is_alphanumeric()))
        .filter(|word| !word.is_empty() && word.chars().all(|c| c.is_alphabetic() || "'’-".contains(c)))
        .count();
    let asian = han + kana + hangul;
    if asian < 2 && asian + latin < 3 {
        return true;
    }
    let from_prompt = |is: fn(char) -> bool| title.chars().all(|c| !is(c) || prompt.contains(c));
    if asian == 0 {
        return title.contains(char::is_alphabetic) && !title.contains(is_asian);
    }
    // English about a character or two, or Chinese in English words: only what is right for both.
    if asian < 3 && words.chars().find(|c| c.is_alphabetic()).is_some_and(|c| !is_asian(c)) {
        return title.contains(is_asian) && from_prompt(is_asian);
    }
    // Of the characters Japanese is written with, these are none.
    let is_chinese = words.contains(['這', '麼', '嗎', '們', '幫', '說', '很', '沒', '你', '这', '么', '吗', '们', '帮', '说', '没']);
    if hangul > han + kana {
        title.contains(is_hangul)
    } else if !is_chinese && (kana > 1 || kana * 5 >= asian) {
        title.contains(is_kana)
    } else {
        title.contains(is_han) && from_prompt(is_kana) && from_prompt(is_hangul)
    }
}

fn is_han(c: char) -> bool {
    matches!(c, '\u{3400}'..='\u{9FFF}' | '\u{F900}'..='\u{FAFF}' | '\u{20000}'..='\u{3FFFF}')
}

/// Without the marks both kinds share with Chinese text, `・` among them.
fn is_kana(c: char) -> bool {
    matches!(c, '\u{3041}'..='\u{3096}' | '\u{30A1}'..='\u{30FA}' | '\u{FF66}'..='\u{FF9D}')
}

fn is_hangul(c: char) -> bool {
    matches!(c, '\u{1100}'..='\u{11FF}' | '\u{3130}'..='\u{318F}' | '\u{AC00}'..='\u{D7A3}')
}

fn is_asian(c: char) -> bool {
    is_han(c) || is_kana(c) || is_hangul(c)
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
    name.split(|c: char| !c.is_alphanumeric())
        .flat_map(|word| {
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
        let clause = "電子報開信率與點擊率在過去三個月的變化趨勢";
        assert!(title(clause, &format!("{clause}，幫我畫成圖表並說明原因")).is_some());
        assert_eq!(title(&format!("{clause}，幫我畫成圖表"), &format!("{clause}，幫我畫成圖表並說明原因")), None);
        assert_eq!(title(clause, &format!("{clause}？")), None);
        // What it is called already, and a URL, which it was called without.
        assert_eq!(title("幫我整理成三點", "https://example.com/a 幫我整理成三點"), None);
        assert_eq!(title("Summarise https://example.com/a", "Summarise https://example.com/a, please"), None);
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
            "處理 sender_id 與週末活動",
            "OpenAB 週末活動",
        ] {
            assert_eq!(title(given, prompt), None, "{given}");
        }
        // Part of another word, or what the message itself is about.
        assert!(title("Family 週末活動", prompt).is_some());
        assert!(title("Dreamy 週末活動", prompt).is_some());
        assert!(title("Discord 機器人設定", "怎麼設定 discord 的機器人？").is_some());
        assert!(title("What sender_id means", "Explain sender_id to me").is_some());
        assert!(title("20261227 週末活動", prompt).is_some());
        // A mention is no name, even one the message has.
        assert_eq!(title("Telling <@1300000000000000999> the plans", "tell <@1300000000000000999>").unwrap(), "Telling the plans");
        let you = SENDER.replace('}', r#","in_reply_to_user":"you"}"#);
        assert!(usable("What you need", "x", "hi", &[you]).is_some());
        // JSON that can't be read can't be checked for.
        assert_eq!(usable("週末活動", "x", prompt, &["{".into()]), None);
    }

    #[test]
    fn a_title_is_in_the_language_of_the_message() {
        for (prompt, given, is_used) in [
            ("幫我想三個週末活動", "三個週末活動點子", true),
            ("幫我想三個週末活動", "Three Weekend Activity Ideas", false),
            ("幫我看 README 怎麼寫", "README 寫法", true),
            ("幫我看 README 怎麼寫", "README Writing Help", false),
            // More English words than Chinese ones, in a Chinese sentence.
            ("把 login page button color 改掉", "Change login button color", false),
            ("幫我想三個週末活動", "週末のアイデア", false),
            ("冷蔵庫の卵で作れる料理を教えて", "卵の簡単レシピ", true),
            ("冷蔵庫の卵で作れる料理を教えて", "Easy Egg Recipes", false),
            ("冷蔵庫の卵で作れる料理を教えて", "雞蛋料理", false),
            ("주말에 할 만한 활동을 추천해 줘", "주말 활동 추천", true),
            ("주말에 할 만한 활동을 추천해 줘", "Weekend Activity Ideas", false),
            ("Suggest three things to do this weekend", "Weekend activity ideas", true),
            ("Suggest three things to do this weekend", "週末活動建議", false),
            // What an English message is about.
            ("How do I say 你好 in a formal letter", "Saying 你好 formally", true),
            ("How do I say 你好 in a formal letter", "正式信件問候", false),
            ("How do I say 你好 in a formal letter", "Formal greetings", false),
            // Chinese and Japanese with far more English in it.
            ("deploy staging 的 Cloudflare Workers KV namespace binding 怎麼 rollback", "Rolling back a KV binding", false),
            ("deploy staging 的 Cloudflare Workers KV namespace binding 怎麼 rollback", "KV binding 回滾方式", true),
            ("幫我 review GitHub PR description wording", "PR Description Review", false),
            ("幫我 review GitHub PR description wording", "PR 描述審閱", true),
            ("Hey Claude 幫我 review GitHub PR description", "PR Description Review", false),
            ("幫我翻成中文：Dear customer, thank you for your patience", "Customer email translation", false),
            ("この error を直して: TypeError at line three of main", "Fixing a TypeError", false),
            // Mostly kanji, and Chinese about something Japanese.
            ("顧客満足度調査結果分析して", "顧客滿意度調查分析", false),
            ("顧客満足度調査結果分析して", "顧客満足度調査の分析", true),
            ("「お疲れ様です」是什麼意思", "日文問候語的意思", true),
            ("「お疲れ様です」是什麼意思", "お疲れ様ですの意味", false),
            ("重構 connection.rs", "Refactor connection.rs", false),
            ("https://zh.wikipedia.org/wiki/中華民國總統府", "Presidential Office", true),
            // Too short to tell, a URL or code alone.
            ("hi", "打招呼", true),
            ("修 bug", "Bug fix", true),
            ("https://example.com/some/long/path", "範例網站", true),
            ("```\nlet weekend plans are = one two three;\n```", "變數宣告", true),
            // Code doesn't count for the sentence around it.
            ("這段是什麼 `let a = b and c or d in e if f else g`", "Explaining the code", false),
        ] {
            assert_eq!(title(given, prompt).is_some(), is_used, "{prompt} -> {given}");
        }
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

    /// The first message of a thread ("幫我想三個週末活動"), through the dispatcher and a CLI that says who it is with
    /// `hello`, and sends the lines of `turn`: `S` is for its session, `END` for the end of the answer, a number waits.
    /// Returns what the thread was renamed to.
    async fn first_turn(hello: &str, turn: &str, opened_as: Option<&str>, before: &str) -> Vec<String> {
        const CLI: &str = r#"while IFS= read -r l; do
id=$(printf '%s' "$l" | sed 's/.*"id":\([0-9]*\).*/\1/')
case "$l" in
*'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":'"$id"',"result":{HELLO"agentCapabilities":{}}}';;
*'"method":"session/new"'*) echo '{"jsonrpc":"2.0","id":'"$id"',"result":{"sessionId":"s-1"}}';;
*'"method":"session/prompt"'*)
TURN;;
esac
done"#;
        let turn: Vec<_> = turn
            .lines()
            .map(|line| match line.trim() {
                "END" => r#"echo '{"jsonrpc":"2.0","id":'"$id"',"result":{"stopReason":"end_turn"}}'"#.to_string(),
                line if line.starts_with('{') => format!("echo '{}'", line.replace("\"S\"", "\"s-1\"")),
                wait => format!("sleep {wait}"),
            })
            .collect();
        let cli = CLI.replace("HELLO", hello).replace("TURN", &turn.join("\n"));
        let dir = tempfile::tempdir().unwrap();
        let agent = crate::config::AgentConfig {
            command: "sh".into(),
            args: vec!["-c".into(), cli],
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
        let server = Arc::new(Server { thread: "幫我想三個週末活動", channel: "juno", refuses: false, renames: Mutex::default() });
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
            prompt: format!("{before}幫我想三個週末活動"),
            extra_blocks: vec![],
            trigger_msg: MessageRef { channel: place.clone(), message_id: "3".into() },
            arrived_at: std::time::Instant::now(),
            estimated_tokens: 1,
            other_bot_present: false,
            recipient: None,
            is_request: false,
            may_go_unanswered: false,
            asked_by: None,
            opened_as: opened_as.map(str::to_string),
            work: None,
            stopped: None,
        };
        dispatcher.submit("discord:3".into(), place, server.clone(), message).await.unwrap();
        // Past the agent's title, so that a second rename is seen.
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let renames = server.renames.lock().unwrap().clone();
        renames
    }

    const ANSWER: &str = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Done."}}}}"#;

    fn title_line(title: &str) -> String {
        let update = serde_json::json!({"sessionUpdate": "session_info_update", "title": title});
        let line = serde_json::json!({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "S", "update": update}});
        line.to_string()
    }

    /// As agy 1.6.4 names itself (seen signed out), and as its log line `Sending session_info_update for session %s:
    /// title=%q` and ACP's schema have it; not recorded from a real title. It may come once the answer is over.
    #[tokio::test]
    async fn antigravitys_title_names_the_thread_after_the_answer() {
        let hello = r#""agentInfo":{"name":"Antigravity ACP Server","version":"1.6.4"},"#;
        let turn = |title: &str| format!("{ANSWER}\nEND\n0.5\n{}", title_line(title));
        let opened_as = Some("幫我想三個週末活動");
        let (named, english, others, own) = (turn("三個週末活動點子"), turn("Three Weekend Ideas"), turn("別的"), turn("點子"));
        let (named, english, others, own) = tokio::join!(
            first_turn(hello, &named, opened_as, ""),
            first_turn(hello, &english, opened_as, ""),
            // A thread the bot didn't open.
            first_turn(hello, &others, None, ""),
            // The owner's own title, over the agent's.
            first_turn(hello, &own, opened_as, "[[title:Mine]]\n"),
        );
        assert_eq!(named, ["三個週末活動點子"]);
        assert!(english.is_empty() && others.is_empty());
        assert_eq!(own, ["Mine"]);
    }

    /// As Grok 1.0.50 sent it with a stand-in model: no `agentInfo`, each title a second time as a notification of its
    /// own, and all it was sent for a title until it has one, which starts with the sender's data here.
    #[tokio::test]
    async fn groks_title_names_the_thread_before_the_answer() {
        let own = |title: &str| {
            let update = serde_json::json!({"sessionUpdate": "session_summary_generated", "session_summary": "別的標題"});
            let line = serde_json::json!({"jsonrpc": "2.0", "method": "_x.ai/session_notification", "params": {"sessionId": "S", "update": update}});
            format!("{line}\n{}", title_line(title))
        };
        let turn = |title: &str| {
            let cut = "<sender_context> {\"schema\":\"openab.sender.v1\",\"sender_id\":\"13000";
            format!("{}\n0.2\n{}\n{ANSWER}\nEND", own(cut), own(title))
        };
        let opened_as = Some("幫我想三個週末活動");
        let (named, english) = (turn("三個週末活動點子"), turn("Three Weekend Ideas"));
        let (named, english) =
            tokio::join!(first_turn("", &named, opened_as, ""), first_turn("", &english, opened_as, ""));
        assert_eq!(named, ["三個週末活動點子"]);
        assert!(english.is_empty());
    }
}
