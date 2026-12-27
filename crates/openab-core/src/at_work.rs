//! fork: what an agent is at during one turn, for a SoloCrew server to show beside the bot's name while it types: the kind
//! of tool it is running and for how long it has worked. Never a word of what it does: no command, file name or path.
use crate::acp::protocol::JsonRpcMessage;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// The most seconds the server takes: a week.
const MOST_SECONDS: u64 = 604_800;

type RunningTool = (String, Option<&'static str>);

/// One turn, from its start on. A clone is of the same turn: the turn loop tells one, the typing loop asks the other.
#[derive(Clone)]
pub struct AtWork {
    since: Instant,
    /// The tools that are running by their IDs, the last started last, each with its `doing` when it has one.
    running: Arc<Mutex<Vec<RunningTool>>>,
}

impl AtWork {
    pub fn begin() -> Self {
        Self {
            since: Instant::now(),
            running: Arc::default(),
        }
    }

    /// Takes a notification of the agent's, of which only those about a tool matter here.
    pub fn observe(&self, notification: &JsonRpcMessage) {
        let Some(update) = notification.params.as_ref().and_then(|p| p.get("update")) else {
            return;
        };
        let word = |key: &str| update.get(key).and_then(Value::as_str);
        if !matches!(word("sessionUpdate"), Some("tool_call" | "tool_call_update")) {
            return;
        }
        let Some(id) = word("toolCallId") else { return };
        let mut running = self.running.lock().unwrap();
        // Codex starts one that is done already, as it looks at an image.
        if matches!(word("status"), Some("completed" | "failed")) {
            running.retain(|(its, _)| its != id);
            return;
        }
        let at = running.iter().position(|(its, _)| its == id).unwrap_or_else(|| {
            running.push((id.to_string(), None));
            running.len() - 1
        });
        // Grok names the kind in the first update, Codex only as the tool starts, so one without it changes nothing.
        if let Some(kind) = word("kind") {
            running[at].1 = doing(kind, update.get("rawInput"));
        }
    }

    /// The body of the typing request.
    pub fn body(&self) -> Value {
        // It thinks where no tool runs; where one does that can't be told, nothing is said of it.
        let doing = self.running.lock().unwrap().last().map_or(Some("thinking"), |(_, doing)| *doing);
        let mut at_work = json!({"state": "working", "seconds": whole_seconds(self.since.elapsed())});
        if let Some(doing) = doing {
            at_work["doing"] = json!(doing);
        }
        json!({"at_work": at_work})
    }
}

fn whole_seconds(worked: Duration) -> u64 {
    worked.as_secs().min(MOST_SECONDS)
}

/// The server's word for an ACP tool kind. Codex, Grok and Antigravity all call a search of the web `search`, not `fetch`:
/// what tells it from one of files is that its input has a `query`, where theirs has a `pattern` or isn't given.
fn doing(kind: &str, input: Option<&Value>) -> Option<&'static str> {
    match kind {
        "search" if input.is_some_and(|input| input.get("query").is_some()) => Some("searching"),
        "read" | "search" => Some("reading"),
        "edit" | "delete" | "move" => Some("editing"),
        "execute" => Some("running"),
        "fetch" => Some("searching"),
        "think" => Some("thinking"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tell(turn: &AtWork, update: Value) {
        let notification = json!({"method": "session/update", "params": {"sessionId": "s", "update": update}});
        turn.observe(&serde_json::from_value(notification).unwrap());
    }

    /// What is said of the turn, but for the seconds.
    fn said(turn: &AtWork) -> Option<String> {
        let body = turn.body();
        assert_eq!(body["at_work"]["state"], "working");
        body["at_work"].get("doing").map(|doing| doing.as_str().unwrap().to_string())
    }

    #[test]
    fn each_kind_has_its_word() {
        for (kind, word) in [
            ("read", Some("reading")),
            ("search", Some("reading")),
            ("edit", Some("editing")),
            ("delete", Some("editing")),
            ("move", Some("editing")),
            ("execute", Some("running")),
            ("fetch", Some("searching")),
            ("think", Some("thinking")),
            ("other", None),
            ("switch_mode", None),
            ("something new", None),
        ] {
            let turn = AtWork::begin();
            tell(&turn, json!({"sessionUpdate": "tool_call", "toolCallId": "1", "kind": kind, "status": "in_progress"}));
            assert_eq!(said(&turn).as_deref(), word, "{kind}");
        }
    }

    /// The inputs as codex-acp 2.13.0, Grok 1.0.50 and Antigravity 1.6.4 send them.
    #[test]
    fn a_search_of_the_web_is_told_from_one_of_files() {
        for (input, word) in [
            (json!({"type": "webSearch", "id": "ws_1", "query": "cats", "action": {"type": "search"}}), "searching"),
            (json!({"variant": "WebSearch", "query": "cats", "allowed_domains": null}), "searching"),
            (json!({"query": "cats"}), "searching"),
            (json!({"variant": "Grep", "pattern": "cats", "path": "/a", "glob": null}), "reading"),
        ] {
            let turn = AtWork::begin();
            tell(&turn, json!({"sessionUpdate": "tool_call", "toolCallId": "1", "kind": "search", "rawInput": input}));
            assert_eq!(said(&turn).as_deref(), Some(word), "{input}");
        }
    }

    #[test]
    fn it_is_at_the_tool_started_last_of_those_that_run() {
        let turn = AtWork::begin();
        assert_eq!(said(&turn).as_deref(), Some("thinking"));
        // As Grok does: the kind comes after the start, and then updates without one.
        tell(&turn, json!({"sessionUpdate": "tool_call", "toolCallId": "1", "title": "run_terminal_command"}));
        assert_eq!(said(&turn), None);
        tell(&turn, json!({"sessionUpdate": "tool_call_update", "toolCallId": "1", "kind": "execute", "title": "Execute"}));
        tell(&turn, json!({"sessionUpdate": "tool_call_update", "toolCallId": "1", "status": "in_progress"}));
        assert_eq!(said(&turn).as_deref(), Some("running"));
        tell(&turn, json!({"sessionUpdate": "tool_call", "toolCallId": "2", "kind": "read", "status": "in_progress"}));
        assert_eq!(said(&turn).as_deref(), Some("reading"));
        tell(&turn, json!({"sessionUpdate": "tool_call_update", "toolCallId": "2", "status": "failed"}));
        assert_eq!(said(&turn).as_deref(), Some("running"));
        // One that is done as it starts, and words, change nothing.
        tell(&turn, json!({"sessionUpdate": "tool_call", "toolCallId": "3", "kind": "read", "status": "completed"}));
        tell(&turn, json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hi"}}));
        assert_eq!(said(&turn).as_deref(), Some("running"));
        tell(&turn, json!({"sessionUpdate": "tool_call_update", "toolCallId": "1", "status": "completed"}));
        assert_eq!(said(&turn).as_deref(), Some("thinking"));
    }

    #[test]
    fn seconds_are_whole_and_within_a_week() {
        assert_eq!(whole_seconds(Duration::from_millis(184_999)), 184);
        assert_eq!(whole_seconds(Duration::from_secs(9_000_000)), 604_800);
        assert!(AtWork::begin().body()["at_work"]["seconds"].is_u64());
    }

    #[test]
    fn nothing_of_what_it_does_is_in_it() {
        let turn = AtWork::begin();
        tell(&turn, json!({"sessionUpdate": "tool_call", "toolCallId": "secret-id", "kind": "execute", "title": "cat /secret",
            "rawInput": {"command": "cat /secret"}, "locations": [{"path": "/secret"}]}));
        let body = turn.body();
        assert_eq!(body, json!({"at_work": {"state": "working", "doing": "running", "seconds": 0}}));
    }
}
