//! fork: what an agent is at during one turn, for a SoloCrew server to show beside the bot's name while it types: the kind
//! of tool it is running and for how long it has worked. Never a word of what it does: no command, file name or path.
use crate::acp::protocol::JsonRpcMessage;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// The most seconds the server takes: a week.
const MOST_SECONDS: u64 = 604_800;

struct Tool {
    id: String,
    doing: Option<&'static str>,
    began: Option<Instant>,
    ended: Option<Instant>,
}

#[derive(Default)]
struct Activity {
    action: Option<Instant>,
    output: Option<Instant>,
    // In start order. Keep older active tools so they can still become the current one.
    tools: Vec<Tool>,
}

/// One turn, from its start on. A clone is of the same turn: the turn loop tells one, the typing loop asks the other.
#[derive(Clone)]
pub struct AtWork {
    since: Instant,
    activity: Arc<Mutex<Activity>>,
}

impl AtWork {
    pub fn begin() -> Self {
        Self {
            since: Instant::now(),
            activity: Arc::default(),
        }
    }

    /// Count only actual changes. No text from a chunk or tool goes into the snapshot.
    pub fn observe(&self, notification: &JsonRpcMessage) {
        let Some(update) = notification.params.as_ref().and_then(|p| p.get("update")) else {
            return;
        };
        let word = |key: &str| update.get(key).and_then(Value::as_str);
        let mut state = self.activity.lock().unwrap();
        let now = Instant::now();
        let event = word("sessionUpdate");
        match event {
            Some("agent_message_chunk" | "agent_thought_chunk") => {
                if update["content"]["text"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty())
                {
                    if event == Some("agent_message_chunk") {
                        state.output = Some(now);
                    } else {
                        state.action = Some(now);
                    }
                }
                return;
            }
            Some("tool_call" | "tool_call_update") => {}
            _ => return,
        }
        let Some(id) = word("toolCallId") else { return };
        let done = matches!(word("status"), Some("completed" | "failed"));
        let kind = word("kind").and_then(|k| doing(k, update.get("rawInput")));
        if let Some(tool) = state.tools.iter_mut().find(|t| t.id == id) {
            // Grok can name the kind on a later update. An unchanged status is not activity.
            if tool.ended.is_some() || (!done && (kind.is_none() || kind == tool.doing)) {
                return;
            }
            tool.doing = kind.or(tool.doing);
            tool.ended = done.then_some(now);
        } else {
            // Codex may send a tool that has already finished, without any start time.
            state.tools.push(Tool {
                id: id.to_owned(),
                doing: kind,
                began: (!done && event == Some("tool_call")).then_some(now),
                ended: done.then_some(now),
            });
        }
        state.action = Some(now);
        let mut old = state.tools.len().saturating_sub(3);
        state.tools.retain(|tool| {
            let keep = old == 0 || tool.ended.is_none();
            old = old.saturating_sub(1);
            keep
        });
    }

    /// The body of the typing request.
    pub fn body(&self) -> Value {
        let state = self.activity.lock().unwrap();
        let tools = state.tools.iter().rev();
        let doing = tools
            .clone()
            .find(|t| t.ended.is_none())
            .map_or(Some("thinking"), |t| t.doing);
        let mut at_work =
            json!({"state": "working", "seconds": whole_seconds(self.since.elapsed())});
        if let Some(doing) = doing {
            at_work["doing"] = json!(doing);
        }
        let mut body = json!({"at_work": at_work});
        if state.action.is_some() || state.output.is_some() {
            let steps: Vec<_> = tools
                .filter_map(|tool| {
                    let mut step = json!({"doing": tool.doing?});
                    if let Some(start) = tool.began {
                        step["seconds"] = json!(whole_seconds(
                            tool.ended.unwrap_or_else(Instant::now) - start
                        ));
                    }
                    if tool.ended.is_none() {
                        step["active"] = json!(true);
                    }
                    Some(step)
                })
                .take(3)
                .collect();
            let mut activity = json!({"steps":steps});
            if let Some(at) = state.action {
                activity["action"] = json!(whole_seconds(at.elapsed()));
            }
            if let Some(at) = state.output {
                activity["output"] = json!(whole_seconds(at.elapsed()));
            }
            body["activity"] = activity;
        }
        body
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
        let notification =
            json!({"method": "session/update", "params": {"sessionId": "s", "update": update}});
        turn.observe(&serde_json::from_value(notification).unwrap());
    }

    /// What is said of the turn, but for the seconds.
    fn said(turn: &AtWork) -> Option<String> {
        let body = turn.body();
        assert_eq!(body["at_work"]["state"], "working");
        body["at_work"]
            .get("doing")
            .map(|doing| doing.as_str().unwrap().to_string())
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
            tell(
                &turn,
                json!({"sessionUpdate": "tool_call", "toolCallId": "1", "kind": kind, "status": "in_progress"}),
            );
            assert_eq!(said(&turn).as_deref(), word, "{kind}");
        }
    }

    /// The inputs as codex-acp 2.13.0, Grok 1.0.50 and Antigravity 1.6.4 send them.
    #[test]
    fn a_search_of_the_web_is_told_from_one_of_files() {
        for (input, word) in [
            (
                json!({"type": "webSearch", "id": "ws_1", "query": "cats", "action": {"type": "search"}}),
                "searching",
            ),
            (
                json!({"variant": "WebSearch", "query": "cats", "allowed_domains": null}),
                "searching",
            ),
            (json!({"query": "cats"}), "searching"),
            (
                json!({"variant": "Grep", "pattern": "cats", "path": "/a", "glob": null}),
                "reading",
            ),
        ] {
            let turn = AtWork::begin();
            tell(
                &turn,
                json!({"sessionUpdate": "tool_call", "toolCallId": "1", "kind": "search", "rawInput": input}),
            );
            assert_eq!(said(&turn).as_deref(), Some(word), "{input}");
        }
    }

    #[test]
    fn it_is_at_the_tool_started_last_of_those_that_run() {
        let turn = AtWork::begin();
        assert_eq!(said(&turn).as_deref(), Some("thinking"));
        // As Grok does: the kind comes after the start, and then updates without one.
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call", "toolCallId": "1", "title": "run_terminal_command"}),
        );
        assert_eq!(said(&turn), None);
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "1", "kind": "execute", "title": "Execute"}),
        );
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "1", "status": "in_progress"}),
        );
        assert_eq!(said(&turn).as_deref(), Some("running"));
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call", "toolCallId": "2", "kind": "read", "status": "in_progress"}),
        );
        assert_eq!(said(&turn).as_deref(), Some("reading"));
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "2", "status": "failed"}),
        );
        assert_eq!(said(&turn).as_deref(), Some("running"));
        // One that is done as it starts, and words, change nothing.
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call", "toolCallId": "3", "kind": "read", "status": "completed"}),
        );
        tell(
            &turn,
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "hi"}}),
        );
        assert_eq!(said(&turn).as_deref(), Some("running"));
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "1", "status": "completed"}),
        );
        assert_eq!(said(&turn).as_deref(), Some("thinking"));
    }

    #[tokio::test(start_paused = true)]
    async fn activity_tracks_real_changes_without_filling_in_unknown_time() {
        let turn = AtWork::begin();
        let wait = |secs| tokio::time::advance(Duration::from_secs(secs));
        wait(720).await;
        assert!(turn.body().get("activity").is_none());
        tell(
            &turn,
            json!({"sessionUpdate":"tool_call","toolCallId":"a","title":"menu.txt"}),
        );
        wait(5).await;
        let changed = json!({"sessionUpdate":"tool_call_update","toolCallId":"a","kind":"execute","status":"in_progress"});
        tell(&turn, changed.clone());
        wait(6).await;
        tell(&turn, changed);
        assert_eq!(
            turn.body()["activity"],
            json!({"action":6,"steps":[{"doing":"running","active":true,"seconds":11}]})
        );
        tell(
            &turn,
            json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":"completed"}),
        );
        wait(8).await;
        tell(
            &turn,
            json!({"sessionUpdate":"agent_message_chunk","content":{"text":""}}),
        );
        assert_eq!(
            turn.body()["activity"],
            json!({"action":8,"steps":[{"doing":"running","seconds":11}]})
        );
        tell(
            &turn,
            json!({"sessionUpdate":"agent_message_chunk","content":{"text":"menu"}}),
        );
        wait(12).await;
        tell(
            &turn,
            json!({"sessionUpdate":"agent_thought_chunk","content":{"text":"menu"}}),
        );
        let body = turn.body();
        assert_eq!(body["activity"]["output"], 12);
        assert_eq!(body["activity"]["action"], 0);
        assert!(!body.to_string().contains("menu"));
        assert!(AtWork::begin().body().get("activity").is_none());
    }

    #[test]
    fn bounds_completed_steps_and_does_not_guess_when_a_finished_tool_began() {
        let turn = AtWork::begin();
        for (id, kind) in ["execute", "read", "edit", "fetch"].into_iter().enumerate() {
            tell(
                &turn,
                json!({"sessionUpdate":"tool_call","toolCallId":id.to_string(),"kind":kind,"status":"completed"}),
            );
        }
        assert_eq!(
            turn.body()["activity"]["steps"],
            json!([{"doing":"searching"},{"doing":"editing"},{"doing":"reading"}])
        );
    }

    #[test]
    fn a_first_update_has_no_known_start() {
        let turn = AtWork::begin();
        tell(
            &turn,
            json!({"sessionUpdate":"tool_call_update","toolCallId":"late","kind":"read","status":"in_progress"}),
        );
        assert_eq!(
            turn.body()["activity"]["steps"],
            json!([{"doing":"reading","active":true}])
        );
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
        tell(
            &turn,
            json!({"sessionUpdate": "tool_call", "toolCallId": "secret-id", "kind": "execute", "title": "cat /secret",
            "rawInput": {"command": "cat /secret"}, "locations": [{"path": "/secret"}]}),
        );
        let body = turn.body();
        assert_eq!(
            body,
            json!({"at_work": {"state": "working", "doing": "running", "seconds": 0},
            "activity": {"action":0,"steps":[{"doing":"running","seconds":0,"active":true}]}})
        );
    }
}
