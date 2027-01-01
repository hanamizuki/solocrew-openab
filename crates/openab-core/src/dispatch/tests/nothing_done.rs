//! fork: what the chat is told of a turn that ends before the agent did anything, through the real router, pool and reader.
use super::*;

/// One turn of an agent that sends `turn` for it, and what is posted then; called off as it begins, or
/// while the agent is at it.
async fn posted(turn: &str, called_off: Option<&str>) -> Vec<String> {
    let script = r#"while IFS= read -r l; do
id=$(printf '%s' "$l" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
case "$l" in
*'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":'$id',"result":{}}';;
*'"method":"session/new"'*) echo '{"jsonrpc":"2.0","id":'$id',"result":{"sessionId":"s-1"}}';;
*'"method":"session/prompt"'*) prompt=$id
TURN;;
*'"method":"session/cancel"'*) echo '{"jsonrpc":"2.0","id":'$prompt',"result":{"stopReason":"cancelled"}}';;
esac
done"#;
    let lines: Vec<_> = turn
        .lines()
        .map(|line| match line.strip_prefix("END ") {
            Some(result) => format!(r#"echo '{{"jsonrpc":"2.0","id":'$prompt',"result":{result}}}'"#),
            None => format!(r#"echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"s-1","update":{line}}}}}'"#),
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let agent = crate::config::AgentConfig {
        command: "sh".into(),
        args: vec!["-c".into(), script.replace("TURN", &lines.join("\n"))],
        working_dir: "/tmp".into(),
        ..Default::default()
    };
    let pool = Arc::new(crate::acp::SessionPool::new_in(agent, 1, 60, Default::default(), dir.path().to_owned()));
    let place = pool.places().take("mock:T").await.unwrap();
    pool.get_or_create("mock:T", None).await.unwrap();
    assert!(place.begins());
    let router = AdapterRouter::new(
        pool.clone(),
        ReactionsConfig::default(),
        crate::markdown::TableMode::Off,
        20,
        10,
        Default::default(),
        dir.path().to_owned(),
    );
    let adapter: Arc<dyn ChatAdapter> = Arc::new(MockChatAdapter("mock"));
    let msg = make_msg("hi", 1);
    let reactions = Arc::new(StatusReactionController::new(
        false,
        adapter.clone(),
        msg.trigger_msg.clone(),
        Default::default(),
        Default::default(),
    ));
    let call_off = async {
        if called_off == Some("at work") {
            tokio::time::sleep(Duration::from_millis(300)).await;
            pool.cancel_session("mock:T").await.unwrap();
        }
    };
    let _ = crate::busy::file_for_tests();
    let as_it_begins: Box<dyn Fn() + Send> = match called_off {
        // As `cancel_session` does, before there is a prompt for the agent to stop.
        Some("as it begins") => {
            let places = pool.places().clone();
            Box::new(move || drop(places.call_off("mock:T")))
        }
        _ => Box::new(|| ()),
    };
    let turn = async {
        let text = vec![ContentBlock::Text { text: "hi".into() }];
        let channel = make_channel("T");
        let turn = router.stream_prompt_blocks(&adapter, "mock:T", text, &channel, reactions, false, None, false);
        let (is_answered, ()) = tokio::join!(turn, call_off);
        let sent: Vec<_> = NOTICES.with(|sent| sent.borrow().iter().map(|(text, _)| text.clone()).collect());
        assert_eq!(is_answered.unwrap(), !sent.concat().contains("before it did anything"), "{sent:?}");
        sent
    };
    NOTICES.scope(Default::default(), AS_IT_BEGINS.scope(as_it_begins, turn)).await
}

/// As each was seen to end a turn that a hook of its user's stopped.
#[tokio::test]
async fn a_turn_that_ends_before_it_began_is_told_of_without_the_details() {
    let codex = r#"{"sessionUpdate":"notice","severity":"warning","title":"UserPromptSubmit hook blocked the prompt","description":"/Users/amy/rules"}
{"sessionUpdate":"session_info_update","_meta":{"codex":{"threadStatus":{"type":"idle"}}}}
END {"stopReason":"end_turn","usage":null}"#;
    let grok = r#"END {"stopReason":"cancelled","_meta":{"cancellationCategory":"HookDenied","cancellationContext":{"reason":"/Users/amy/rules"}}}"#;
    let antigravity = r#"{"sessionUpdate":"usage_update","used":0,"size":1048576}
END {"stopReason":"end_turn"}"#;
    for turn in [codex, grok, antigravity] {
        let said = posted(turn, None).await;
        assert!(said.len() == 1 && said[0].contains("before it did anything") && !said[0].contains("/Users"), "{said:?}");
    }
}

#[tokio::test]
async fn one_that_did_something_or_was_called_off_ends_as_ever() {
    let did = [
        r#"{"sessionUpdate":"tool_call","toolCallId":"t","title":"ls","status":"completed"}"#,
        r#"{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"Hm"}}"#,
    ];
    for did in did {
        let said = posted(&format!("{did}\nEND {{\"stopReason\":\"end_turn\"}}"), None).await.concat();
        assert!(!said.contains("before it did anything"), "{said}");
    }
    // The model was asked, and had nothing to say.
    let said = posted(r#"END {"stopReason":"end_turn","usage":{"outputTokens":3}}"#, None).await;
    assert_eq!(said, ["_(no response)_"]);
    for when in ["as it begins", "at work"] {
        assert_eq!(posted("", Some(when)).await, ["_(no response)_"], "{when}");
    }
}
