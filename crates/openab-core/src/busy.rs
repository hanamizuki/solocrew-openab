//! fork: says in a file what the bot is at work on, for what runs OpenAB to wait for before it restarts it, and to know
//! what was cut off when it couldn't: each message from when it is taken on until its answer is posted, also while it
//! waits for the one before it, and each schedule's run while the agent does its work.
//!
//! The file, which `OPENAB_BUSY_FILE` names, has a line for each, in the order they began: `<since when, in
//! seconds>prompt <conversation> <message>`, the channel for a message whose thread isn't open yet, ` given` after it once
//! the agent has it, and no IDs for a schedule's. It is `ok` at rest, as SoloCrew has it of a Claude Code bot's turns, and
//! ends with that once OpenAB does, as nobody has to wait any more.
//!
//! What was unfinished then stays, from the next start on after `left `, until the bot is connected and goes on with it
//! (`Handler::goes_on`): once, so that nothing is done over and over. From when the agent has it again it is `again` for
//! `prompt`. A message that is cut off then too is said to have stopped, in a line of the bot's own there, which `told
//! <conversation> <that line's message>` keeps until the next answer. Whoever wants none of it gone on with takes the file
//! away while OpenAB is off.
//! Without the variable none of this is.

use crate::adapter::{ChannelRef, ChatAdapter, MessageRef};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{RwLock, RwLockReadGuard};
use tokio::task::JoinSet;

static BUSY: OnceLock<Arc<Busy>> = OnceLock::new();
static POSTING: RwLock<()> = RwLock::const_new(());

/// Goes before the words of a message the agent is given again, as it was cut off in the middle of its answer.
pub const GOES_ON: &str = "You had begun to answer the message below when you were cut off, so your answer stopped halfway. First \
    look at how far you got. What you did last may be done although you never saw it end: check, and don't do it again. \
    Then go on, and give your whole answer: what you had written of it isn't kept here, and breaks off in the chat.";

const LEFT: &str = "left ";
const TOLD: &str = "told ";

/// A message it is at work on, or was cut off from. One without IDs is a schedule's run, which sees to that itself.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct On {
    /// In seconds.
    pub since: u64,
    pub conversation: String,
    pub message: String,
    pub is_given: bool,
    pub is_again: bool,
}

/// At rest as OpenAB starts, but for what one before it was cut off from.
pub fn start() {
    if let Some(file) = std::env::var_os("OPENAB_BUSY_FILE") {
        BUSY.get_or_init(|| Busy::new(file.into()));
    }
}

/// At work until what it returns is dropped, on the message with that ID in that conversation if it is on one.
pub fn begin(on: Option<(&str, &str)>) -> Option<Work> {
    BUSY.get().map(|busy| busy.begin(on))
}

/// Held while an answer goes out, as one that is cut off then would go out again.
pub async fn posting() -> RwLockReadGuard<'static, ()> {
    POSTING.read().await
}

/// OpenAB ends: what isn't done by now is cut off, but for an answer that is going out. No other does while what it returns
/// is held.
pub async fn end() -> JoinSet<()> {
    let rest = no_more_goes_out(&POSTING).await;
    // One that is out has its message taken off right after.
    tokio::time::sleep(Duration::from_millis(50)).await;
    if let Some(busy) = BUSY.get() {
        busy.end();
    }
    crate::companion::end();
    rest
}

/// Asks for the lock as long as what it returns is held, and gives those who have it three seconds.
async fn no_more_goes_out(posting: &'static RwLock<()>) -> JoinSet<()> {
    let (said, has_it) = tokio::sync::oneshot::channel();
    let mut rest = JoinSet::new();
    rest.spawn(async move {
        let _all = posting.write().await;
        let _ = said.send(());
        std::future::pending().await
    });
    let _ = tokio::time::timeout(Duration::from_secs(3), has_it).await;
    rest
}

/// What the agent does in that conversation was called off: nobody goes on with it, should it still be at it when it ends.
pub fn call_off(conversation: &str) {
    if let Some(busy) = BUSY.get() {
        busy.call_off(conversation);
    }
}

/// What was said there before that message and isn't done doesn't get to the agent any more: nor does it after a restart.
pub fn drop_before(conversation: &str, before: u64) {
    if let Some(busy) = BUSY.get() {
        busy.drop_before(conversation, before);
    }
}

/// What it was cut off from and hasn't begun again, the first first.
pub fn left() -> Vec<On> {
    BUSY.get().map(|busy| busy.state().left.clone()).unwrap_or_default()
}

/// Whether nobody went on with that message yet, nor called it off.
pub fn is_left(message: &str) -> bool {
    BUSY.get().is_some_and(|busy| busy.state().left.iter().any(|on| on.message == message))
}

/// Nobody goes on with that message.
pub fn leave(message: &str) {
    if let Some(busy) = BUSY.get() {
        busy.change(|state| state.left.retain(|on| on.message != message));
    }
}

/// The message in which the bot said there that its answer stopped, which isn't kept any more.
pub fn told(conversation: &str) -> Option<String> {
    BUSY.get()?.change(|state| state.told.remove(conversation))
}

/// Says so where its answer to `message` stopped and nobody goes on with it. Once in a conversation, until the next answer.
pub async fn say_it_stopped(adapter: &dyn ChatAdapter, place: &ChannelRef, message: &MessageRef, text: &str) {
    let is_told = |busy: &Arc<Busy>| busy.state().told.contains_key(&place.channel_id);
    if BUSY.get().is_some_and(is_told) {
        return;
    }
    // Only a message in the same channel can be replied to, which the one a thread was started from isn't.
    let said = if message.channel.channel_id == place.channel_id {
        adapter.send_message_with_reply(place, text, &message.message_id).await
    } else {
        adapter.send_message(place, text).await
    };
    match (said, BUSY.get()) {
        (Ok(said), Some(busy)) => busy.change(|state| drop(state.told.insert(place.channel_id.clone(), said.message_id))),
        (Err(e), _) => tracing::warn!(channel_id = %place.channel_id, error = %e, "couldn't say that an answer stopped"),
        _ => {}
    }
}

struct Busy {
    file: PathBuf,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// By which came first.
    going: BTreeMap<u64, On>,
    count: u64,
    left: Vec<On>,
    told: BTreeMap<String, String>,
    has_ended: bool,
}

pub struct Work {
    busy: Arc<Busy>,
    key: u64,
    was: Option<On>,
}

impl On {
    fn line(&self) -> String {
        let Self { since, conversation, message, .. } = self;
        let word = if self.is_again { "again" } else { "prompt" };
        let given = if self.is_given { " given" } else { "" };
        match message.is_empty() {
            true => format!("{since}{word}\n"),
            false => format!("{since}{word} {conversation} {message}{given}\n"),
        }
    }

    fn read(line: &str) -> Option<Self> {
        let mut parts = line.strip_prefix(LEFT).unwrap_or(line).split(' ');
        let begun = parts.next()?;
        let (conversation, message) = (parts.next()?.into(), parts.next()?.into());
        let (since, is_again) = match begun.strip_suffix("again") {
            Some(since) => (since, true),
            None => (begun.strip_suffix("prompt")?, false),
        };
        Some(Self { since: since.parse().ok()?, conversation, message, is_given: parts.next() == Some("given"), is_again })
    }
}

impl Busy {
    fn new(file: PathBuf) -> Arc<Self> {
        let text = std::fs::read_to_string(&file).unwrap_or_default();
        let state = State {
            left: text.lines().filter_map(On::read).collect(),
            told: text.lines().filter_map(|line| line.strip_prefix(TOLD)?.split_once(' ')).map(|(a, b)| (a.into(), b.into())).collect(),
            ..State::default()
        };
        let busy = Self { file, state: Mutex::new(state) };
        busy.change(|_| ());
        Arc::new(busy)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Written while it is held, so that the file has what came last.
    fn change<T>(&self, how: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.state();
        let done = how(&mut state);
        let mut text: String = state.going.values().map(On::line).collect();
        text.extend(state.left.iter().map(|on| format!("{LEFT}{}", on.line())));
        text.extend(state.told.iter().map(|(conversation, message)| format!("{TOLD}{conversation} {message}\n")));
        if state.going.is_empty() || state.has_ended {
            text += "ok\n";
        }
        write(&self.file, &text);
        done
    }

    fn begin(self: &Arc<Self>, on: Option<(&str, &str)>) -> Work {
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let (conversation, message) = on.unwrap_or_default();
        let (key, was) = self.change(|state| {
            let left = state.left.iter().position(|on| on.message == message);
            let was = left.map(|at| state.left.remove(at));
            let new = || On { conversation: conversation.into(), message: message.into(), ..On::default() };
            let on = was.clone().unwrap_or_else(new);
            state.count += 1;
            state.going.insert(state.count, On { since, ..on });
            (state.count, was)
        });
        Work { busy: self.clone(), key, was }
    }

    fn end(&self) {
        self.change(|state| state.has_ended = true);
    }

    fn call_off(&self, conversation: &str) {
        self.change(|state| {
            for on in state.going.values_mut().filter(|on| on.is_given && on.conversation == conversation) {
                on.is_nobodys();
            }
        });
    }

    fn drop_before(&self, conversation: &str, before: u64) {
        self.change(|state| {
            let is_before = |on: &On| on.message.parse::<u64>().is_ok_and(|id| id < before);
            for on in state.going.values_mut().filter(|on| on.conversation == conversation && is_before(on)) {
                on.is_nobodys();
            }
            state.left.retain(|on| on.conversation != conversation || !is_before(on));
        });
    }
}

impl On {
    /// It is over, as far as anyone after a restart is concerned.
    fn is_nobodys(&mut self) {
        *self = On { since: self.since, ..On::default() };
    }
}

impl Work {
    /// What it was as it was cut off, if this isn't the first time.
    pub fn was(&self) -> Option<&On> {
        self.was.as_ref()
    }

    /// Its thread is open: it goes on there.
    pub fn goes_on_in(&self, conversation: &str) {
        self.change(|on| on.conversation = conversation.into());
    }

    /// The agent has it now: once more, where it had it before it was cut off. One that only waited isn't given up on,
    /// however often OpenAB ends.
    pub fn is_given(&self) {
        self.change(|on| {
            on.is_again |= on.is_given;
            on.is_given = true;
        });
    }

    /// It gave up without a network, and goes on now, as it would after a restart.
    pub fn is_again(&self) {
        self.change(|on| on.is_again = true);
    }

    fn change(&self, how: impl FnOnce(&mut On)) {
        self.busy.change(|state| state.going.get_mut(&self.key).map(how));
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        self.busy.change(|state| {
            // After the end it is dropped with all else, not done.
            if !state.has_ended {
                state.going.remove(&self.key);
            }
        });
    }
}

/// In one step, so that nobody reads half of it. The bot does its work whether this succeeds or not; where it doesn't,
/// nobody is to go by what the file said before.
fn write(file: &Path, text: &str) {
    let next = file.with_extension("next");
    if let Err(e) = std::fs::write(&next, text).and_then(|()| std::fs::rename(&next, file)) {
        tracing::warn!(file = %file.display(), error = %e, "couldn't say what the bot is at work on");
        let _ = std::fs::remove_file(file);
    }
}

/// The file all tests in this process share, as OpenAB has one: a test looks for its own conversations in it.
#[cfg(test)]
pub(crate) fn file_for_tests() -> &'static Path {
    static DIR: std::sync::LazyLock<tempfile::TempDir> = std::sync::LazyLock::new(|| tempfile::tempdir().unwrap());
    &BUSY.get_or_init(|| Busy::new(DIR.path().join("openab-turns"))).file
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer that takes longer than OpenAB waits for as it ends doesn't let the next one begin to go out.
    #[tokio::test(start_paused = true)]
    async fn no_answer_begins_to_go_out_as_it_ends() {
        static POSTING: RwLock<()> = RwLock::const_new(());
        let long = POSTING.read().await;
        let rest = no_more_goes_out(&POSTING).await;
        assert!(POSTING.try_read().is_err());
        drop(long);
        tokio::task::yield_now().await;
        assert!(POSTING.try_read().is_err());
        drop(rest);
        tokio::task::yield_now().await;
        assert!(POSTING.try_read().is_ok());
    }

    /// Its lines without the times.
    fn said(file: &Path) -> Vec<String> {
        let text = std::fs::read_to_string(file).unwrap();
        text.lines().map(without_time).collect()
    }

    fn without_time(line: &str) -> String {
        let (left, rest) = line.strip_prefix(LEFT).map_or(("", line), |rest| (LEFT, rest));
        format!("{left}{}", rest.trim_start_matches(|c: char| c.is_ascii_digit()))
    }

    #[test]
    fn says_what_it_is_at_work_on_until_that_is_done() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-turns");
        let busy = Busy::new(file.clone());
        assert_eq!(said(&file), ["ok"]);

        let one = busy.begin(Some(("70", "801")));
        let since: u64 = std::fs::read_to_string(&file).unwrap().split_once("prompt").unwrap().0.parse().unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        assert!(now - since < 5, "{since} {now}");
        assert_eq!(one.was(), None);
        one.goes_on_in("801");
        let schedule = busy.begin(None);
        let two = busy.begin(Some(("77", "802")));
        assert_eq!(said(&file), ["prompt 801 801", "prompt", "prompt 77 802"]);
        two.is_given();
        drop(one);
        assert_eq!(said(&file), ["prompt", "prompt 77 802 given"]);
        drop(two);
        drop(schedule);
        assert_eq!(said(&file), ["ok"]);
    }

    #[test]
    fn what_was_cut_off_is_begun_once_more() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-turns");
        let busy = Busy::new(file.clone());
        let all = [busy.begin(Some(("77", "801"))), busy.begin(None), busy.begin(Some(("78", "802"))), busy.begin(Some(("79", "803")))];
        all[2].is_given();
        let [done, ..] = all;
        drop(done);
        busy.change(|state| state.told.insert("77".into(), "900".into()));
        busy.end();
        // Whoever runs it has nothing to wait for. What is dropped as it ends isn't done.
        drop(busy.begin(None));
        let text = std::fs::read_to_string(&file).unwrap();
        assert!(text.contains("prompt 78 802 given\n") && text.contains("prompt 79 803\n") && text.ends_with("ok\n"), "{text}");

        // Nor is anything lost where it crashes before it is connected.
        for _ in 0..2 {
            let busy = Busy::new(file.clone());
            assert_eq!(said(&file), ["left prompt 78 802 given", "left prompt 79 803", "told 77 900", "ok"]);
            assert_eq!(busy.state().left[0].line(), text.lines().find(|line| line.contains("802")).unwrap().to_string() + "\n");
        }
        let busy = Busy::new(file.clone());
        // In its thread, although it was posted in the channel above.
        let again = busy.begin(Some(("70", "802")));
        assert!(again.was().is_some_and(|was| was.is_given && !was.is_again && was.conversation == "78"));
        // It waits for its turn, and OpenAB ends once more: the agent hasn't gone on with it yet.
        assert_eq!(said(&file), ["prompt 78 802 given", "left prompt 79 803", "told 77 900"]);
        std::mem::forget(again);
        let busy = Busy::new(file.clone());
        assert!(busy.state().left.iter().all(|on| !on.is_again));
        let again = busy.begin(Some(("70", "802")));
        again.is_given();
        assert_eq!(said(&file), ["again 78 802 given", "left prompt 79 803", "told 77 900"]);
        assert_eq!(busy.begin(Some(("70", "804"))).was(), None, "another one");

        // Killed: no `ok`, and not a third time. One the agent never had is as it was.
        let waits = busy.begin(Some(("79", "803")));
        std::mem::forget((again, waits));
        let busy = Busy::new(file.clone());
        let left: Vec<_> = busy.state().left.iter().map(|on| (on.message.clone(), on.is_given, on.is_again)).collect();
        assert_eq!(left, [("802".to_string(), true, true), ("803".to_string(), false, false)]);
    }

    #[test]
    fn what_was_called_off_isnt_begun_again() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-turns");
        let busy = Busy::new(file.clone());
        let all = ["801", "802", "803"].map(|id| busy.begin(Some((if id == "803" { "78" } else { "77" }, id))));
        all[0].is_given();
        all[2].is_given();
        busy.call_off("77");
        // The agent may be at it still. The next one there waits for that, and is nobody's to call off.
        assert_eq!(said(&file), ["prompt", "prompt 77 802", "prompt 78 803 given"]);
        std::mem::forget(all);
        assert_eq!(Busy::new(file).state().left.iter().map(|on| on.message.as_str()).collect::<Vec<_>>(), ["802", "803"]);
    }

    /// A file of it may still be on its way, so that the agent has none of it, or it waits to be gone on with.
    #[test]
    fn what_was_said_before_a_cancel_isnt_begun_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-turns");
        let busy = Busy::new(file.clone());
        let all = [("77", "801"), ("77", "802"), ("77", "804"), ("78", "801")].map(|on| busy.begin(Some(on)));
        all[1].is_given();
        busy.drop_before("77", 803);
        std::mem::forget(all);
        let left = |busy: &Busy| -> Vec<_> { busy.state().left.iter().map(|on| format!("{} {}", on.conversation, on.message)).collect() };
        let busy = Busy::new(file);
        assert_eq!(left(&busy), ["77 804", "78 801"]);
        // Nor where it waits to be gone on with by then.
        busy.drop_before("78", 802);
        assert_eq!(left(&busy), ["77 804"]);
    }

    #[test]
    fn goes_on_where_it_cant_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-turns");
        let busy = Busy::new(file.clone());
        let work = busy.begin(Some(("77", "801")));
        std::fs::create_dir(dir.path().join("openab-turns.next")).unwrap();
        drop(work);
        assert!(!file.exists(), "it doesn't stay at work for good");
        busy.end();
    }
}
