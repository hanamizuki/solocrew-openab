//! fork: `[conversation_tools] folder`: the program the conversations' tools come from (`crate::config::ConversationTools`)
//! also decides what the bot takes on beside what is said to it: work it hands on or is handed, in chats of its own. Those
//! rules are the app's, for all its bots alike, and none of them is here. OpenAB gives that program the turns to have them
//! done in, and says what becomes of each.
//!
//! What has to outlast either of the two is in files, each written whole. The tests hold them to `companion.cases.json`,
//! and so does the app: change both.
//! - `inbox/<id>.json`, by the program: something for the agent in a chat ([`Asked`]). It is `.taken` once OpenAB has it, and
//!   goes away as it is over. One that was cut off is given again, three times in all.
//! - `turns/<turn>.begins.json`, `.goes-on.json` and `.ends.json`, by OpenAB: every turn in a chat, whoever it is for. The
//!   program takes them away as it has read them.
//! - `listens.json`, by the program: where the bot is spoken to without a mention, and which channels are the program's
//!   ([`Listens`]).
//!
//! The rest goes by its pipe: what only it knows is asked there (`openab/takes`, `openab/may_post`, `openab/thread`), and it
//! is told what the server sends (`openab/event`) and whether the bot is connected (`openab/run`).

use crate::dispatch::BufferedMessage;
use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::warn;

static COMPANION: OnceLock<Arc<Companion>> = OnceLock::new();

/// How often the agent is given one in all.
const TIMES: u32 = 3;
/// How often it is said that a turn goes on: whoever waits for one looks after half an hour.
const PROGRESS: Duration = Duration::from_secs(60);
/// How long what isn't read is kept.
const KEPT: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// How long an answer waits for a program that is just being started again, and how long opening a thread may take.
const QUESTION: Duration = Duration::from_secs(10);
const OPENING: Duration = Duration::from_secs(60);

/// The program, over its pipe.
#[async_trait]
pub trait Program: Send + Sync {
    /// `None` while it can't be reached, and null for what it doesn't know.
    async fn ask(&self, method: &str, params: Value) -> Option<Value>;
    /// Whether it got through.
    async fn tell(&self, method: &str, params: Value) -> bool;
    /// How often it was started.
    fn starts(&self) -> u64;
}

/// What the program wants the agent to have.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub struct Asked {
    pub chat: String,
    /// The channel that chat is a thread in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// Nothing where it only `stops` or `restarts`.
    #[serde(default)]
    pub text: String,
    /// Whom it is for in the end, by ID. Without it nobody can tell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked_by: Option<Vec<String>>,
    /// What the agent is at in that chat, and what waits there, is called off first.
    #[serde(default)]
    pub stops: bool,
    /// The agent is started again before that chat's next turn, and goes on with the same conversation.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub restarts: bool,
    /// Whether only some of the team read that chat.
    #[serde(default = "yes")]
    pub private: bool,
    /// How often the agent had it.
    #[serde(default)]
    pub times: u32,
    /// What became of it, for when OpenAB ends right as it says so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub over: Option<Value>,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Default, Deserialize)]
struct Listens {
    /// Until when that counts, in milliseconds: the program may be gone, and nobody is answered then who didn't ask.
    #[serde(default)]
    until: u64,
    /// Those where whoever may talk to the bot needn't mention it.
    #[serde(default)]
    chats: HashSet<String>,
    /// Those whose threads are the program's to open: the bot answers there in place. That doesn't end with `until`, as a
    /// thread opened by mistake stays.
    #[serde(default)]
    channels: HashSet<String>,
}

/// A turn that is under way.
struct Under {
    facts: Value,
    /// When what it is for came.
    came: Instant,
    /// The task it is done in: what else the bot says there meanwhile, as to a command, is no answer.
    task: Option<tokio::task::Id>,
    answer: Option<String>,
    is_stopped: bool,
    why: Option<String>,
    said: Instant,
}

struct Has {
    chat: String,
    came: Instant,
    /// It is in line for the agent, before all that is said there from then on.
    is_in_line: bool,
}

/// What isn't over yet of what is to stop.
#[derive(Debug, PartialEq)]
#[cfg(any(feature = "discord", test))]
enum Left {
    AtWork,
    InLine,
    Elsewhere,
}

#[derive(Default)]
struct State {
    last: u64,
    /// By chat, each of which has one turn at a time.
    going: HashMap<String, Under>,
    /// Those of the inbox that it has.
    has: HashMap<String, Has>,
    /// Those that are over, which couldn't be written.
    unsaid: HashMap<String, (Asked, Value)>,
    /// By chat: what came to it before then is called off.
    off: HashMap<String, Instant>,
    has_ended: bool,
}

pub struct Companion {
    folder: PathBuf,
    program: OnceLock<Arc<dyn Program>>,
    state: Mutex<State>,
}

/// Something of the inbox on its way to the agent. Dropped, it was called off.
pub struct Given {
    companion: Arc<Companion>,
    id: String,
    asked: Asked,
    came: Instant,
    /// OpenAB had it before it was started again.
    is_left: bool,
    is_over: bool,
}

/// A turn, from when the agent is given it. Dropped, it was stopped.
pub struct Turn {
    companion: Arc<Companion>,
    chat: String,
    given: Option<Given>,
    is_over: bool,
}

/// From here on it says what the bot does there.
pub fn start(folder: &Path) -> io::Result<()> {
    let companion = Companion::new(folder)?;
    let _ = COMPANION.set(companion);
    Ok(())
}

pub fn is_on() -> bool {
    COMPANION.get().is_some()
}

pub fn has_program(program: Arc<dyn Program>) {
    if let Some(companion) = COMPANION.get() {
        let _ = companion.program.set(program);
    }
}

/// OpenAB ends: what is dropped from now on was cut off, not called off.
pub fn end() {
    if let Some(companion) = COMPANION.get() {
        companion.state().has_ended = true;
    }
}

/// The agent is given these.
pub fn begins(chat: &str, parent: Option<&str>, batch: &mut [BufferedMessage]) -> Option<Turn> {
    COMPANION.get().map(|companion| companion.begins(chat, parent, batch))
}

/// A message whose answer was cut off and that nobody goes on with.
pub fn cut_off(chat: &str, message: &str) {
    if let Some(companion) = COMPANION.get() {
        companion.says_end(&companion.never_ran(chat, message, "failed", Some("The answer was cut off")));
    }
}

/// Whether what came to that chat then was called off meanwhile.
pub fn is_called_off(chat: &str, came: Instant) -> bool {
    COMPANION.get().is_some_and(|companion| companion.state().off.get(chat).is_some_and(|off| came < *off))
}

/// What the program gave for that chat and isn't in line yet is called off. How much that is.
pub fn call_off(chat: &str) -> usize {
    let Some(companion) = COMPANION.get() else { return 0 };
    let mut state = companion.state();
    state.off.insert(chat.into(), Instant::now());
    state.has.values().filter(|its| its.chat == chat && !its.is_in_line).count()
}

/// What a tool may know of the turn it is called in.
pub fn facts(chat: &str) -> Option<Value> {
    COMPANION.get()?.state().going.get(chat).map(|its| its.facts.clone())
}

fn note(chat: &str, how: impl FnOnce(&mut Under)) {
    if let Some(companion) = COMPANION.get() {
        companion.state().going.get_mut(chat).map(how);
    }
}

/// What the bot said there last.
pub fn posted(chat: &str, message: &str) {
    note(chat, |its| {
        if its.task == tokio::task::try_id() {
            its.answer = Some(message.into());
        }
    });
}

pub fn took_back(chat: &str, message: &str) {
    note(chat, |its| its.answer = its.answer.take().filter(|answer| answer != message));
}

/// How the agent's turn ended, by its own word, and what went wrong.
pub fn ended(chat: &str, stop_reason: Option<&str>, why: Option<&str>) {
    note(chat, |its| (its.is_stopped, its.why) = (stop_reason == Some("cancelled"), why.map(String::from)));
}

/// The agent does something.
pub fn goes_on(chat: &str) {
    if let Some(companion) = COMPANION.get() {
        companion.goes_on(chat);
    }
}

/// Whether the bot is spoken to in that chat without a mention.
pub fn listens(chat: &str) -> bool {
    COMPANION.get().is_some_and(|companion| companion.listens().hears(chat, now_ms()))
}

/// Whether the threads there are the program's to open. It says who is heard there without a mention, too.
pub fn has(channel: &str) -> bool {
    COMPANION.get().is_some_and(|companion| companion.listens().channels.contains(channel))
}

/// Whether that message is the bot's to take on. It isn't where the program gives the agent what it is about.
pub async fn takes(chat: &str, message: &str) -> bool {
    ask("openab/takes", json!({"chat": chat, "message": message}), QUESTION).await != Some(json!(false))
}

/// Whether what the agent came to in its turn there is still wanted.
pub async fn may_post(chat: &str) -> bool {
    let Some(turn) = facts(chat) else { return true };
    ask("openab/may_post", turn, QUESTION).await != Some(json!(false))
}

/// The thread there for what a schedule reports.
pub async fn thread(channel: &str, name: &str, schedule: Option<&str>) -> Option<String> {
    let thread = ask("openab/thread", json!({"channel": channel, "name": name, "schedule": schedule}), OPENING).await?;
    thread.as_str().map(String::from)
}

async fn ask(method: &str, params: Value, longest: Duration) -> Option<Value> {
    COMPANION.get()?.ask(method, params, longest).await
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

impl Listens {
    fn hears(&self, chat: &str, now: u64) -> bool {
        now < self.until && self.chats.contains(chat)
    }
}

impl Companion {
    fn new(folder: &Path) -> io::Result<Arc<Self>> {
        for each in ["inbox", "turns"] {
            std::fs::create_dir_all(folder.join(each))?;
        }
        for each in std::fs::read_dir(folder.join("turns"))? {
            let each = each?;
            if each.metadata()?.modified()?.elapsed().is_ok_and(|ago| ago > KEPT) {
                std::fs::remove_file(each.path())?;
            }
        }
        Ok(Arc::new(Self { folder: folder.into(), program: OnceLock::new(), state: Mutex::default() }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Asked again while the program is being started again.
    async fn ask(&self, method: &str, params: Value, longest: Duration) -> Option<Value> {
        let program = self.program.get()?;
        let answer = async {
            loop {
                if let Some(answer) = program.ask(method, params.clone()).await {
                    return answer;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        let answer = tokio::time::timeout(longest, answer).await.ok();
        if answer.is_none() {
            warn!(method, "the conversations' tools didn't answer");
        }
        answer
    }

    fn listens(&self) -> Listens {
        let text = std::fs::read(self.folder.join("listens.json")).unwrap_or_default();
        serde_json::from_slice(&text).unwrap_or_default()
    }

    /// Later ones have higher numbers, also after a restart.
    fn number(&self) -> u64 {
        let mut state = self.state();
        state.last = now_ms().max(state.last + 1);
        state.last
    }

    fn write(&self, file: &str, what: &impl Serialize) -> bool {
        let written = write_whole(&self.folder.join(file), what);
        if let Err(e) = &written {
            warn!(file, error = %e, "couldn't write for the conversations' tools");
        }
        written.is_ok()
    }

    fn begins(self: &Arc<Self>, chat: &str, parent: Option<&str>, batch: &mut [BufferedMessage]) -> Turn {
        let came = batch.iter().map(|msg| msg.arrived_at).min().unwrap_or_else(Instant::now);
        let given = batch.iter_mut().find_map(|msg| msg.given.take()).map(|mut given| {
            given.counts();
            given
        });
        let from: Vec<&str> = match &given {
            Some(given) => vec![&given.id],
            None => batch.iter().map(|msg| msg.trigger_msg.message_id.as_str()).collect(),
        };
        let by: Option<Vec<_>> = batch.iter().map(|msg| msg.asked_by.clone()).collect();
        let turn = self.number();
        let mut facts = json!({"turn": turn, "chat": chat, "parent": parent, "from": from, "by": by.map(|by| by.concat())});
        if given.is_none() && batch.iter().any(|msg| msg.is_request) {
            facts["is_request"] = json!(true);
        }
        self.write(&format!("turns/{turn}.begins.json"), &facts);
        let under = Under { facts, came, task: tokio::task::try_id(), answer: None, is_stopped: false, why: None, said: Instant::now() };
        self.state().going.insert(chat.into(), under);
        Turn { companion: self.clone(), chat: chat.into(), given, is_over: false }
    }

    fn goes_on(&self, chat: &str) {
        let turn = {
            let mut state = self.state();
            let its = state.going.get_mut(chat).filter(|its| its.said.elapsed() >= PROGRESS);
            let Some(its) = its else { return };
            its.said = Instant::now();
            its.facts["turn"].clone()
        };
        self.write(&format!("turns/{turn}.goes-on.json"), &json!({"turn": turn, "chat": chat, "at": now_ms()}));
    }

    /// The end of one that the agent didn't get, or not again.
    fn never_ran(&self, chat: &str, from: &str, how: &str, why: Option<&str>) -> Value {
        json!({"turn": self.number(), "chat": chat, "from": [from], "ends": how, "why": why, "at": now_ms()})
    }

    fn says_end(&self, end: &Value) -> bool {
        self.write(&format!("turns/{}.ends.json", end["turn"]), end)
    }

    /// Says what became of one of the inbox, whatever happens meanwhile: `end` is what is said, once more if need be. It isn't
    /// looked at again before that is done.
    fn is_over(&self, id: &str, asked: &Asked, end: Value) {
        let file = format!("inbox/{id}.taken");
        self.write(&file, &Asked { over: Some(end.clone()), ..asked.clone() });
        let is_gone = || match std::fs::remove_file(self.folder.join(&file)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        };
        let is_said = self.says_end(&end) && is_gone().inspect_err(|e| warn!(id, error = %e, "couldn't take that away")).is_ok();
        let mut state = self.state();
        if is_said {
            state.has.remove(id);
        } else {
            state.unsaid.insert(id.into(), (asked.clone(), end));
        }
    }

    /// What there is for the agent now, the first first: what it had before OpenAB was started again, and then one of each
    /// chat. What came to a chat before something that `stops` it is over.
    fn next(self: &Arc<Self>) -> io::Result<Vec<Given>> {
        let unsaid = std::mem::take(&mut self.state().unsaid);
        unsaid.into_iter().for_each(|(id, (asked, end))| self.is_over(&id, &asked, end));
        // What stops something stops what came until now, here and among what is said there.
        let now = Instant::now();
        let mut found = Vec::new();
        for each in std::fs::read_dir(self.folder.join("inbox"))? {
            let name = each?.file_name().into_string().unwrap_or_default();
            let Some((id, kind @ ("json" | "taken"))) = name.split_once('.') else { continue };
            let is_id = (1..=20).contains(&id.len()) && id.bytes().all(|c| c.is_ascii_digit());
            if !is_id || self.state().has.contains_key(id) {
                continue;
            }
            let text = match std::fs::read(self.folder.join("inbox").join(&name)) {
                // It was over just now.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                // Nobody knows what may not go before it.
                text => text?,
            };
            let asked: Asked = serde_json::from_slice(&text).unwrap_or_default();
            let is_new = kind == "json";
            found.push(((is_new, id.len(), id.to_string()), asked, !is_new));
        }
        found.sort_by(|a, b| a.0.cmp(&b.0));
        let takes = |id: &str| std::fs::rename(self.folder.join(format!("inbox/{id}.json")), self.folder.join(format!("inbox/{id}.taken")));
        let mut stops = HashMap::new();
        for ((is_new, len, id), asked, _) in &mut found {
            if asked.stops && asked.over.is_none() {
                // One from before a restart did so then: what there was is over, and what was said since stays.
                if std::mem::take(is_new) {
                    takes(id)?;
                    self.state().off.insert(asked.chat.clone(), now);
                }
                let last = stops.entry(asked.chat.clone()).or_insert_with(|| (*len, id.clone()));
                *last = last.clone().max((*len, id.clone()));
            }
        }
        let mut next = Vec::new();
        let mut held = HashSet::new();
        for ((is_new, len, id), asked, is_left) in found {
            let is_right = asked.chat.parse::<u64>().is_ok_and(|id| id > 0);
            let is_off = stops.get(&asked.chat).is_some_and(|last| (len, &id) < (last.0, &last.1));
            let is_free = !self.state().has.values().any(|its| its.chat == asked.chat);
            // Not even what stops something is done before all from before it is called off.
            if held.contains(&asked.chat) || is_right && !is_off && !asked.stops && !is_free {
                continue;
            }
            if is_new {
                if let Err(e) = takes(&id) {
                    warn!(id, error = %e, "couldn't take what the conversations' tools ask for");
                    held.insert(asked.chat);
                    continue;
                }
            }
            self.state().has.insert(id.clone(), Has { chat: asked.chat.clone(), came: now, is_in_line: false });
            if let Some(end) = asked.over.clone() {
                self.is_over(&id, &asked, end);
                continue;
            }
            let given = Given { companion: self.clone(), id, asked, came: now, is_left, is_over: false };
            if !is_right {
                given.failed("It can't be read");
            } else if is_off {
                given.over("stopped", None);
            } else if given.asked.times >= TIMES {
                given.failed("The agent was cut off each time");
            } else {
                next.push(given);
            }
        }
        Ok(next)
    }

    /// What came there before then and isn't over.
    #[cfg(any(feature = "discord", test))]
    fn left(&self, chat: &str, then: Instant) -> Option<Left> {
        let state = self.state();
        if state.going.get(chat).is_some_and(|its| its.came < then) {
            return Some(Left::AtWork);
        }
        let mut old = state.has.values().filter(|its| its.chat == chat && its.came < then).peekable();
        old.peek()?;
        Some(if old.any(|its| its.is_in_line) { Left::InLine } else { Left::Elsewhere })
    }
}

impl Given {
    pub fn failed(self, why: &str) {
        self.over("failed", Some(why));
    }

    fn over(mut self, how: &str, why: Option<&str>) {
        self.say(how, why);
    }

    /// The agent gets it now.
    fn counts(&mut self) {
        self.asked.times += 1;
        self.companion.write(&format!("inbox/{}.taken", self.id), &self.asked);
    }

    fn say(&mut self, how: &str, why: Option<&str>) {
        self.is_over = true;
        let end = self.companion.never_ran(&self.asked.chat, &self.id, how, why);
        self.companion.is_over(&self.id, &self.asked, end);
    }
}

impl Drop for Given {
    fn drop(&mut self) {
        if !self.is_over && !self.companion.state().has_ended {
            self.say("stopped", None);
        }
    }
}

impl Turn {
    /// Whether the agent had it before.
    pub fn is_again(&self) -> bool {
        self.given.as_ref().is_some_and(|given| given.asked.times > 1)
    }

    /// The agent gets it once more.
    pub fn again(&mut self) {
        if let Some(given) = &mut self.given {
            given.counts();
        }
    }

    /// The agent's turn is over, and what it said is posted: `result` is what `stream_prompt_blocks` gave.
    pub fn over(mut self, result: &Result<bool>) {
        self.say(match result {
            Ok(true) => ("done", None),
            Ok(false) => ("failed", None),
            Err(e) => ("failed", Some(e.to_string())),
        });
    }

    fn say(&mut self, (how, why): (&str, Option<String>)) {
        self.is_over = true;
        let Some(its) = self.companion.state().going.remove(&self.chat) else { return };
        let why = its.why.or(why);
        let how = match (its.is_stopped, &why) {
            (true, _) => "stopped",
            (_, Some(_)) => "failed",
            _ => how,
        };
        let mut end = its.facts;
        end["ends"] = json!(how);
        end["problem"] = json!(why.as_deref().and_then(crate::error_display::account_problem));
        end["why"] = json!(why);
        end["answer"] = json!(its.answer);
        end["at"] = json!(now_ms());
        match self.given.take() {
            Some(mut given) => {
                given.is_over = true;
                self.companion.is_over(&given.id, &given.asked, end);
            }
            None => drop(self.companion.says_end(&end)),
        }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        // What was cut off is given again: by `next`, or as any message is (`crate::busy`).
        if !self.is_over && !self.companion.state().has_ended {
            self.say(("stopped", None));
        }
    }
}

/// Whole at once, for whoever reads it any moment.
fn write_whole(file: &Path, what: &impl Serialize) -> io::Result<()> {
    let mut whole = tempfile::NamedTempFile::new_in(file.parent().unwrap_or(Path::new(".")))?;
    whole.write_all(&serde_json::to_vec(what)?)?;
    whole.persist(file)?;
    Ok(())
}

#[cfg(feature = "discord")]
pub use at_server::{watch, Raw, Reach};

#[cfg(feature = "discord")]
mod at_server {
    use super::*;
    use crate::acp::{ContentBlock, SessionPool};
    use crate::adapter::{ChannelRef, ChatAdapter, MessageRef, SenderContext};
    use crate::discord::timestamp_ms_to_snowflake;
    use crate::dispatch::Dispatcher;
    use crate::in_line::Lines;
    use serenity::cache::Cache;
    use serenity::client::{Context, RawEventHandler};
    use serenity::gateway::ShardManager;
    use serenity::model::event::Event;
    use serenity::model::id::ChannelId;
    use tokio::time::sleep;

    const LOOK: Duration = Duration::from_secs(1);
    /// How long the agent may take to stop.
    const STOPPING: Duration = Duration::from_secs(60);

    /// What it takes to have the agent do something in a chat.
    pub struct Reach {
        pub lines: Lines,
        pub dispatcher: Arc<Dispatcher>,
        pub pool: Arc<SessionPool>,
        pub adapter: Arc<dyn ChatAdapter>,
        pub cache: Arc<Cache>,
        pub shards: Arc<ShardManager>,
    }

    /// Gives the agent what the program asks for, for as long as OpenAB runs and whenever the bot is connected.
    pub async fn watch(reach: Reach) {
        let Some(companion) = COMPANION.get().cloned() else { return };
        // The one from before a restart may take a while to end.
        let _lock = loop {
            match crate::wakes::begin(&companion.folder) {
                Ok(Some(lock)) => break lock,
                Ok(None) => {}
                Err(e) => warn!(error = %e, "couldn't lock the folder of the conversations' tools"),
            }
            sleep(LOOK).await;
        };
        let (reach, run) = (Arc::new(reach), companion.number());
        let (mut told, mut warned) = (None, String::new());
        loop {
            let is_connected = crate::wakes::is_connected(&reach.shards).await;
            if let Some(program) = companion.program.get() {
                let now = Some((program.starts(), is_connected));
                if now != told {
                    // What the agent was at in another run is over, and whoever was just started knows of none.
                    if program.tell("openab/run", json!({"run": run, "is_connected": is_connected})).await {
                        told = now;
                    }
                }
            }
            if is_connected {
                match companion.next() {
                    Ok(all) => all.into_iter().for_each(|given| drop(tokio::spawn(reach.clone().hand_over(given)))),
                    Err(e) if e.to_string() != warned => {
                        warned = e.to_string();
                        warn!(error = %e, "couldn't see to what the conversations' tools ask for");
                    }
                    Err(_) => {}
                }
            }
            sleep(LOOK).await;
        }
    }

    impl Reach {
        async fn hand_over(self: Arc<Self>, given: Given) {
            let asked = given.asked.clone();
            let has_stopped = !asked.stops || given.is_left || tokio::time::timeout(STOPPING, self.stop(&asked.chat, given.came)).await.is_ok();
            if !has_stopped {
                return given.failed("The agent didn't stop in time");
            }
            if asked.restarts {
                self.pool.restarts(&format!("discord:{}", asked.chat)).await;
            }
            if asked.text.trim().is_empty() {
                return given.over("done", None);
            }
            // It may have become another's while OpenAB was off, and what the agent does by the time that is stopped is done.
            // So it waits for an answer, however long the program takes to start.
            let is_off = || is_called_off(&asked.chat, given.came);
            let is_wanted = async {
                while given.is_left && !is_off() {
                    // Anything but that word is none, as where the program made a mistake.
                    match ask("openab/may_post", json!({"chat": asked.chat}), QUESTION).await {
                        Some(Value::Bool(is_wanted)) => return is_wanted,
                        _ => sleep(LOOK).await,
                    }
                }
                true
            };
            if !is_wanted.await || is_off() {
                return given.over("stopped", None);
            }
            let (me, name) = {
                let me = self.cache.current_user();
                (me.id.to_string(), me.name.clone())
            };
            let sender = SenderContext {
                schema: "openab.sender.v1".into(),
                sender_id: me.clone(),
                sender_name: name.clone(),
                display_name: name.clone(),
                channel: "discord".into(),
                channel_id: asked.parent.clone().unwrap_or_else(|| asked.chat.clone()),
                thread_id: asked.parent.as_ref().map(|_| asked.chat.clone()),
                is_bot: true,
                timestamp: Some(chrono::Utc::now().to_rfc3339()),
                message_id: None,
                receiver_id: Some(me.clone()),
                // Whoever it is for, these aren't their words.
                from_owner: Some(false),
                private: Some(asked.private),
            };
            let channel = ChannelRef {
                platform: "discord".into(),
                channel_id: asked.chat.clone(),
                thread_id: None,
                parent_id: asked.parent,
                origin_event_id: None,
            };
            let before = (asked.times > 0).then(|| ContentBlock::Text { text: crate::busy::GOES_ON.into() });
            // There is no message to react to.
            let trigger = MessageRef { channel: channel.clone(), message_id: String::new() };
            let sender = serde_json::to_string(&sender).unwrap_or_default();
            let text = crate::openings::plain(&asked.text);
            let mut msg = BufferedMessage::new(sender, name, text, before.into_iter().collect(), trigger);
            msg.is_request = true;
            msg.may_go_unanswered = true;
            msg.asked_by = asked.asked_by;
            msg.work = crate::busy::begin(None);
            msg.arrived_at = given.came;
            if let Some(its) = given.companion.state().has.get_mut(&given.id) {
                its.is_in_line = true;
            }
            msg.given = Some(given);
            let key = self.dispatcher.key("discord", &asked.chat, &me);
            if let Err(e) = self.dispatcher.submit(key, channel, self.adapter.clone(), msg).await {
                warn!(chat = %asked.chat, error = %e, "couldn't give the agent what the conversations' tools ask for");
            }
        }

        /// Ends what the agent is at there, or is about to be, from before then. What is said there and waited is let go of as
        /// it gets to its turn (`is_called_off`).
        async fn stop(&self, chat: &str, then: Instant) {
            crate::busy::call_off(chat);
            if let Ok(channel) = chat.parse::<ChannelId>() {
                self.lines.call_off(channel, timestamp_ms_to_snowflake(now_ms() - then.elapsed().as_millis() as u64));
            }
            let key = format!("discord:{chat}");
            // Another that came since stops this one, too.
            while let Some(left) = COMPANION.get().and_then(|its| its.left(chat, then)).filter(|_| !is_called_off(chat, then)) {
                match left {
                    Left::AtWork => drop(self.pool.cancel_session(&key).await),
                    Left::InLine => drop(self.pool.places().call_off(&key)),
                    Left::Elsewhere => {}
                }
                sleep(Duration::from_millis(500)).await;
            }
        }
    }

    /// Passes on what the server sends, to whoever goes by it.
    pub struct Raw;

    #[async_trait]
    impl RawEventHandler for Raw {
        async fn raw_event(&self, _: Context, event: Event) {
            let Some((name, what)) = told(&event) else { return };
            if let Some(program) = COMPANION.get().and_then(|companion| companion.program.get()) {
                program.tell("openab/event", json!({"t": name, "d": what})).await;
            }
        }
    }

    /// A SoloCrew server's own events come whole, and of Discord's what Serenity knows: a message's flags are the server's to
    /// be asked for.
    pub(super) fn told(event: &Event) -> Option<(String, Value)> {
        match event {
            Event::Unknown(event) => Some((event.kind.clone(), serde_json::to_value(&event.value).ok()?)),
            Event::MessageCreate(event) => {
                let (msg, id) = (&event.message, |id: u64| id.to_string());
                let what = json!({
                    "id": id(msg.id.get()), "channel_id": id(msg.channel_id.get()), "timestamp": msg.timestamp,
                    "author": {"id": id(msg.author.id.get())},
                });
                Some(("MESSAGE_CREATE".into(), what))
            }
            Event::ThreadUpdate(_) | Event::ThreadDelete(_) | Event::MessageDelete(_) | Event::MessageDeleteBulk(_) | Event::ReactionAdd(_) => {
                let mut whole = serde_json::to_value(event).ok()?;
                Some((whole["t"].as_str()?.into(), whole["d"].take()))
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::{ChannelRef, MessageRef};

    fn cases() -> Value {
        serde_json::from_str(include_str!("companion.cases.json")).unwrap()
    }

    fn here() -> (tempfile::TempDir, Arc<Companion>) {
        let dir = tempfile::tempdir().unwrap();
        let companion = Companion::new(dir.path()).unwrap();
        (dir, companion)
    }

    fn put(companion: &Companion, id: &str, asked: &Value) {
        std::fs::write(companion.folder.join(format!("inbox/{id}.json")), asked.to_string()).unwrap();
    }

    fn files(companion: &Companion, folder: &str) -> Vec<String> {
        let all = std::fs::read_dir(companion.folder.join(folder)).unwrap();
        let mut names: Vec<_> = all.map(|each| each.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        names
    }

    /// What is said of the turns of one kind, without what differs each time.
    fn said(companion: &Companion, kind: &str) -> Vec<Value> {
        let names = files(companion, "turns").into_iter().filter(|name| name.ends_with(&format!(".{kind}.json")));
        names
            .map(|name| {
                let mut what: Value = serde_json::from_slice(&std::fs::read(companion.folder.join("turns").join(name)).unwrap()).unwrap();
                assert!(what["turn"].as_u64().is_some_and(|turn| turn > 0));
                for key in ["turn", "at"] {
                    what.as_object_mut().unwrap().remove(key);
                }
                what
            })
            .collect()
    }

    fn message(id: &str, given: Option<Given>, asked_by: Option<Vec<String>>) -> Vec<BufferedMessage> {
        let channel = ChannelRef { platform: "discord".into(), channel_id: "301".into(), thread_id: None, parent_id: None, origin_event_id: None };
        let trigger = MessageRef { channel, message_id: id.into() };
        let mut msg = BufferedMessage::new("{}".into(), "amy".into(), "hi".into(), Vec::new(), trigger);
        (msg.given, msg.asked_by) = (given, asked_by);
        vec![msg]
    }

    #[test]
    fn what_is_asked_for_is_read_as_the_app_writes_it() {
        for case in cases()["asked"].as_array().unwrap() {
            let asked: Asked = serde_json::from_value(case["file"].clone()).unwrap();
            assert_eq!(serde_json::to_value(asked).unwrap(), case["read"], "{}", case["what"]);
        }
    }

    #[test]
    fn it_is_heard_without_a_mention_only_while_the_program_says_so() {
        let (_dir, companion) = here();
        assert!(!companion.listens().hears("202", 0));
        let its = &cases()["listens"];
        std::fs::write(companion.folder.join("listens.json"), its["file"].to_string()).unwrap();
        for case in its["cases"].as_array().unwrap() {
            let hears = companion.listens().hears(case["chat"].as_str().unwrap(), case["now"].as_u64().unwrap());
            assert_eq!(json!(hears), case["hears"], "{case}");
        }
        assert!(companion.listens().channels.contains("202"));
    }

    #[test]
    fn every_turn_says_how_it_ended() {
        for case in cases()["turns"].as_array().unwrap() {
            let (_dir, companion) = here();
            let by: Option<Vec<String>> = serde_json::from_value(case["from"]["asked_by"].clone()).unwrap();
            let given = case["from"]["inbox"].as_str().map(|id| {
                put(&companion, id, &json!({"chat": "301", "parent": "202", "text": "x", "asked_by": by}));
                companion.next().unwrap().remove(0)
            });
            let mut batch = message(case["from"]["message"].as_str().unwrap_or_default(), given, by);
            batch[0].is_request = case["from"]["is_request"] == true;
            let turn = companion.begins("301", Some("202"), &mut batch);
            assert_eq!(said(&companion, "begins"), [case["begins"].clone()], "{}", case["what"]);
            let how = &case["ended"];
            {
                let mut state = companion.state();
                let its = state.going.get_mut("301").unwrap();
                its.answer = how["answer"].as_str().map(String::from);
                its.is_stopped = how["stop_reason"] == "cancelled";
                its.why = how["why"].as_str().map(String::from);
            }
            let is_answered = how["ok"].as_bool().unwrap();
            turn.over(&Ok(is_answered));
            drop(batch);
            assert_eq!(said(&companion, "ends"), [case["ends"].clone()], "{}", case["what"]);
            assert!(files(&companion, "inbox").is_empty());
            assert!(companion.state().going.is_empty() && companion.state().has.is_empty());
        }
    }

    #[test]
    fn the_next_turn_doesnt_hide_how_the_last_one_ended() {
        let (_dir, companion) = here();
        for id in ["11", "12"] {
            companion.begins("301", None, &mut message(id, None, None)).over(&Ok(true));
        }
        let ends = said(&companion, "ends");
        assert_eq!(ends.iter().map(|end| &end["from"][0]).collect::<Vec<_>>(), ["11", "12"]);
    }

    #[test]
    fn what_was_cut_off_is_given_again_three_times_in_all() {
        let (dir, mut companion) = here();
        put(&companion, "7", &json!({"chat": "301", "text": "x"}));
        for times in 0..TIMES {
            let given = companion.next().unwrap().remove(0);
            assert_eq!(given.asked.times, times);
            assert!(companion.next().unwrap().is_empty(), "it has that one");
            let mut batch = message("", Some(given), None);
            let turn = companion.begins("301", None, &mut batch);
            companion.state().has_ended = true;
            drop((turn, batch));
            assert_eq!(files(&companion, "inbox"), ["7.taken"]);
            assert!(said(&companion, "ends").is_empty());
            companion = Companion::new(dir.path()).unwrap();
        }
        assert!(companion.next().unwrap().is_empty());
        assert_eq!(said(&companion, "ends")[0]["ends"], "failed");
        assert!(files(&companion, "inbox").is_empty());
    }

    #[test]
    fn one_that_only_waited_doesnt_count_as_had() {
        let (dir, companion) = here();
        put(&companion, "7", &json!({"chat": "301", "text": "x"}));
        let given = companion.next().unwrap().remove(0);
        companion.state().has_ended = true;
        drop(given);
        assert_eq!(Companion::new(dir.path()).unwrap().next().unwrap()[0].asked.times, 0);
    }

    #[test]
    fn what_ended_as_openab_did_is_said_and_never_done_again() {
        let (_dir, companion) = here();
        let end = json!({"turn": 5, "chat": "301", "from": ["7"], "ends": "done"});
        let left = json!({"chat": "301", "text": "x", "times": 1, "over": end});
        std::fs::write(companion.folder.join("inbox/7.taken"), left.to_string()).unwrap();
        assert!(companion.next().unwrap().is_empty());
        assert_eq!(files(&companion, "turns"), ["5.ends.json"]);
        assert!(files(&companion, "inbox").is_empty());
    }

    #[test]
    fn called_off_or_unreadable_it_is_said_so() {
        let (_dir, companion) = here();
        put(&companion, "7", &json!({"chat": "301", "text": "x"}));
        std::fs::write(companion.folder.join("inbox/8.json"), "{").unwrap();
        let mut all = companion.next().unwrap();
        assert_eq!(all.len(), 1);
        drop(all.pop());
        let ends = said(&companion, "ends");
        assert_eq!(ends.iter().map(|end| (&end["from"][0], &end["ends"])).collect::<Vec<_>>(), [(&json!("8"), &json!("failed")), (&json!("7"), &json!("stopped"))]);
        assert!(files(&companion, "inbox").is_empty());
    }

    fn ids(all: &[Given]) -> Vec<&str> {
        all.iter().map(|given| given.id.as_str()).collect()
    }

    #[test]
    fn a_chat_gets_one_at_a_time_and_a_stop_calls_off_what_came_before() {
        let (_dir, companion) = here();
        let put = |id: &str, chat: &str, stops: bool| put(&companion, id, &json!({"chat": chat, "text": "x", "stops": stops}));
        put("10", "301", false);
        put("9", "301", false);
        put("11", "302", false);
        let first = companion.next().unwrap();
        assert_eq!(ids(&first), ["9", "11"]);
        put("12", "301", true);
        put("13", "301", false);
        let stop = companion.next().unwrap();
        assert_eq!(ids(&stop), ["12"]);
        let ends = said(&companion, "ends");
        assert_eq!((ends.len(), &ends[0]["from"][0], &ends[0]["ends"]), (1, &json!("10"), &json!("stopped")));
        let off = companion.state().off["301"];
        assert!(first[0].came < off && off <= stop[0].came);
        assert_eq!(companion.left("301", stop[0].came), Some(Left::Elsewhere), "9 isn't over");
        drop(first);
        assert_eq!(companion.left("301", stop[0].came), None);
        drop(stop);
        assert_eq!(ids(&companion.next().unwrap()), ["13"]);
    }

    #[test]
    fn a_stop_from_before_a_restart_leaves_what_was_said_since() {
        let (_dir, companion) = here();
        put(&companion, "9", &json!({"chat": "301", "text": "x"}));
        put(&companion, "12", &json!({"chat": "301", "text": "x", "stops": true}));
        for id in ["9", "12"] {
            std::fs::rename(companion.folder.join(format!("inbox/{id}.json")), companion.folder.join(format!("inbox/{id}.taken"))).unwrap();
        }
        let next = companion.next().unwrap();
        assert_eq!((ids(&next), next[0].is_left), (vec!["12".into()], true));
        assert_eq!(said(&companion, "ends")[0]["ends"], "stopped", "what was given before it is over");
        assert!(companion.state().off.is_empty());
    }

    #[test]
    fn what_cant_be_said_is_kept_and_said_later() {
        let (_dir, companion) = here();
        put(&companion, "7", &json!({"chat": "301", "text": "x"}));
        let mut batch = message("", companion.next().unwrap().pop(), None);
        let turn = companion.begins("301", None, &mut batch);
        let turns = companion.folder.join("turns");
        std::fs::remove_dir_all(&turns).unwrap();
        turn.over(&Ok(true));
        assert_eq!(files(&companion, "inbox"), ["7.taken"]);
        std::fs::remove_file(companion.folder.join("inbox/7.taken")).unwrap();
        assert_eq!(companion.left("301", Instant::now()), Some(Left::Elsewhere), "nor forgotten");
        std::fs::create_dir(&turns).unwrap();
        assert!(companion.next().unwrap().is_empty(), "it isn't done again");
        assert_eq!(said(&companion, "ends")[0]["ends"], "done");
        assert!(files(&companion, "inbox").is_empty());
    }

    #[test]
    fn what_went_on_without_a_restart_counts_too() {
        let (_dir, companion) = here();
        put(&companion, "7", &json!({"chat": "301", "text": "x"}));
        let mut batch = message("", companion.next().unwrap().pop(), None);
        let mut turn = companion.begins("301", None, &mut batch);
        assert!(!turn.is_again());
        turn.again();
        assert!(turn.is_again());
        let kept: Asked = serde_json::from_slice(&std::fs::read(companion.folder.join("inbox/7.taken")).unwrap()).unwrap();
        assert_eq!(kept.times, 2);
    }

    #[cfg(feature = "discord")]
    #[test]
    fn the_servers_own_events_come_whole() {
        use serenity::model::event::{Event, GatewayEvent};
        let told = |t: &str, d: Value| {
            let event = json!({"op": 0, "s": 1, "t": t, "d": d});
            let GatewayEvent::Dispatch(_, event) = serde_json::from_value(event).unwrap() else { panic!("{t}") };
            let event: Event = event;
            at_server::told(&event)
        };
        let its = json!({"channel_id": "202", "revision": 4, "nested": {"at_work": true}});
        assert_eq!(told("SOLOCREW_TASKS_UPDATE", its.clone()), Some(("SOLOCREW_TASKS_UPDATE".into(), its)));
        let gone = told("MESSAGE_DELETE", json!({"id": "5", "channel_id": "301", "guild_id": "1"})).unwrap();
        assert_eq!((gone.0.as_str(), &gone.1["id"], &gone.1["channel_id"]), ("MESSAGE_DELETE", &json!("5"), &json!("301")));
        assert_eq!(told("TYPING_START", json!({"channel_id": "301", "user_id": "5", "timestamp": 1})), None);
    }
}
