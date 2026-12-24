//! fork: `[discord] wakes`: a schedule of the bot's owner has the agent do its work. What runs the schedule, on the same
//! Mac, leaves what is asked for in this folder. SoloCrew's Claude Code bots go by the same files, as one runner writes and
//! reads them for both (the app's fluxer_desktop/src/main/SoloCrewPluginWakes.ts), so change both.
//!
//! Each has files by its ID there: `.json`, what is asked for, which whoever asks takes away to call it off; `.taken` in its
//! place from when the agent has it, kept for a week; and `.state`, a line on how it stands, written again and again while
//! the bot is connected. Whoever asks touches the first two as long as it is wanted. `lock` is there once an OpenAB that can
//! do all this was connected.
//!
//! Each is a conversation of its own, so it is never mixed up with what the agent is at. That gets a thread, or a post on a
//! board, only once there is something to tell, and is that thread's from then on, for the owner to go on with. A run with
//! nothing to tell leaves nothing behind. One that was cut off is given to the agent once more, to go on where it was.

use crate::acp::pool::WAKE_KEY;
use crate::acp::protocol::{JsonRpcError, JsonRpcMessage};
use crate::acp::{classify_notification, AcpEvent, ContentBlock, SessionPool};
use crate::adapter::{parse_output_directives, ChannelRef, ChatAdapter, NO_REPLY};
use crate::discord::{works_in, DiscordAdapter};
use crate::forum_guidelines;
use crate::markdown::{convert_tables, TableMode};
use crate::outbound_images::{self, OutboundImage};
use anyhow::{anyhow, Result};
use chrono::{DateTime, Local};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use serenity::cache::Cache;
use serenity::gateway::{ConnectionStage, ShardManager};
use serenity::http::{Http, HttpError, LightMethod, Request, Route};
use serenity::model::channel::{Channel, ChannelFlags, ChannelType, ForumTag};
use serenity::model::id::ChannelId;
use serenity::model::Permissions;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, TryLockError};
use std::future::Future;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime};
use tokio::time::{sleep, timeout, Instant};
use tracing::{info, warn};

/// How often the folder is looked through, and after how long it is said again how one stands: whoever asks takes it after
/// 60 seconds that the bot is gone.
const LOOK: Duration = Duration::from_secs(1);
const SAY: Duration = Duration::from_secs(15);
/// How long whoever asks may be silent before one isn't wanted any more: they gave it up, or the Mac was shut down.
const WANTED: Duration = Duration::from_secs(2 * 60);
const KEPT: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// How often the agent is given one in all, and how long after it was cut off, times how often it was.
const TIMES: u32 = 3;
const AGAIN: Duration = Duration::from_secs(60);
/// How soon it is tried again when the server didn't answer, or every place was taken after all, and how often in all it is
/// tried to post something with the bot connected.
const SOON: Duration = Duration::from_secs(5);
const TRIES: u32 = 100;
/// Serenity's HTTP client has no timeout of its own. The look through the folder waits for a question, so that is given less.
/// Images have a timeout (`send_images`), within an upload's.
const QUESTION: Duration = Duration::from_secs(10);
const REQUEST: Duration = Duration::from_secs(60);
const UPLOAD: Duration = Duration::from_secs(6 * 60);
/// How long a turn may take, and how often it is looked whether the agent is there at all. A chat's ends after
/// `prompt_hard_timeout_secs`; whoever asks for this one has a limit of its own, and what comes later is still posted.
const LONGEST: Duration = Duration::from_secs(6 * 60 * 60);
const ALIVE: Duration = Duration::from_secs(30);
/// From when on one is late, in seconds.
const LATE: i64 = 5 * 60;
/// The most a post's first message may have, whatever the server takes from others.
const MOST_IN_POST: usize = 4000;
const MOST_IN_LINE: usize = 300;
const MOST_IN_TITLE: usize = 100;

/// Of the settings, what matters here.
pub struct Setup {
    pub folder: PathBuf,
    /// The bot's owner (`allowed_users`).
    pub owners: HashSet<u64>,
    pub allowed_guilds: HashSet<u64>,
    pub chinese: bool,
    pub forum_guidelines: bool,
    pub tables: TableMode,
}

/// What is asked for, as whoever asks writes it, and what became of it.
#[derive(Clone, Deserialize, Serialize)]
struct Wake {
    /// The schedule's name, and what the agent is to do, as the owner approved both.
    name: String,
    text: String,
    /// Where it reports, by ID.
    channel: String,
    /// The time it is for, in seconds; none when the owner asked for it right now.
    due: Option<i64>,
    /// Whether it comes more than once a day, so that its threads need the time in their names.
    #[serde(default)]
    often: bool,
    /// Whether only to say if the bot could be woken for it.
    #[serde(default)]
    check: bool,
    /// How often the agent was given it, when first, and what went wrong last.
    #[serde(default)]
    times: u32,
    #[serde(default)]
    at: Option<i64>,
    #[serde(default)]
    why: String,
    /// What the agent said in the end. From then on it is only to be posted, never done again.
    #[serde(default)]
    report: Option<String>,
    #[serde(default)]
    thread: Option<ChannelId>,
    /// How many of the report's messages are there.
    #[serde(default)]
    sent: usize,
    #[serde(default)]
    over: bool,
}

/// Where one reports, which the bot may.
struct Place {
    id: ChannelId,
    is_board: bool,
    /// How posts there are written, when the agent is to be told.
    guidelines: Option<String>,
    /// Those the bot can give a post, on a board where each needs one.
    tags: Option<Vec<ForumTag>>,
}

/// How an attempt at one ended.
enum End {
    /// It is over: how (the app's SCHEDULE_RUN_ENDS), and the line to say of it.
    Over(&'static str, String),
    /// The agent was cut off in the middle.
    CutOff,
    /// The agent never had it: there was no place, or no answer from the server. That doesn't count.
    NotYet,
}

pub struct Wakes {
    setup: Setup,
    pool: Arc<SessionPool>,
    http: Arc<Http>,
    cache: Arc<Cache>,
    shards: Arc<ShardManager>,
    adapter: DiscordAdapter,
    /// Those under way, each by what tells its schedule: two of one never go on at once.
    going: Mutex<HashMap<String, (String, String)>>,
    /// Until when one that was cut off, or couldn't begin, is left alone.
    resting: Mutex<HashMap<String, Instant>>,
    /// What was last said of each, and when.
    said: Mutex<HashMap<String, (String, Instant)>>,
}

impl Wakes {
    pub fn new(setup: Setup, pool: Arc<SessionPool>, client: &serenity::Client) -> Arc<Self> {
        Arc::new(Self {
            setup,
            pool,
            http: client.http.clone(),
            cache: client.cache.clone(),
            shards: client.shard_manager.clone(),
            adapter: DiscordAdapter::new(client.http.clone()),
            going: Default::default(),
            resting: Default::default(),
            said: Default::default(),
        })
    }

    /// Looks through the folder for as long as OpenAB runs, whenever the bot is connected.
    pub async fn watch(self: Arc<Self>) {
        let mut lock = None;
        let mut warned = String::new();
        loop {
            sleep(LOOK).await;
            if !self.is_connected().await {
                continue;
            }
            let looked = if lock.is_some() {
                self.look().await
            } else {
                begin(&self.setup.folder).map(|its| lock = its)
            };
            if let Err(e) = looked {
                let e = e.to_string();
                if e != warned {
                    warn!(folder = %self.setup.folder.display(), error = %e, "couldn't see to what the schedules ask for");
                    warned = e;
                }
            }
        }
    }

    /// Asked of what keeps the connections: of one that is lost and begun anew no handler is told until it is there again.
    async fn is_connected(&self) -> bool {
        let runners = self.shards.runners.lock().await;
        runners
            .values()
            .any(|runner| runner.stage == ConnectionStage::Connected)
    }

    async fn look(self: &Arc<Self>) -> io::Result<()> {
        // What the agent had already goes first: OpenAB was started again in the middle, or it was cut off.
        for (kind, has_it) in [("taken", true), ("json", false)] {
            for id in self.ids(kind)? {
                let is_wanted = self.is_wanted(&id, kind);
                if self.going.lock().unwrap().contains_key(&id) {
                    if is_wanted {
                        self.tell(&id, "working");
                    }
                    continue;
                }
                let Some(wake) = self.read(&id, kind).filter(|wake| !wake.over) else {
                    continue;
                };
                // What it came to is still told, however late.
                if !is_wanted && wake.report.is_none() {
                    continue;
                }
                match wake.check {
                    true => self.answer(&id, &wake).await,
                    false => self.see_to(id, wake, has_it).await,
                }
            }
        }
        Ok(())
    }

    /// Only says whether the bot could be woken for it.
    async fn answer(&self, id: &str, wake: &Wake) {
        if self.said.lock().unwrap().contains_key(id) {
            return;
        }
        match self.place(&wake.channel).await {
            Ok(place) => self.is_over(id, if place.is_some() { "0" } else { "shut" }, ""),
            Err(e) => {
                warn!(id, error = %e, "couldn't see whether the bot may report there, trying again")
            }
        }
    }

    /// Begins with one, or goes on with it, if it is its turn.
    async fn see_to(self: &Arc<Self>, id: String, wake: Wake, has_it: bool) {
        let rests = self
            .resting
            .lock()
            .unwrap()
            .get(&id)
            .is_some_and(|until| *until > Instant::now());
        if rests {
            return self.tell(&id, "working");
        }
        let its = (wake.name, wake.channel);
        let is_at_work = self
            .going
            .lock()
            .unwrap()
            .values()
            .any(|other| *other == its);
        if is_at_work || !self.has_room().await {
            return self.tell(&id, "busy");
        }
        // Whoever calls it off takes the file away: only one of the two gets it.
        if !has_it && fs::rename(self.file(&id, "json"), self.file(&id, "taken")).is_err() {
            return;
        }
        self.going.lock().unwrap().insert(id.clone(), its);
        self.tell(&id, "working");
        let wakes = self.clone();
        tokio::spawn(async move {
            let end = wakes
                .go(&id)
                .await
                .unwrap_or_else(|e| End::Over("1", plain(&format!("{e:#}"))));
            let rest = match end {
                End::Over(how, line) => {
                    wakes.is_over(&id, how, &line);
                    // One that has a thread is that thread's by now.
                    if let Err(e) = wakes.pool.discard_session(&format!("{WAKE_KEY}{id}")).await {
                        warn!(id, error = %e, "couldn't end the conversation of a schedule's run");
                    }
                    None
                }
                End::CutOff => Some(AGAIN * wakes.read(&id, "taken").map_or(1, |wake| wake.times)),
                End::NotYet => Some(SOON),
            };
            if let Some(rest) = rest {
                wakes
                    .resting
                    .lock()
                    .unwrap()
                    .insert(id.clone(), Instant::now() + rest);
            }
            wakes.going.lock().unwrap().remove(&id);
        });
    }

    /// Whether one more conversation can go on. One place is left for the owner, where there is more than one.
    async fn has_room(&self) -> bool {
        let going = self.going.lock().unwrap().len();
        let busy = going + self.pool.at_work().await;
        busy == 0 || busy + 1 < self.pool.max_sessions()
    }

    /// Has the agent do it, unless that is done, and posts what it came to.
    async fn go(&self, id: &str) -> Result<End> {
        let mut wake = self
            .read(id, "taken")
            .ok_or_else(|| anyhow!("What is asked for can't be read"))?;
        if wake.report.is_none() {
            let place = match self.place(&wake.channel).await {
                Ok(Some(place)) => place,
                Ok(None) => return Ok(End::Over("shut", String::new())),
                Err(e) => {
                    warn!(id, error = %e, "couldn't see where a schedule reports, trying again");
                    return Ok(End::NotYet);
                }
            };
            if wake.times >= TIMES {
                return Ok(End::Over("1", wake.why));
            }
            let key = format!("{WAKE_KEY}{id}");
            let ready = self.pool.get_or_create(&key, None).await;
            if ready
                .as_ref()
                .is_err_and(|e| e.to_string().starts_with("pool exhausted"))
            {
                return Ok(End::NotYet);
            }
            let now = Local::now();
            let blocks = blocks(&wake, &place, now);
            wake.times += 1;
            wake.at.get_or_insert(now.timestamp());
            // Unless it says otherwise.
            wake.why = "OpenAB was ended in the middle".into();
            self.keep(id, &wake)?;
            info!(id, schedule = %wake.name, times = wake.times, "a schedule has the agent do its work");
            let said = match ready {
                Ok(_) => self.turn(&key, blocks).await,
                Err(e) => Err(e),
            };
            match said {
                Ok(report) => wake.report = Some(report),
                Err(e) => {
                    let why = format!("{e:#}");
                    warn!(id, error = %why, "what a schedule has the agent do was cut off");
                    if let Some(problem) = account_problem(&why) {
                        return Ok(End::Over("account", problem.into()));
                    }
                    wake.why = plain(&why);
                }
            }
            self.keep(id, &wake)?;
        }
        match wake.report.clone() {
            Some(report) if is_silent(&report) => Ok(End::Over("0", String::new())),
            Some(report) => match self.post(id, &mut wake, &report).await {
                Err(e) if is_shut(&e) => Ok(End::Over("shut", String::new())),
                posted => posted.map(|()| End::Over("0", first_line(&taken_apart(&report).1))),
            },
            None if wake.times >= TIMES => Ok(End::Over("1", wake.why)),
            None => Ok(End::CutOff),
        }
    }

    /// One turn of its conversation: what the agent said last in it.
    async fn turn(&self, key: &str, blocks: Vec<ContentBlock>) -> Result<String> {
        self.pool
            .with_connection(key, |conn| {
                Box::pin(async move {
                    // That its conversation had to begin anew is for people to know.
                    conn.session_reset = false;
                    let mut heard = Heard {
                        is_codex: conn.agent_name.contains("codex-acp"),
                        ..Default::default()
                    };
                    let (mut rx, request) = conn.session_prompt(blocks).await?;
                    let began = Instant::now();
                    let end = loop {
                        let next = match timeout(ALIVE, rx.recv()).await {
                            Ok(Some(next)) => next,
                            Ok(None) => break Err(anyhow!("Agent process exited unexpectedly")),
                            Err(_) if !conn.alive() => break Err(anyhow!("Agent process died")),
                            Err(_) if began.elapsed() < LONGEST => continue,
                            Err(_) => {
                                conn.abandon_request(request).await;
                                break Err(anyhow!(
                                    "The agent took over {} hours",
                                    LONGEST.as_secs() / 3600
                                ));
                            }
                        };
                        match &next.id {
                            None => heard.take(&next),
                            // Of an earlier one that was given up.
                            Some(id) if id.as_u64() != Some(request) => {}
                            Some(_) => {
                                break match &next.error {
                                    Some(e) => Err(anyhow!(in_its_words(e))),
                                    None => heard.end(),
                                }
                            }
                        }
                    };
                    conn.prompt_done().await;
                    end
                })
            })
            .await
    }

    /// Posts what one came to, from where that was left off, in a thread or a post that is opened for it.
    async fn post(&self, id: &str, wake: &mut Wake, report: &str) -> Result<()> {
        let (tag, report) = taken_apart(report);
        let (text, images) = match self.adapter.takes_images() {
            true => outbound_images::take(&report).await,
            false => (report, Vec::new()),
        };
        let text = convert_tables(&text, self.setup.tables);
        let mut messages = self.messages(wake, &text).await;
        let place = self
            .surely(REQUEST, || async { Ok(self.place(&wake.channel).await?) })
            .await?;
        let place = place.ok_or_else(|| anyhow!(Shut))?;
        if wake.thread.is_none() {
            wake.thread = Some(
                self.surely(REQUEST, || self.open(&place, wake, &messages[0], tag))
                    .await?,
            );
            // A post begins with its first message.
            wake.sent = usize::from(place.is_board);
            self.keep(id, wake)?;
        }
        let thread = wake.thread.ok_or_else(|| anyhow!("No thread"))?;
        // Whoever goes on there goes on with this conversation.
        self.pool
            .move_session(&format!("{WAKE_KEY}{id}"), &format!("discord:{thread}"))
            .await;
        let to = ChannelRef {
            platform: "discord".into(),
            channel_id: thread.to_string(),
            thread_id: None,
            parent_id: None,
            origin_event_id: None,
        };
        // They go with a thread's first message, and right after a post's, which has no files with it.
        let with_images = usize::from(place.is_board);
        if place.is_board && !images.is_empty() {
            messages.insert(1, String::new());
        }
        for (index, message) in messages.iter().enumerate().skip(wake.sent) {
            match index == with_images && !images.is_empty() {
                true => self.say_with(&to, message, &images).await?,
                false => self.say(&to, message).await?,
            }
            wake.sent = index + 1;
            self.keep(id, wake)?;
        }
        Ok(())
    }

    /// The report's messages. The first says when one is late, and names the owner: nobody is in a new thread, and only who
    /// is hears of what is said there. Being mentioned brings them in.
    async fn messages(&self, wake: &Wake, text: &str) -> Vec<String> {
        let late = late_line(wake, self.setup.chinese);
        let owners = self
            .setup
            .owners
            .iter()
            .map(|id| format!("<@{id}>"))
            .filter(|owner| !text.contains(owner.as_str()));
        let owners = owners.collect::<Vec<_>>().join(" ");
        let limit = self.adapter.delivery_limit(text).await.min(MOST_IN_POST);
        let besides = late.chars().count() + owners.chars().count() + "\n\n\n\n".len();
        let mut parts = crate::format::split_message(text.trim(), limit.saturating_sub(besides));
        let first: Vec<&str> = [&late, &parts[0], &owners]
            .into_iter()
            .map(|part| part.trim())
            .filter(|part| !part.is_empty())
            .collect();
        parts[0] = first.join("\n\n");
        parts
    }

    async fn say(&self, to: &ChannelRef, text: &str) -> Result<()> {
        self.surely(REQUEST, || self.adapter.send_message(to, text))
            .await
            .map(|_| ())
    }

    /// Says something with images, or without them and which those were.
    async fn say_with(&self, to: &ChannelRef, text: &str, images: &[OutboundImage]) -> Result<()> {
        let Err(e) = self
            .surely(UPLOAD, || {
                self.adapter.send_images(to, text, images.to_vec(), None)
            })
            .await
        else {
            return Ok(());
        };
        warn!(thread = %to.channel_id, error = %e, "sending a report's images failed; it goes without them");
        if !text.is_empty() {
            self.say(to, text).await?;
        }
        let named: String = images
            .iter()
            .map(|image| format!("\n{}", image.line))
            .collect();
        self.say(
            to,
            &format!("⚠️ The images of this answer couldn't be sent:{named}"),
        )
        .await
    }

    /// Asks the server for something until it is done or refused, however long the bot isn't connected meanwhile.
    async fn surely<T, F: Future<Output = Result<T>>>(
        &self,
        longest: Duration,
        what: impl Fn() -> F,
    ) -> Result<T> {
        let mut tries = 0;
        loop {
            let e = match timeout(longest, what()).await {
                Ok(Err(e)) if passes(&e) => e,
                Ok(done) => return done,
                Err(e) => e.into(),
            };
            tries += 1;
            if tries == TRIES {
                return Err(e);
            }
            if tries == 1 {
                warn!(error = %e, "couldn't reach the server with what a schedule came to, trying until it goes");
            }
            sleep(SOON).await;
            while !self.is_connected().await {
                sleep(SOON).await;
            }
        }
    }

    /// Where one reports, if the bot may open a thread or a post there and write in it.
    async fn place(&self, channel: &str) -> serenity::Result<Option<Place>> {
        let Ok(id) = channel.parse::<ChannelId>() else {
            return Ok(None);
        };
        let read = timeout(QUESTION, self.http.get_channel(id)).await;
        let channel = match read.unwrap_or(Err(serenity::Error::Other("the server didn't answer")))
        {
            Ok(Channel::Guild(channel)) => channel,
            Ok(_) => return Ok(None),
            Err(e) if may_pass(&e) => return Err(e),
            Err(e) => {
                warn!(channel, error = %e, "the bot can't report where a schedule wants it to");
                return Ok(None);
            }
        };
        let needs = match channel.kind {
            ChannelType::Forum => Permissions::VIEW_CHANNEL | Permissions::SEND_MESSAGES,
            ChannelType::Text | ChannelType::News => {
                Permissions::VIEW_CHANNEL
                    | Permissions::CREATE_PUBLIC_THREADS
                    | Permissions::SEND_MESSAGES_IN_THREADS
            }
            _ => return Ok(None),
        };
        let may = {
            // As the gateway told of it: Serenity can't read what a SoloCrew server answers when it is asked for a guild.
            let guild = self
                .cache
                .guild(channel.guild_id)
                .ok_or(serenity::Error::Other(
                    "the server didn't tell of its guild yet",
                ))?;
            let me = guild.members.get(&self.cache.current_user().id);
            me.is_some_and(|me| guild.user_permissions_in(&channel, me).contains(needs))
        };
        if !may || !works_in(&self.setup.allowed_guilds, Some(channel.guild_id)) {
            return Ok(None);
        }
        let is_board = channel.kind == ChannelType::Forum;
        let guidelines = channel
            .topic
            .filter(|topic| self.setup.forum_guidelines && is_board && !topic.trim().is_empty());
        let mut tags = channel.available_tags;
        tags.retain(|tag| !tag.moderated);
        let needs_tag = is_board && channel.flags.contains(ChannelFlags::REQUIRE_TAG);
        if needs_tag && tags.is_empty() {
            return Ok(None);
        }
        Ok(Some(Place {
            id,
            is_board,
            guidelines,
            tags: needs_tag.then_some(tags),
        }))
    }

    /// Opens a thread, or a post that begins with `first`.
    async fn open(
        &self,
        place: &Place,
        wake: &Wake,
        first: &str,
        tag: Option<&str>,
    ) -> Result<ChannelId> {
        #[derive(Deserialize)]
        struct Made {
            id: ChannelId,
        }
        let mut thread = json!({"name": title_of(wake, self.setup.chinese)});
        match place.is_board {
            true => thread["message"] = json!({"content": first}),
            false => thread["type"] = json!(11),
        }
        if let Some(tags) = &place.tags {
            let named = tags
                .iter()
                .find(|its| tag.is_some_and(|tag| tag.eq_ignore_ascii_case(&its.name)));
            thread["applied_tags"] = json!(named.or(tags.first()).map(|tag| tag.id).as_slice());
        }
        let request = Request::new(
            Route::ChannelThreads {
                channel_id: place.id,
            },
            LightMethod::Post,
        );
        let made: Made = self
            .http
            .fire(request.body(Some(serde_json::to_vec(&thread)?)))
            .await?;
        Ok(made.id)
    }

    fn file(&self, id: &str, kind: &str) -> PathBuf {
        self.setup.folder.join(format!("{id}.{kind}"))
    }

    /// Those there are, the oldest first. Whatever goes by another name isn't one.
    fn ids(&self, kind: &str) -> io::Result<Vec<String>> {
        let mut ids = Vec::new();
        for each in fs::read_dir(&self.setup.folder)? {
            let name = each?.file_name();
            let id = name
                .to_str()
                .and_then(|name| name.strip_suffix(kind)?.strip_suffix('.'));
            ids.extend(
                id.filter(|id| {
                    (1..=20).contains(&id.len()) && id.bytes().all(|c| c.is_ascii_digit())
                })
                .map(String::from),
            );
        }
        ids.sort_by(|a, b| (a.len(), a).cmp(&(b.len(), b)));
        Ok(ids)
    }

    fn read(&self, id: &str, kind: &str) -> Option<Wake> {
        serde_json::from_slice(&fs::read(self.file(id, kind)).ok()?).ok()
    }

    /// Writes what became of one. When it was last asked for stays as it is: one that was given up, and tells something late,
    /// would look as if it were wanted again, and be done over once OpenAB is started anew.
    fn keep(&self, id: &str, wake: &Wake) -> io::Result<()> {
        let file = self.file(id, "taken");
        let asked = fs::metadata(&file)?.modified()?;
        write_whole(&file, &serde_json::to_string(wake)?, Some(asked))
    }

    /// Whether whoever asked for it still waits. For a moment nobody does, as the Mac wakes from sleep.
    fn is_wanted(&self, id: &str, kind: &str) -> bool {
        let touched = fs::metadata(self.file(id, kind)).and_then(|file| file.modified());
        touched.is_ok_and(|at| at.elapsed().is_ok_and(|ago| ago < WANTED) || at > SystemTime::now())
    }

    /// Says how one stands, for whoever asks for it.
    fn tell(&self, id: &str, line: &str) {
        let mut said = self.said.lock().unwrap();
        // How it ended stays so.
        if said.get(id).is_some_and(|(last, at)| {
            last.starts_with("over") || (last == line && at.elapsed() < SAY)
        }) {
            return;
        }
        match write_whole(&self.file(id, "state"), &format!("{line}\n"), None) {
            Ok(()) => _ = said.insert(id.into(), (line.into(), Instant::now())),
            Err(e) => warn!(id, error = %e, "couldn't say how a schedule's run stands"),
        }
    }

    /// It is over, `how` as the app has it, and the line to say of it.
    fn is_over(&self, id: &str, how: &str, line: &str) {
        let mut thread = None;
        if let Some(mut wake) = self.read(id, "taken") {
            wake.over = true;
            thread = wake.thread;
            if let Err(e) = self.keep(id, &wake) {
                warn!(id, error = %e, "couldn't note that a schedule's run is over");
            }
        }
        let thread = thread.map_or("-".into(), |thread| thread.to_string());
        self.tell(
            id,
            &[
                "over",
                how,
                &thread,
                if line.is_empty() { "-" } else { line },
            ]
            .join("\t"),
        );
    }
}

/// The bot may not report where a schedule wants it to.
#[derive(Debug)]
struct Shut;

impl std::fmt::Display for Shut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the bot may not report there")
    }
}

impl std::error::Error for Shut {}

/// What the agent says in a turn, and what its CLI does by itself.
#[derive(Default)]
struct Heard {
    is_codex: bool,
    /// Since its last tool, and before that. Only what comes last is the report; the rest is told on the way there.
    now: String,
    before: String,
    /// The message `now` ends with, for a CLI that numbers them.
    message: Option<String>,
    aside: String,
    has_worked: bool,
    has_failed: bool,
}

impl Heard {
    fn take(&mut self, msg: &JsonRpcMessage) {
        let update = msg.params.as_ref().and_then(|params| params.get("update"));
        let at = |path: &str| update.and_then(|update| update.pointer(path));
        // As Codex and Grok say that they ask their model over again, which then says all of it once more.
        if at("/_meta/codex/error/willRetry") == Some(&json!(true))
            || (at("/sessionUpdate") == Some(&json!("retry_state"))
                && at("/type") == Some(&json!("retrying")))
        {
            self.now.clear();
        }
        // A turn of Codex's that failed ends like any other.
        match at("/_meta/codex/threadStatus/type").and_then(Value::as_str) {
            Some("systemError") => self.has_failed = true,
            Some("active") => self.has_failed = false,
            _ => {}
        }
        // One that ends is no sign: it may have gone on in the background, while the agent reports.
        if at("/sessionUpdate") == Some(&json!("tool_call")) {
            self.has_worked = true;
            if !self.now.trim().is_empty() {
                self.before = std::mem::take(&mut self.now);
            }
        }
        let Some(AcpEvent::Text(text)) = classify_notification(msg) else {
            return;
        };
        let message = at("/messageId").and_then(Value::as_str);
        // Codex's model's messages are numbered. What codex-acp says by itself isn't: a warning, or what went wrong.
        if self.is_codex && message.is_none() {
            return self.aside.push_str(&text);
        }
        if message != self.message.as_deref() && !self.now.is_empty() {
            self.now.push_str("\n\n");
        }
        self.message = message.map(String::from);
        self.now.push_str(&text);
    }

    /// What it came to, as its turn ended.
    fn end(&self) -> Result<String> {
        if self.has_failed {
            let why = self
                .aside
                .rsplit("\n\n")
                .map(str::trim)
                .find(|part| !part.is_empty());
            return Err(anyhow!(why
                .unwrap_or("The agent's turn failed")
                .to_string()));
        }
        // A turn may end with a tool. One without a tool or a word didn't get to its model, whatever its CLI says of it.
        let said = if self.now.trim().is_empty() {
            &self.before
        } else {
            &self.now
        }
        .trim();
        anyhow::ensure!(
            self.has_worked || !said.is_empty(),
            "The agent ended its turn without a word"
        );
        Ok(said.to_string())
    }
}

/// What went wrong, as a CLI says it: Grok puts that in `data`, and Codex in the `message` there.
fn in_its_words(e: &JsonRpcError) -> String {
    let more = e
        .data
        .as_ref()
        .and_then(|data| data.as_str().or_else(|| data.get("message")?.as_str()));
    match more {
        Some(more) if e.message == "Internal error" => more.into(),
        Some(more) => format!("{}: {more}", e.message),
        None => e.message.clone(),
    }
}

/// What keeps the agent's account from working, going by how the CLIs say it: Codex, Grok and Antigravity alike
/// "Authentication required" while they are signed out.
fn account_problem(why: &str) -> Option<&'static str> {
    let why = why.to_lowercase();
    let says = |words: &[&str]| words.iter().any(|word| why.contains(word));
    if says(&["authentication required", "unauthorized", "not logged in"]) {
        Some("signed-out")
    } else if says(&[
        "usage limit",
        "usage_limit",
        "rate limited",
        "resource_exhausted",
        "quota reached",
    ]) {
        Some("limit")
    } else {
        None
    }
}

fn status_of(e: &serenity::Error) -> Option<u16> {
    match e {
        serenity::Error::Http(HttpError::UnsuccessfulRequest(answer)) => {
            Some(answer.status_code.as_u16())
        }
        _ => None,
    }
}

/// Whether what went wrong is the network, or a server that can't answer right now.
fn may_pass(e: &serenity::Error) -> bool {
    match e {
        serenity::Error::Http(HttpError::Request(_)) | serenity::Error::Other(_) => true,
        e => status_of(e).is_some_and(|status| status >= 500 || matches!(status, 408 | 429)),
    }
}

fn passes(e: &anyhow::Error) -> bool {
    // An upload that is refused says so in words alone.
    e.downcast_ref().is_some_and(may_pass) || e.downcast_ref::<reqwest::Error>().is_some()
}

fn is_shut(e: &anyhow::Error) -> bool {
    e.is::<Shut>() || matches!(e.downcast_ref().and_then(status_of), Some(403 | 404))
}

/// Makes the folder ready, once this is the only OpenAB that sees to it: that from before a restart may take a while to end.
/// The lock is kept as long as this one runs.
fn begin(folder: &Path) -> io::Result<Option<File>> {
    fs::create_dir_all(folder)?;
    #[cfg(unix)]
    fs::set_permissions(folder, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(folder.join("lock"))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(e)) => return Err(e),
    }
    for each in fs::read_dir(folder)? {
        let each = each?;
        let is_old = each
            .metadata()?
            .modified()?
            .elapsed()
            .is_ok_and(|ago| ago > KEPT);
        if is_old && each.file_name() != "lock" {
            fs::remove_file(each.path())?;
        }
    }
    Ok(Some(lock))
}

/// Whole at once, for whoever reads it any moment.
fn write_whole(file: &Path, text: &str, modified: Option<SystemTime>) -> io::Result<()> {
    let mut whole = tempfile::NamedTempFile::new_in(file.parent().unwrap_or(Path::new(".")))?;
    whole.write_all(text.as_bytes())?;
    if let Some(modified) = modified {
        whole.as_file().set_modified(modified)?;
    }
    whole.persist(file)?;
    Ok(())
}

/// What the agent is given: how posts are written where it reports, what this is, and the words its owner approved.
fn blocks(wake: &Wake, place: &Place, now: DateTime<Local>) -> Vec<ContentBlock> {
    let guidelines = place
        .guidelines
        .as_deref()
        .map(|text| forum_guidelines::framed(text.trim()));
    let texts = [
        guidelines,
        Some(note_of(wake, place, now)),
        Some(wake.text.clone()),
    ];
    texts
        .into_iter()
        .flatten()
        .map(|text| ContentBlock::Text { text })
        .collect()
}

fn note_of(wake: &Wake, place: &Place, now: DateTime<Local>) -> String {
    let clock = |at: DateTime<Local>| at.format("%Y-%m-%d %H:%M");
    let name = Value::from(wake.name.as_str());
    let mut note = vec![format!(
        "The schedule {name} sends you what is below, not somebody who waits in a chat: your owner approved it word for word, and it is time for it now."
    )];
    if let Some(due) = wake.due.and_then(local) {
        let late = (now - due).num_seconds() >= LATE;
        note.push(format!(
            "It is for {}{}.",
            clock(due),
            if late {
                format!(", and late: it is {} now", clock(now))
            } else {
                String::new()
            }
        ));
    }
    if wake.times > 0 {
        note.push("You had it before and were cut off in the middle: see first what is done already, and do only what is left.".into());
    }
    note.push(
        "Do it, then report in your final answer, after your last tool call: all of it there, its first line summing it up. That answer alone is posted, in a thread of its own, so nobody sees what you say before.".into(),
    );
    if let Some(tags) = &place.tags {
        let names: Vec<&str> = tags.iter().map(|tag| tag.name.as_str()).collect();
        note.push(format!(
            "It needs a tag there: begin it with [[tag:NAME]], NAME being one of {}.",
            json!(names)
        ));
    }
    note.push(format!("If there is nothing worth telling, your whole answer is {NO_REPLY}: then nothing is posted."));
    note.join(" ")
}

/// The tag a report asks for, and the report without what it begins with for OpenAB, as `[[tag:Bug]]`.
fn taken_apart(report: &str) -> (Option<&str>, String) {
    let report = report.trim_start();
    let tag = report
        .strip_prefix("[[tag:")
        .and_then(|rest| rest.split_once("]]"));
    (
        tag.map(|(tag, _)| tag.trim()),
        parse_output_directives(report).1,
    )
}

/// Whether the agent has nothing to tell. It may say why beside that.
fn is_silent(report: &str) -> bool {
    let mut lines = report
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty());
    let first = lines.next();
    first.is_none_or(|first| first == NO_REPLY) || lines.next_back() == Some(NO_REPLY)
}

fn local(seconds: i64) -> Option<DateTime<Local>> {
    Some(DateTime::from_timestamp(seconds, 0)?.with_timezone(&Local))
}

/// The day and the time as the owner's language has them: `12/25` and `07:00`, else `Dec 25` and `7:00 AM`.
fn in_words(at: DateTime<Local>, chinese: bool) -> (String, String) {
    let (day, time) = if chinese {
        ("%-m/%-d", "%H:%M")
    } else {
        ("%b %-d", "%-I:%M %p")
    };
    (at.format(day).to_string(), at.format(time).to_string())
}

/// What its thread is called: the schedule's name and the day.
fn title_of(wake: &Wake, chinese: bool) -> String {
    let at = wake
        .due
        .or(wake.at)
        .and_then(local)
        .unwrap_or_else(Local::now);
    let (day, time) = in_words(at, chinese);
    let comma = if chinese { "" } else { "," };
    let end = if wake.often {
        format!("{comma} {day}{comma} {time}")
    } else {
        format!("{comma} {day}")
    };
    let name: String = wake
        .name
        .chars()
        .take(MOST_IN_TITLE - end.chars().count())
        .collect();
    name + &end
}

/// What a report begins with when the agent was given it late; nothing for one in time.
fn late_line(wake: &Wake, chinese: bool) -> String {
    let (Some(due), Some(at)) = (wake.due.and_then(local), wake.at.and_then(local)) else {
        return String::new();
    };
    if (at - due).num_seconds() < LATE {
        return String::new();
    }
    let ((day, was), (_, came)) = (in_words(due, chinese), in_words(at, chinese));
    let day = if due.date_naive() == at.date_naive() {
        String::new()
    } else {
        format!("{day} ")
    };
    if chinese {
        format!("{day}{was} 的，{came} 才叫到")
    } else {
        format!("Due {day}at {was}, started at {came}")
    }
}

/// `text` as one plain line, for a page.
fn plain(text: &str) -> String {
    static MARKS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<(?:@[!&]?|#)\d+>|\*\*|__|~~|\|\||`").unwrap());
    let text = MARKS.replace_all(text, "");
    let words: Vec<&str> = text
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|word| !word.is_empty())
        .collect();
    words.join(" ").chars().take(MOST_IN_LINE).collect()
}

/// The first line of a report that says something, without what makes it a heading or a list.
fn first_line(report: &str) -> String {
    static BEGINS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\s*(?:[#>*-]+\s+)*").unwrap());
    let lines = report.lines().map(|line| plain(&BEGINS.replace(line, "")));
    lines
        .into_iter()
        .find(|line| !line.is_empty())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at(day: u32, hour: u32, minute: u32) -> i64 {
        Local
            .with_ymd_and_hms(2026, 12, day, hour, minute, 0)
            .unwrap()
            .timestamp()
    }

    fn wake(more: Value) -> Wake {
        let mut wake = json!({"name": "Daily digest", "text": "Sort the mail.", "channel": "201", "due": null});
        wake.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        serde_json::from_value(wake).unwrap()
    }

    fn update(update: Value) -> JsonRpcMessage {
        serde_json::from_value(
            json!({"method": "session/update", "params": {"sessionId": "s", "update": update}}),
        )
        .unwrap()
    }

    fn text(text: &str, message: Option<&str>) -> JsonRpcMessage {
        let mut chunk = json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}});
        if let Some(message) = message {
            chunk["messageId"] = json!(message);
        }
        update(chunk)
    }

    fn tool() -> JsonRpcMessage {
        update(
            json!({"sessionUpdate": "tool_call", "toolCallId": "t", "title": "Read", "status": "in_progress"}),
        )
    }

    fn heard(is_codex: bool, all: &[JsonRpcMessage]) -> Result<String> {
        let mut heard = Heard {
            is_codex,
            ..Default::default()
        };
        all.iter().for_each(|msg| heard.take(msg));
        heard.end()
    }

    #[test]
    fn a_thread_is_named_after_the_schedule_and_its_day() {
        let title = |more, chinese| title_of(&wake(more), chinese);
        assert_eq!(
            title(json!({"name": "每日摘要", "due": at(5, 7, 0)}), true),
            "每日摘要 12/5"
        );
        assert_eq!(
            title(
                json!({"name": "每日摘要", "due": at(25, 7, 0), "often": true}),
                true
            ),
            "每日摘要 12/25 07:00"
        );
        assert_eq!(
            title(json!({"due": at(25, 7, 0)}), false),
            "Daily digest, Dec 25"
        );
        assert_eq!(
            title(json!({"due": at(25, 19, 5), "often": true}), false),
            "Daily digest, Dec 25, 7:05 PM"
        );
        // One its owner asked for right now is of the day it was begun, also if it is posted later.
        assert_eq!(
            title(json!({"at": at(3, 23, 59)}), false),
            "Daily digest, Dec 3"
        );
        let long = title(json!({"name": "摘".repeat(200), "due": at(25, 7, 0)}), true);
        assert!(
            long.chars().count() == MOST_IN_TITLE && long.ends_with("摘 12/25"),
            "{long}"
        );
    }

    #[test]
    fn a_late_one_says_so() {
        let late = |due, at, chinese| late_line(&wake(json!({"due": due, "at": at})), chinese);
        assert_eq!(
            late(at(25, 9, 0), at(25, 11, 32), true),
            "09:00 的，11:32 才叫到"
        );
        assert_eq!(
            late(at(24, 23, 0), at(25, 7, 12), true),
            "12/24 23:00 的，07:12 才叫到"
        );
        assert_eq!(
            late(at(25, 9, 0), at(25, 11, 32), false),
            "Due at 9:00 AM, started at 11:32 AM"
        );
        assert_eq!(
            late(at(24, 23, 0), at(25, 7, 12), false),
            "Due Dec 24 at 11:00 PM, started at 7:12 AM"
        );
        assert_eq!(
            late(at(25, 9, 0), at(25, 9, 5), true),
            "09:00 的，09:05 才叫到"
        );
        assert_eq!(late(at(25, 9, 0), at(25, 9, 5) - 1, true), "");
        assert_eq!(late_line(&wake(json!({"at": at(25, 9, 0)})), true), "");
    }

    #[test]
    fn the_agent_is_told_what_this_is() {
        let place = |tags: Option<Value>| Place {
            id: ChannelId::new(201),
            is_board: tags.is_some(),
            guidelines: None,
            tags: tags.map(|tags| serde_json::from_value(tags).unwrap()),
        };
        let note = |more, tags| note_of(&wake(more), &place(tags), local(at(25, 9, 0)).unwrap());
        let first = note(json!({"name": "Say \"hi\"", "due": at(25, 9, 0)}), None);
        assert!(
            first.contains(r#"The schedule "Say \"hi\"" sends"#)
                && first.contains("It is for 2026-12-25 09:00."),
            "{first}"
        );
        assert!(
            !first.contains("late")
                && !first.contains("cut off")
                && !first.contains("tag")
                && first.contains(NO_REPLY),
            "{first}"
        );
        let again = note(json!({"due": at(25, 7, 0), "times": 1}), None);
        assert!(
            again.contains("and late: it is 2026-12-25 09:00 now.")
                && again.contains("cut off in the middle"),
            "{again}"
        );
        assert!(!note(json!({}), None).contains("It is for"));
        let tags = json!([{"id": "72", "name": "Idea", "moderated": false}, {"id": "73", "name": "Bug", "moderated": false}]);
        assert!(note(json!({}), Some(tags))
            .contains(r#"[[tag:NAME]], NAME being one of ["Idea","Bug"]."#));
    }

    #[test]
    fn the_report_is_what_comes_last() {
        let (a, b) = (|t| text(t, None), |t| text(t, None));
        assert_eq!(
            heard(false, &[a("I'll look."), tool(), b("All "), b("sorted.")]).unwrap(),
            "All sorted."
        );
        assert_eq!(
            heard(false, &[a("All sorted."), tool()]).unwrap(),
            "All sorted."
        );
        assert_eq!(
            heard(
                false,
                &[a("I'll look."), tool(), a("All sorted."), tool(), tool()]
            )
            .unwrap(),
            "All sorted."
        );
        assert_eq!(heard(false, &[tool()]).unwrap(), "");
        let ends = update(
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "t", "title": "Build", "status": "completed"}),
        );
        assert_eq!(
            heard(false, &[tool(), a("All "), ends, a("sorted.")]).unwrap(),
            "All sorted."
        );
        assert!(heard(false, &[]).is_err());
    }

    /// As codex-acp 2.13.0 and Grok 1.0.50 did it with a model that failed so.
    #[test]
    fn what_a_cli_says_by_itself_is_no_report() {
        let codex = |meta: Value| {
            update(json!({"sessionUpdate": "session_info_update", "_meta": {"codex": meta}}))
        };
        let warning = || text("Warning: Model metadata not found.\n\n", None);
        let fails = || codex(json!({"threadStatus": {"type": "systemError"}}));
        assert_eq!(
            heard(true, &[warning(), text("All sorted.", Some("m1"))]).unwrap(),
            "All sorted."
        );
        assert_eq!(
            heard(
                true,
                &[
                    text("I'm at it.", Some("m1")),
                    text("All ", Some("m2")),
                    text("sorted.", Some("m2"))
                ]
            )
            .unwrap(),
            "I'm at it.\n\nAll sorted."
        );
        let broken = heard(
            true,
            &[
                warning(),
                text("All sor", Some("m1")),
                fails(),
                text("stream disconnected before completion\n\n", None),
            ],
        );
        assert_eq!(
            broken.unwrap_err().to_string(),
            "stream disconnected before completion"
        );
        assert_eq!(
            heard(true, &[fails()]).unwrap_err().to_string(),
            "The agent's turn failed"
        );
        // Asked over again, it says all of it once more.
        let retries =
            codex(json!({"error": {"message": "Reconnecting... 1/5", "willRetry": true}}));
        assert_eq!(
            heard(
                true,
                &[
                    text("All sor", Some("m1")),
                    retries,
                    text("All sorted.", Some("m1"))
                ]
            )
            .unwrap(),
            "All sorted."
        );
        let grok = json!({"method": "_x.ai/session_notification", "params": {"update": {"sessionUpdate": "retry_state", "type": "retrying"}}});
        let grok = serde_json::from_value(grok).unwrap();
        assert_eq!(
            heard(
                false,
                &[text("All sor", None), grok, text("All sorted.", None)]
            )
            .unwrap(),
            "All sorted."
        );
    }

    /// Word for word what each said, Antigravity's quota as its own log has it.
    #[test]
    fn an_account_that_cant_is_told_from_the_rest() {
        let error = |code: i64, message: &str, data: Value| {
            in_its_words(
                &serde_json::from_value(json!({"code": code, "message": message, "data": data}))
                    .unwrap(),
            )
        };
        let limit = json!({"message": "You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro) or try again at 1:47 PM.", "codexErrorInfo": "usageLimitExceeded"});
        for (why, is) in [
            (error(-32000, "Authentication required", Value::Null), Some("signed-out")),
            ("JSON-RPC error -32000: Authentication required".into(), Some("signed-out")),
            (error(-32603, "Internal error", json!("Unauthorized (401) from https://api.x.ai/v1/responses: token invalidated.\n\n  Model: grok-4.6")), Some("signed-out")),
            (error(-32603, "Internal error", limit), Some("limit")),
            (error(-32003, "Rate limited", json!("API error (status 429 Too Many Requests): usage_limit_reached: The usage limit has been reached")), Some("limit")),
            ("RESOURCE_EXHAUSTED (code 429): Individual quota reached. Resets in 3h43m16s".into(), Some("limit")),
            ("stream disconnected before completion: Transport error: network error".into(), None),
            (error(-32603, "Internal error", json!("API error (status 500 Internal Server Error): The server had an error")), None),
        ] {
            assert_eq!(account_problem(&why), is, "{why}");
        }
        assert_eq!(
            error(-32602, "Invalid params", json!("no such model")),
            "Invalid params: no such model"
        );
        assert_eq!(
            error(-32603, "Internal error", Value::Null),
            "Internal error"
        );
    }

    #[test]
    fn an_agent_with_nothing_to_tell_may_say_why() {
        for silent in [
            "",
            " \n",
            NO_REPLY,
            "\n[[no_reply:true]] \n",
            "Nothing new.\n[[no_reply:true]]",
            "[[no_reply:true]]\n\nNothing new.",
        ] {
            assert!(is_silent(silent), "{silent:?}");
        }
        for told in [
            "All sorted.",
            "End with [[no_reply:true]] next time.",
            "One\n[[no_reply:true]]\nTwo",
        ] {
            assert!(!is_silent(told), "{told:?}");
        }
    }

    #[test]
    fn the_page_gets_one_plain_line() {
        assert_eq!(first_line("\n---\n"), "---");
        assert_eq!(
            first_line("\n\n## **3 letters** to answer\tnow \n- one"),
            "3 letters to answer now"
        );
        assert_eq!(
            first_line("<@500> `12` done, see <#201>\nmore"),
            "12 done, see"
        );
        assert_eq!(first_line("- > a list"), "a list");
        assert_eq!(first_line("-5 degrees"), "-5 degrees");
        assert_eq!(
            plain("The model\tis gone.\nAsk for another.\u{7}"),
            "The model is gone. Ask for another."
        );
        assert_eq!(plain(&"字".repeat(400)).chars().count(), MOST_IN_LINE);
        assert_eq!(
            taken_apart("[[tag: Bug ]]\nBroken"),
            (Some("Bug"), "Broken".into())
        );
        assert_eq!(
            taken_apart("[[tag:Bug]] Broken\nagain"),
            (Some("Bug"), "Broken\nagain".into())
        );
        assert_eq!(
            taken_apart("[[reply_to:5]]\nBroken [[tag:Bug]]"),
            (None, "Broken [[tag:Bug]]".into())
        );
    }

    #[test]
    fn only_one_openab_sees_to_a_folder_and_it_clears_what_is_old() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("wakes");
        let lock = begin(&folder).unwrap();
        assert!(lock.is_some() && begin(&folder).unwrap().is_none());
        let old = SystemTime::now() - KEPT - Duration::from_secs(60);
        for (name, at) in [
            ("1.taken", old),
            ("2.taken", SystemTime::now()),
            ("3.state", old),
        ] {
            write_whole(&folder.join(name), "{}", Some(at)).unwrap();
        }
        drop(lock);
        assert!(begin(&folder).unwrap().is_some());
        let mut left: Vec<_> = fs::read_dir(&folder)
            .unwrap()
            .map(|each| each.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(left, ["2.taken", "lock"]);
    }
}
