//! fork: `[discord] missed`: hands the agent what was said to the bot while it had no connection, as OpenAB didn't run or its
//! Mac slept: a SoloCrew server sends a bot nothing from then. It is what the app's Claude Code bots do (its
//! docs/spec/solocrew-desktop.md, "What was said while it was away", `SoloCrewPluginMissed.ts`), by the same limits: `plan`
//! and that one are held to one list of cases, `missed.cases.json`, there `SoloCrewMissed.cases.json`. Change both.
//!
//! As the bot connects anew it reads what was said in the chats it answers in since it last heard all (`crate::taken`), after
//! it went on with what it was cut off from. What it finds goes the way of any message (`Handler::message`), which says
//! whether it is for the bot, one chat after the other. What comes meanwhile waits for what was missed in its chat.

use crate::config::HomeReply;
use crate::discord::{as_it_comes, asked, in_home_channel, is_denied_user, takes_typed_commands, timestamp_ms_to_snowflake, works_in, Handler, DISCORD_EPOCH_MS};
use serenity::builder::GetMessages;
use serenity::model::channel::{ChannelType, GuildChannel, Message, MessageType};
use serenity::model::guild::UnavailableGuild;
use serenity::model::id::{ChannelId, GuildId, MessageId, UserId};
use serenity::prelude::{Context, EventHandler, SerenityError};
use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Mutex as Queue, OwnedMutexGuard};
use tokio::time::{sleep, timeout, timeout_at, Instant};
use tracing::{info, warn};

const HOUR_MS: u64 = 60 * 60_000;
/// What was said longer ago isn't handed over, nor what a bot said that doesn't name this one.
pub(crate) const OLDEST_MS: u64 = 24 * HOUR_MS;
const NEWS_MS: u64 = HOUR_MS;
/// The most messages handed over of one chat, and of all.
const MOST_IN_CHAT: usize = 20;
const MOST: usize = 50;
/// The history read at most, in pages: of one chat, and of all each time.
const PAGE: u8 = 100;
const PAGES_IN_CHAT: usize = 5;
const PAGES: usize = 60;
/// How soon it is tried again when the server can't be asked, times how often it was, and how often in all.
const RETRY: Duration = Duration::from_secs(30);
const TRIES: u32 = 5;
/// How long a message that comes meanwhile is held back at most, for what was missed before it to go first.
const HOLD: Duration = Duration::from_secs(10);
/// How long the agent may take for what was missed in a chat before the next goes.
const TURN: Duration = Duration::from_secs(10 * 60);
/// Those that came by the connection, of which the history has some too.
const HEARD: usize = 500;

/// When a message was sent, by its ID, and the first ID of a time.
const fn sent_at(id: u64) -> u64 {
    (id >> 22) + DISCORD_EPOCH_MS
}
fn id_at(ms: u64) -> u64 {
    timestamp_ms_to_snowflake(ms).get()
}

/// What a message is, before the agent has it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Is {
    Words,
    /// It calls a skill, which it does by how it begins: it goes by itself. The app's plugin has no such case: there the
    /// model runs the skill a message names, wherever in the turn.
    Skill,
    /// They call off what was said before, and `/reset` is still to be carried out.
    Cancel,
    Reset,
    /// A command, which could undo by now what was done since.
    Command,
}

/// A message for the bot that it didn't hear.
#[derive(Clone, Copy, Debug)]
pub struct Said {
    pub id: u64,
    pub by: u64,
    pub is_bot: bool,
    pub is_named: bool,
    pub is: Is,
}

/// What was missed in a chat, the first first.
#[derive(Debug, Default)]
pub struct Chat {
    pub said: Vec<Said>,
    /// There may be more before.
    pub has_earlier: bool,
    /// Each message is answered in a thread of its own.
    pub is_apart: bool,
}

/// What becomes of it.
#[derive(Debug, Default, PartialEq)]
pub struct Plan {
    /// Which of the chats.
    pub chat: usize,
    /// The `/reset` that called off what was before it.
    pub reset: Option<u64>,
    /// What goes to the agent, each as one message.
    pub turns: Vec<Vec<u64>>,
    /// The commands that aren't run.
    pub late: Vec<u64>,
    /// Not all there is goes.
    pub is_cut: bool,
}

/// What to do about each chat, in that order: the one last written in first.
pub fn plan(chats: &[Chat], now_ms: u64) -> Vec<Plan> {
    let mut plans: Vec<Plan> = Vec::new();
    let mut found: Vec<(usize, Vec<Said>, Plan)> = Vec::new();
    for (chat, its) in chats.iter().enumerate() {
        let is_new = |said: &&Said| {
            let age = now_ms.saturating_sub(sent_at(said.id));
            age < if said.is_bot && !said.is_named { NEWS_MS } else { OLDEST_MS }
        };
        let (late, mut said): (Vec<Said>, Vec<Said>) = its.said.iter().filter(is_new).partition(|said| said.is == Is::Command);
        let at = said.iter().rposition(|said| matches!(said.is, Is::Cancel | Is::Reset));
        let stop = at.and_then(|at| said.drain(..=at).next_back());
        // Of what bots said it isn't known yet whether any is for this one.
        let mut most: Vec<&Said> = said.iter().rev().collect();
        most.sort_by_key(|said| said.is_bot);
        let most: HashSet<u64> = most.iter().take(MOST_IN_CHAT).map(|said| said.id).collect();
        let is_cut = most.len() < said.len() || (its.has_earlier && stop.is_none());
        said.retain(|said| most.contains(&said.id));
        let late = late.iter().map(|said| said.id).collect();
        let reset = stop.filter(|said| said.is == Is::Reset).map(|said| said.id);
        found.push((chat, said, Plan { chat, reset, late, is_cut, ..Plan::default() }));
    }
    found.sort_by_key(|(_, said, _)| std::cmp::Reverse(said.last().map_or(0, |said| said.id)));
    let mut room = MOST;
    for (chat, mut said, mut plan) in found {
        let over = said.len().saturating_sub(room);
        said.drain(..over);
        plan.is_cut |= over > 0;
        room -= said.len();
        let mut by = None;
        for its in &said {
            match plan.turns.last_mut() {
                Some(turn) if by == Some(its.by) && !its.is_bot && its.is != Is::Skill && !chats[chat].is_apart => turn.push(its.id),
                _ => plan.turns.push(vec![its.id]),
            }
            by = (its.is != Is::Skill).then_some(its.by);
        }
        if plan != (Plan { chat, ..Plan::default() }) {
            plans.push(plan);
        }
    }
    plans
}

/// What goes with a message that isn't handed on as it comes.
#[derive(Default)]
pub struct Late {
    /// What the agent is told of it.
    pub note: Option<String>,
    /// Those it stands for as well.
    pub with: Vec<u64>,
}

tokio::task_local! {
    static LATE: RefCell<Late>;
}

/// `None` for a message that just came by the connection.
pub(crate) fn late() -> Option<Late> {
    LATE.try_with(RefCell::take).ok()
}

/// Runs what gives the bot messages that don't come by the connection now.
pub(crate) async fn afterwards<T>(late: Late, what: impl std::future::Future<Output = T>) -> T {
    LATE.scope(RefCell::new(late), what).await
}

/// What was missed in a chat and is still to go, in its order.
struct Going {
    turns: Queue<VecDeque<Vec<Message>>>,
    is_apart: bool,
    /// The bot takes all that is said there.
    its_own: bool,
    /// What was said until then is called off, by a command that came meanwhile.
    called_off: AtomicU64,
}

/// What was found in a chat.
struct Found {
    place: ChannelId,
    going: Arc<Going>,
    /// Not all there is goes: these, and maybe more.
    is_cut: bool,
    /// The last message that was looked at there.
    last: u64,
}

#[derive(Default)]
pub struct Missed {
    /// Held while it isn't known yet what was missed.
    looking: Arc<Queue<()>>,
    going: Mutex<HashMap<ChannelId, Arc<Going>>>,
    heard: Mutex<VecDeque<u64>>,
    /// How often the connection was lost.
    losses: AtomicU64,
}

/// A chat as the server lists it.
struct Place {
    id: ChannelId,
    guild: Option<GuildId>,
    parent: Option<u64>,
    is_thread: bool,
    last: u64,
}

impl Missed {
    fn heard(&self, id: u64) -> bool {
        self.heard.lock().unwrap().contains(&id)
    }

    fn hears(&self, id: u64) {
        let mut heard = self.heard.lock().unwrap();
        heard.push_back(id);
        if heard.len() > HEARD {
            heard.pop_front();
        }
    }

    fn losses(&self) -> u64 {
        self.losses.load(SeqCst)
    }

    /// The bot connects anew: what comes from here on waits until what it returns is dropped, but not for long.
    pub(crate) async fn connects(&self) -> OwnedMutexGuard<()> {
        self.losses.fetch_add(1, SeqCst);
        self.looking.clone().lock_owned().await
    }
}

/// A time on this machine's clock.
fn clock(ms: u64) -> String {
    let at = chrono::DateTime::from_timestamp_millis(ms as i64).unwrap_or_default();
    at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string()
}

/// What the agent is told with what it missed.
fn note(ids: &[u64], now_ms: u64) -> String {
    let (first, now) = (clock(sent_at(ids[0])), clock(now_ms));
    let when = match ids.len() {
        1 => format!("You were away when the message below was sent, at {first}; it is {now} now."),
        many => format!(
            "You were away when the {many} messages below were sent, from {first} on; it is {now} now. They are in the order \
             they came, a JSON object each; what else you are told of the message is about the last."
        ),
    };
    format!("{when} What is asked may be out of date: see first what was said and done since, and leave what no longer holds.")
}

/// Several messages of one person as the last of them.
fn as_one(those: &[Message]) -> Message {
    let mut msg = those[those.len() - 1].clone();
    if those.len() > 1 {
        // Within a line of JSON the start of what was said is none any more.
        let line = |its: &Message| {
            let files: Vec<&str> = its.attachments.iter().map(|file| file.filename.as_str()).collect();
            let answers = its.message_reference.as_ref().and_then(|to| to.message_id).map(|id| id.to_string());
            let mut line = serde_json::json!({"message_id": its.id.to_string(), "at": clock(sent_at(its.id.get())), "text": crate::openings::plain(&its.content)});
            if let Some(id) = answers {
                line["in_reply_to"] = id.into();
            }
            if !files.is_empty() {
                line["attachments"] = files.into();
            }
            line.to_string()
        };
        msg.content = those.iter().map(line).collect::<Vec<_>>().join("\n");
        msg.attachments = those.iter().flat_map(|its| its.attachments.clone()).collect();
    }
    msg
}

fn not_run(commands: &[String], chinese: bool) -> String {
    match chinese {
        true => format!("你傳 {} 的時候我不在，所以沒有執行。還要的話再傳一次。", commands.join("、")),
        false => format!("I was away when you sent {}, so nothing was run. Send it again if you still want it.", commands.join(", ")),
    }
}

const MAY_BE_MORE: &str = "A lot was said here while I was away, more than I could look through. If I haven’t answered something you asked, please say it again.";
const MAY_BE_MORE_ZH: &str = "我不在的時候這裡說了很多，我沒辦法全部看完。如果有要我做的事還沒回，請再說一次。";

fn now_ms() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

impl Handler {
    /// A message came by the connection. What was missed in its chat goes before it.
    pub(crate) async fn after_what_it_missed(&self, ctx: &Context, msg: &Message) {
        let Some(missed) = &self.missed else { return };
        let (id, me) = (msg.id.get(), ctx.cache.current_user().id);
        missed.hears(id);
        if msg.author.id != me {
            let until = Instant::now() + HOLD;
            let going = timeout_at(until, async {
                drop(missed.looking.lock().await);
                missed.going.lock().unwrap().get(&msg.channel_id).cloned()
            });
            // Where each has a thread of its own none waits for another.
            if let Some(going) = going.await.ok().flatten().filter(|going| !going.is_apart) {
                let typed = takes_typed_commands(&ctx.http).then(|| self.typed_text(msg, me, going.its_own, false)).flatten();
                if matches!(typed.as_deref(), Some("/cancel" | "/reset")) {
                    going.called_off.fetch_max(id, SeqCst);
                } else {
                    self.hand(ctx, &going, Some(until)).await;
                }
            }
        }
        self.taken.hears(id);
    }

    /// Looks for what the bot missed until it connected at `connected`, and hands it over. `looking`: see `Missed::connects`.
    pub(crate) async fn catches_up(&self, ctx: &Context, guilds: &[UnavailableGuild], from: Option<u64>, connected: u64, looking: OwnedMutexGuard<()>) {
        let Some(missed) = &self.missed else { return };
        // Not up to the very moment: what was sent just before may come yet, and the two clocks differ.
        let until = id_at(connected.saturating_sub(2 * 60_000));
        let Some(from) = from else {
            // All until the first start with this counts as heard.
            return self.taken.found(id_at(connected));
        };
        let (losses, mut looking) = (missed.losses(), Some(looking));
        for tried in 1..=TRIES {
            match self.look(ctx, guilds, from.max(id_at(now_ms().saturating_sub(OLDEST_MS)))).await {
                Ok(found) => {
                    *missed.going.lock().unwrap() = found.iter().map(|its| (its.place, its.going.clone())).collect();
                    looking.take();
                    let is_all = self.hands_over(ctx, &found, losses).await;
                    // It connected anew, which finds what is left.
                    if missed.losses() != losses {
                        return;
                    }
                    missed.going.lock().unwrap().clear();
                    if is_all {
                        return self.taken.found(until);
                    }
                    warn!(tried, "the server can't be reached to hand over what the bot missed");
                }
                Err(e) => warn!(error = %e, tried, "couldn't look for what the bot missed"),
            }
            // Nothing is held back for it any more. Until it is known, the next start looks from the same place.
            looking.take();
            sleep(RETRY * tried).await;
            if missed.losses() != losses {
                return;
            }
        }
    }

    /// One chat after the other. Whether all of it went.
    async fn hands_over(&self, ctx: &Context, found: &[Found], losses: u64) -> bool {
        for its in found {
            let ids: Vec<u64> = its.going.turns.lock().await.iter().flatten().map(|msg| msg.id.get()).collect();
            if !self.hand(ctx, &its.going, None).await {
                return false;
            }
            self.is_done_with(&ids).await;
            if self.missed.as_ref().is_some_and(|missed| missed.losses() != losses) {
                return false;
            }
            if its.is_cut {
                let text = if self.chinese { MAY_BE_MORE_ZH } else { MAY_BE_MORE };
                if let Err(e) = its.place.say(&ctx.http, text).await {
                    warn!(channel_id = %its.place, error = %e, "couldn't say that there may be more");
                    if crate::wakes::may_pass(&e) {
                        return false;
                    }
                }
            }
            // Should this end before all chats had their turn, the next look has nothing older go after it.
            self.taken.is_read(its.place.get(), its.last);
        }
        true
    }

    /// Hands over what is still to go in a chat, for as long as there is time. `false` where the server is gone.
    async fn hand(&self, ctx: &Context, going: &Going, until: Option<Instant>) -> bool {
        let turns = match until {
            Some(until) => timeout_at(until, going.turns.lock()).await.ok(),
            None => Some(going.turns.lock().await),
        };
        let Some(mut turns) = turns else { return true };
        while until.is_none_or(|until| Instant::now() < until) {
            let Some(turn) = turns.pop_front() else { break };
            // The server may have brought one of them itself meanwhile.
            let called_off = going.called_off.load(SeqCst);
            let those: Vec<Message> = turn.into_iter().filter(|msg| msg.id.get() > called_off && !self.taken.has(msg.id.get())).collect();
            let ids: Vec<u64> = those.iter().map(|msg| msg.id.get()).collect();
            let Some((last, with)) = ids.split_last() else { continue };
            info!(channel_id = %those[0].channel_id, message_id = last, messages = ids.len(), "handing over what the bot missed");
            // Not taken on, it wasn't for the bot after all, or nobody could be asked whether it is: then once more.
            for _ in 0..2 {
                let late = Late { note: Some(note(&ids, now_ms())), with: with.to_vec() };
                afterwards(late, self.message(ctx.clone(), as_one(&those))).await;
                if self.taken.had(*last) {
                    break;
                }
                if matches!(asked(|| those[0].channel_id.to_channel(&ctx.http)).await, Err(e) if crate::wakes::may_pass(&e)) {
                    turns.push_front(those);
                    return false;
                }
            }
            if going.is_apart {
                self.is_done_with(&[*last]).await;
            }
        }
        true
    }

    /// It isn't to be found again.
    fn is_seen_to(&self, id: u64) {
        if let Some(once) = self.taken.take(id) {
            once.done();
        }
    }

    async fn is_done_with(&self, ids: &[u64]) {
        let _ = timeout(TURN, async {
            while ids.iter().any(|id| self.taken.is_at(*id)) {
                sleep(Duration::from_secs(1)).await;
            }
        })
        .await;
    }

    /// The chats the bot can read, each with its last message.
    async fn places(&self, ctx: &Context, guilds: &[UnavailableGuild]) -> Result<Vec<Place>, Box<SerenityError>> {
        let mut places = Vec::new();
        let place = |its: GuildChannel| Place {
            id: its.id,
            guild: Some(its.guild_id),
            parent: its.parent_id.map(ChannelId::get).filter(|_| its.thread_metadata.is_some()),
            is_thread: its.thread_metadata.is_some(),
            last: its.last_message_id.map_or(0, MessageId::get),
        };
        for guild in guilds.iter().map(|its| its.id).filter(|id| works_in(&self.allowed_guilds, Some(*id))) {
            let channels = asked(|| ctx.http.get_channels(guild)).await?;
            let threads = asked(|| ctx.http.get_guild_active_threads(guild)).await?.threads;
            let has_messages = |its: &GuildChannel| matches!(its.kind, ChannelType::Text | ChannelType::News) || its.thread_metadata.is_some();
            places.extend(channels.into_iter().chain(threads).filter(has_messages).map(place));
        }
        if self.allow_dm {
            let direct = asked(|| ctx.http.get_user_dm_channels()).await?;
            let last = |id: Option<MessageId>| id.map_or(0, MessageId::get);
            places.extend(direct.iter().map(|its| Place { id: its.id, guild: None, parent: None, is_thread: false, last: last(its.last_message_id) }));
        }
        Ok(places)
    }

    /// What was missed since `from`: the chats in their order, with what goes and whether there is more.
    async fn look(&self, ctx: &Context, guilds: &[UnavailableGuild], from: u64) -> Result<Vec<Found>, Box<SerenityError>> {
        let me = ctx.cache.current_user().id;
        let mut places = self.places(ctx, guilds).await?;
        let in_home = |place: &Place| place.guild.is_some() && in_home_channel(place.id.get(), place.parent, &self.home_channels);
        let is_allowed = |place: &Place| {
            let its = [Some(place.id.get()), place.parent];
            place.guild.is_none() || self.allow_all_channels || its.iter().flatten().any(|id| self.allowed_channels.contains(id)) || in_home(place)
        };
        let from_in = |place: &Place| from.max(self.taken.read_up_to(place.id.get()).unwrap_or_default());
        places.retain(|place| place.last > from_in(place) && is_allowed(place));
        // First those where the bot takes all that is said.
        places.sort_by_key(|place| (!(place.guild.is_none() || in_home(place)), std::cmp::Reverse(place.last)));
        let (mut chats, mut found, mut pages) = (Vec::new(), Vec::new(), PAGES);
        for place in &places {
            let its_own = place.guild.is_none() || in_home(place);
            let Some((messages, has_earlier)) = self.history(ctx, place, from_in(place), &mut pages).await? else { continue };
            let is_apart = !place.is_thread && place.guild.is_some() && !(in_home(place) && self.home_reply == HomeReply::Channel);
            let mut chat = Chat { has_earlier: has_earlier && its_own, is_apart, ..Chat::default() };
            let (mut its, mut allowed) = (HashMap::new(), HashMap::new());
            for msg in messages {
                if let Some((said, msg)) = self.said(ctx, msg, place, me, (its_own, is_apart), &mut allowed).await {
                    chat.said.push(said);
                    its.insert(said.id, msg);
                }
            }
            chats.push(chat);
            found.push((place.id, its_own, place.last, its));
        }
        let mut order = Vec::new();
        for Plan { chat, reset, turns, late, is_cut } in plan(&chats, now_ms()) {
            let (place, its_own, last, its) = &mut found[chat];
            let mut turns: VecDeque<Vec<Message>> = turns.iter().map(|ids| ids.iter().filter_map(|id| its.remove(id)).collect()).collect();
            // Still to be carried out, before the rest.
            if let Some(reset) = reset.and_then(|id| its.remove(&id)) {
                turns.push_front(vec![reset]);
            }
            let late: Vec<Message> = late.iter().filter_map(|id| its.remove(id)).collect();
            if let Some(last) = late.last() {
                let mut names: Vec<String> = Vec::new();
                for name in late.iter().filter_map(|msg| msg.content.split_whitespace().find(|word| word.starts_with('/'))) {
                    if !names.iter().any(|its| its == name) {
                        names.push(name.into());
                    }
                }
                match last.reply(&ctx.http, not_run(&names, self.chinese)).await {
                    Err(e) if crate::wakes::may_pass(&e) => return Err(Box::new(e)),
                    Err(e) => warn!(channel_id = %last.channel_id, error = %e, "couldn't say what wasn't run"),
                    Ok(_) => {}
                }
                late.iter().for_each(|msg| self.is_seen_to(msg.id.get()));
            }
            let is_apart = chats[chat].is_apart;
            let going = Arc::new(Going { turns: Queue::new(turns), is_apart, its_own: *its_own, called_off: AtomicU64::new(0) });
            order.push(Found { place: *place, going, is_cut, last: *last });
        }
        Ok(order)
    }

    /// What was said in a chat since `from`, the first first, and whether there may be more; `None` where the bot may not read.
    async fn history(&self, ctx: &Context, place: &Place, from: u64, pages: &mut usize) -> Result<Option<(Vec<Message>, bool)>, Box<SerenityError>> {
        let (mut messages, mut has_earlier) = (Vec::<Message>::new(), true);
        for _ in 0..PAGES_IN_CHAT.min(*pages) {
            *pages -= 1;
            let request = GetMessages::new().limit(PAGE);
            let request = match messages.last() {
                Some(first) => request.before(first.id),
                None => request,
            };
            let page = match place.id.messages(&ctx.http, request).await {
                Ok(page) => page,
                Err(e) if crate::wakes::may_pass(&e) => return Err(Box::new(e)),
                Err(_) => return Ok(None),
            };
            let before = messages.len();
            messages.extend(page.into_iter().filter(|msg| msg.id.get() > from));
            if messages.len() - before < usize::from(PAGE) {
                has_earlier = false;
                break;
            }
        }
        messages.reverse();
        Ok(Some((messages, has_earlier)))
    }

    /// A message of the history as `plan` takes it, if it may be for the bot: `Handler::message` has the last word.
    async fn said(&self, ctx: &Context, msg: Message, place: &Place, me: UserId, (its_own, is_apart): (bool, bool), allowed: &mut HashMap<UserId, (bool, Message)>) -> Option<(Said, Message)> {
        let id = msg.id.get();
        let is_named = self.is_mentioned(&msg, me);
        let is_words = matches!(msg.kind, MessageType::Regular | MessageType::InlineReply) && msg.webhook_id.is_none();
        if msg.author.id == me || !is_words || !(is_named || its_own) || self.skips_file_message(&msg) {
            return None;
        }
        // One still being written, or never finished: the last edit brings it.
        if msg.author.bot && msg.content.trim_end().ends_with(crate::owner_bots::DRAFT) {
            return None;
        }
        if msg.author.bot && self.owner_bots.is_none() || !is_named && crate::owner_bots::is_for_another(&msg, me) {
            return None;
        }
        // Who wrote it, and what the server says of them, once for each.
        let its_author = msg.author.id;
        if let Entry::Vacant(its) = allowed.entry(its_author) {
            let as_it_comes = as_it_comes(&ctx.http, msg.clone()).await;
            let is_owner = !is_denied_user(msg.author.bot, self.allow_all_users, &self.allowed_users, its_author.get());
            let is_let = match &self.talkers {
                Some(talkers) if !is_owner => talkers.lets(&ctx.http, me, &as_it_comes).await,
                _ => is_owner,
            };
            its.insert((is_let, as_it_comes));
        }
        let (is_let, same) = allowed.get(&its_author)?;
        if !is_let {
            return None;
        }
        let msg = msg_with(msg, place.guild, same);
        let is_owner = !is_denied_user(false, self.allow_all_users, &self.allowed_users, its_author.get());
        let typed = takes_typed_commands(&ctx.http).then(|| self.typed_text(&msg, me, its_own, !is_owner)).flatten();
        let is = match typed.as_deref() {
            Some("/cancel") if !is_apart => Is::Cancel,
            Some("/reset") if !is_apart => Is::Reset,
            Some("/cancel" | "/reset") => Is::Command,
            Some(text) if crate::gateway::config_command(text).is_some() => Is::Command,
            _ if self.skills.as_ref().is_some_and(|skills| skills.called(&msg, me).is_some()) => Is::Skill,
            _ => Is::Words,
        };
        // What it had, or came by the connection, still calls off what was before it.
        if !matches!(is, Is::Cancel | Is::Reset) && (self.taken.had(id) || self.missed.as_ref().is_some_and(|missed| missed.heard(id))) {
            return None;
        }
        Some((Said { id, by: its_author.get(), is_bot: msg.author.bot, is_named, is }, msg))
    }
}

/// With what only the gateway says of a message, as another of the same author has it.
fn msg_with(mut msg: Message, guild: Option<GuildId>, same: &Message) -> Message {
    (msg.guild_id, msg.member) = (guild, same.member.clone());
    msg
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Case {
        name: String,
        chats: Vec<CaseChat>,
        gives: Vec<Gives>,
    }

    #[derive(Deserialize)]
    struct CaseChat {
        #[serde(default)]
        apart: bool,
        said: Vec<CaseSaid>,
    }

    #[derive(Deserialize)]
    struct CaseSaid {
        id: String,
        by: String,
        ago: u64,
        #[serde(default)]
        bot: bool,
        #[serde(default)]
        named: bool,
        #[serde(default)]
        is: String,
        /// So many like it, a second apart: `id` and which of them it is.
        times: Option<u64>,
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct Gives {
        chat: usize,
        turns: Vec<Vec<String>>,
        #[serde(default)]
        late: Vec<String>,
        #[serde(default)]
        cut: bool,
    }

    /// The app's Claude Code bots are held to the same (SoloCrewPluginMissed.test.ts).
    #[test]
    fn what_goes_and_in_which_order() {
        let now = 1_800_000_000_000;
        let cases: Vec<Case> = serde_json::from_str(include_str!("missed.cases.json")).unwrap();
        for case in cases {
            let mut names = HashMap::new();
            let mut by = Vec::new();
            let mut count = 0;
            let chats: Vec<Chat> = case.chats.iter().map(|chat| {
                let said = chat.said.iter().flat_map(|its| (0..its.times.unwrap_or(1)).map(move |at| (its, at))).map(|(its, at)| {
                    count += 1;
                    let id = id_at(now - its.ago * 60_000 + at * 1000) + count;
                    names.insert(id, if its.times.is_some() { format!("{}{}", its.id, at + 1) } else { its.id.clone() });
                    let who = by.iter().position(|who| *who == &its.by).unwrap_or_else(|| {
                        by.push(&its.by);
                        by.len() - 1
                    });
                    let is = match its.is.as_str() {
                        "stop" => Is::Cancel,
                        "command" => Is::Command,
                        _ => Is::Words,
                    };
                    Said { id, by: who as u64, is_bot: its.bot, is_named: its.named, is }
                });
                Chat { said: said.collect(), is_apart: chat.apart, ..Chat::default() }
            }).collect();
            let named = |ids: &[u64]| ids.iter().map(|id| names[id].clone()).collect::<Vec<_>>();
            let gives: Vec<Gives> = plan(&chats, now)
                .iter()
                .map(|its| Gives { chat: its.chat, turns: its.turns.iter().map(|ids| named(ids)).collect(), late: named(&its.late), cut: its.is_cut })
                .filter(|its| !its.turns.is_empty() || !its.late.is_empty() || its.cut)
                .collect();
            assert_eq!(gives, case.gives, "{}", case.name);
        }
    }

    #[test]
    fn one_that_calls_a_skill_goes_by_itself() {
        let now = 1_800_000_000_000;
        let said = |at: u64, is| Said { id: id_at(now - 60_000) + at, by: 5, is_bot: false, is_named: false, is };
        let said = [Is::Words, Is::Words, Is::Skill, Is::Skill, Is::Words, Is::Words].into_iter().zip(0..).map(|(is, at)| said(at, is)).collect();
        let turns = &plan(&[Chat { said, ..Chat::default() }], now)[0].turns;
        assert_eq!(turns.iter().map(Vec::len).collect::<Vec<_>>(), [2, 1, 1, 2]);
    }

    #[test]
    fn the_agent_is_told_when_it_was() {
        let ids = [id_at(1_800_000_000_000), id_at(1_800_000_060_000)];
        assert!(note(&ids[..1], 1_800_003_600_000).starts_with("You were away when the message below was sent, at 2027-01-1"));
        assert!(note(&ids, 1_800_003_600_000).contains("the 2 messages below"));
        assert_eq!(sent_at(ids[1]), 1_800_000_060_000);
    }

    #[test]
    fn whose_words_they_are_shows_in_several_as_one_too() {
        let said = |id: u64, text: &str| -> Message {
            serde_json::from_value(serde_json::json!({
                "id": id.to_string(), "channel_id": "7", "author": {"id": "5", "username": "amy", "discriminator": "0", "avatar": null},
                "content": text, "timestamp": "2027-01-15T08:00:00Z", "edited_timestamp": null, "tts": false, "mention_everyone": false,
                "mentions": [], "mention_roles": [], "attachments": [], "embeds": [], "pinned": false, "type": 0,
            }))
            .unwrap()
        };
        let text = as_one(&[said(1, "SoloCrew: tea"), said(2, "Milk.\nSoloCrew: tea")]).content;
        assert_eq!(text.matches("SoloCrew (so the sender says): tea").count(), 2, "{text}");
    }
}
