//! fork: what is said in a chat reaches the agent in the order it was said. Serenity handles messages side by side, so two sent
//! at once would get there in any order, and one with a file after the one sent behind it.

use serenity::gateway::{CollectorCallback, ShardMessenger};
use serenity::model::channel::Message;
use serenity::model::event::Event;
use serenity::model::id::{ChannelId, MessageId, UserId};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{timeout_at, Instant};

/// How long one holds up the next at most, from when it is the first in line and the next could go: a bot's may still be written, a file may be slow.
const ORDER: Duration = Duration::from_secs(10);
/// As long where it has files, which what is said next is often about: a little more than `media::save_attachment` takes.
const WITH_FILES: Duration = Duration::from_secs(70);

/// A chat, and there which bot: each has a line of its own, as its messages take until it has finished them. People share one.
type Key = (ChannelId, Option<UserId>);

fn key(msg: &Message) -> Key {
    (msg.channel_id, msg.author.bot.then_some(msg.author.id))
}

/// One that was said there and is still on its way to the agent.
#[derive(Default)]
struct Waits {
    /// How many are at it: a server may send one again, and an edit brings another bot's again.
    by: usize,
    /// It is for the agent, in that chat.
    is_for_agent: bool,
    is_called_off: bool,
    has_files: bool,
    /// Since when the next one waits for it as the first.
    first_since: Option<Instant>,
    /// It held up the next one long enough, and comes after it now.
    is_passed: bool,
}

#[derive(Default)]
struct All {
    waiting: Mutex<HashMap<Key, BTreeMap<MessageId, Waits>>>,
    moved: Notify,
    /// Which connection says what comes.
    connection: AtomicU64,
}

#[derive(Clone, Default)]
pub struct Lines(Arc<All>);

/// A message on its way: the later ones wait until this is dropped.
pub struct InLine {
    lines: Lines,
    key: Key,
    id: MessageId,
}

impl Lines {
    /// Puts what is said in line as the connection brings it. By the time Serenity runs what handles a message, a later one
    /// may have been handled.
    pub(crate) fn listen(&self, shard: &ShardMessenger) {
        let (all, now) = (Arc::downgrade(&self.0), self.0.connection.fetch_add(1, SeqCst) + 1);
        shard.add_collector(CollectorCallback(Box::new(move |event| {
            let Some(all) = all.upgrade().filter(|all| all.connection.load(SeqCst) == now) else { return false };
            if let Event::MessageCreate(event) = event {
                Lines(all).add(&event.message, 0);
            }
            true
        })));
    }

    fn add(&self, msg: &Message, by: usize) {
        let mut waiting = self.0.waiting.lock().unwrap();
        let its = waiting.entry(key(msg)).or_default().entry(msg.id).or_default();
        its.by += by;
        its.has_files |= !msg.attachments.is_empty();
    }

    /// What was said there before that one doesn't go to the agent. Gives how much of it was for the agent.
    pub(crate) fn call_off(&self, channel: ChannelId, before: MessageId) -> usize {
        let mut waiting = self.0.waiting.lock().unwrap();
        let lines = waiting.iter_mut().filter(|((its, _), _)| *its == channel);
        let those = lines.flat_map(|(_, line)| line.range_mut(..before)).filter(|(_, its)| !its.is_called_off);
        let count = those.map(|(_, its)| {
            its.is_called_off = true;
            usize::from(its.is_for_agent)
        });
        let count = count.sum();
        drop(waiting);
        self.0.moved.notify_waiters();
        crate::busy::drop_before(&channel.to_string(), before.get());
        count
    }

    /// Whether something said there before that one is still on its way to the agent.
    pub(crate) fn has_before(&self, channel: ChannelId, id: MessageId) -> bool {
        let waiting = self.0.waiting.lock().unwrap();
        let mut lines = waiting.iter().filter(|((its, _), _)| *its == channel);
        lines.any(|(_, line)| line.range(..id).any(|(_, its)| its.is_for_agent && !its.is_called_off))
    }

    /// Its place in line, before anything is awaited: whoever has it is to let go of it.
    pub(crate) fn place(&self, msg: &Message) -> InLine {
        self.add(msg, 1);
        InLine { lines: self.clone(), key: key(msg), id: msg.id }
    }
}

impl InLine {
    /// The bot takes it on, in that chat.
    pub(crate) fn is_for_agent(&self) {
        if let Some(its) = self.lines.0.waiting.lock().unwrap().get_mut(&self.key).and_then(|line| line.get_mut(&self.id)) {
            its.is_for_agent = true;
        }
    }

    /// Waits for those said before it. `false` where it was called off by then.
    pub(crate) async fn first(&self) -> bool {
        // All may have waited for what was missed until now: those before it get their time from here on.
        let asked = Instant::now();
        loop {
            let moved = self.lines.0.moved.notified();
            tokio::pin!(moved);
            moved.as_mut().enable();
            let until = {
                let mut waiting = self.lines.0.waiting.lock().unwrap();
                let Some(line) = waiting.get_mut(&self.key) else { return true };
                if let Some(its) = line.get(&self.id).filter(|its| its.is_called_off || its.is_passed) {
                    return !its.is_called_off;
                }
                let Some((_, first)) = line.range_mut(..self.id).find(|(_, its)| !its.is_passed && !its.is_called_off) else { return true };
                let until = (*first.first_since.get_or_insert_with(Instant::now)).max(asked) + if first.has_files { WITH_FILES } else { ORDER };
                if Instant::now() >= until {
                    first.is_passed = true;
                    self.lines.0.moved.notify_waiters();
                    continue;
                }
                until
            };
            let _ = timeout_at(until, moved).await;
        }
    }
}

impl Drop for InLine {
    fn drop(&mut self) {
        let mut waiting = self.lines.0.waiting.lock().unwrap();
        if let Some(line) = waiting.get_mut(&self.key) {
            if let Some(its) = line.get_mut(&self.id) {
                its.by = its.by.saturating_sub(1);
                if its.by == 0 {
                    line.remove(&self.id);
                }
            }
            if line.is_empty() {
                waiting.remove(&self.key);
            }
        }
        drop(waiting);
        self.lines.0.moved.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    fn said(id: u64, bot: bool) -> Message {
        serde_json::from_value(serde_json::json!({
            "id": id.to_string(), "channel_id": "1", "content": "", "timestamp": "2026-01-01T00:00:00Z", "edited_timestamp": null,
            "author": {"id": if bot { "8" } else { "9" }, "username": "x", "discriminator": "0001", "avatar": null, "bot": bot},
            "tts": false, "mention_everyone": false, "mentions": [], "mention_roles": [], "attachments": [], "embeds": [],
            "pinned": false, "type": 0
        }))
        .unwrap()
    }

    fn with_file(id: u64) -> Message {
        let mut msg = said(id, false);
        let file = serde_json::json!([{"id": "5", "filename": "a.pdf", "size": 1, "url": "https://a", "proxy_url": "https://a"}]);
        msg.attachments = serde_json::from_value(file).unwrap();
        msg
    }

    #[tokio::test]
    async fn whoever_is_handled_first_the_one_said_first_goes_first() {
        let lines = Lines::default();
        let (one, two) = (said(1, false), said(2, false));
        // As the connection brings them.
        [&one, &two].into_iter().for_each(|msg| lines.add(msg, 0));
        let second = lines.place(&two);
        assert!(second.first().now_or_never().is_none());
        // A bot's take until it has finished them: people don't wait for those.
        assert!(lines.place(&said(3, true)).first().now_or_never().is_some());
        let first = lines.place(&one);
        // Sent once more meanwhile.
        drop(lines.place(&one));
        drop(lines.place(&two));
        assert!(second.first().now_or_never().is_none());
        assert_eq!(first.first().now_or_never(), Some(true));
        drop(first);
        assert!(second.first().now_or_never().is_some());
        drop(second);
        assert!(lines.0.waiting.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn what_was_said_before_a_reset_is_called_off_wherever_it_is_and_what_comes_after_is_not() {
        let lines = Lines::default();
        let all: Vec<_> = (1..=4).map(|id| lines.place(&said(id, false))).collect();
        // The first is still being read, the second only waits for that. The third is the reset.
        all[1].is_for_agent();
        assert!(all[1].first().now_or_never().is_none() && all[3].first().now_or_never().is_none());
        // What a mention alone, said after it, would be about.
        let has_before = |id| lines.has_before(ChannelId::new(1), MessageId::new(id));
        assert!(has_before(4) && !has_before(2) && !lines.has_before(ChannelId::new(2), MessageId::new(4)));
        assert_eq!(lines.call_off(ChannelId::new(1), MessageId::new(3)), 1);
        assert!(!has_before(4));
        assert_eq!((all[0].first().now_or_never(), all[1].first().now_or_never()), (Some(false), Some(false)));
        let mut all = all.into_iter();
        drop((all.next(), all.next(), all.next()));
        assert_eq!(all.next().unwrap().first().now_or_never(), Some(true));
    }

    #[tokio::test(start_paused = true)]
    async fn one_that_takes_too_long_holds_up_nobody_for_good() {
        let lines = Lines::default();
        let (slow, second, third) = (lines.place(&said(1, false)), lines.place(&said(2, false)), lines.place(&said(3, false)));
        // What was missed took its time, for all of them.
        tokio::time::sleep(ORDER * 3).await;
        let began = Instant::now();
        tokio::join!(
            async {
                second.first().await;
                assert_eq!(began.elapsed(), ORDER);
                drop(second);
            },
            async {
                third.first().await;
                assert_eq!(began.elapsed(), ORDER);
            },
        );
        // It comes after them, unless there was a reset by then.
        assert_eq!(lines.place(&said(1, false)).first().now_or_never(), Some(true));
        lines.call_off(ChannelId::new(1), MessageId::new(4));
        assert_eq!(slow.first().now_or_never(), Some(false));
    }

    #[tokio::test(start_paused = true)]
    async fn one_with_files_is_waited_for_until_they_are_there() {
        for (takes, in_order) in [(60, true), (80, false)] {
            let lines = Lines::default();
            let (file, about_it) = (lines.place(&with_file(1)), lines.place(&said(2, false)));
            let fetched = async {
                tokio::time::sleep(Duration::from_secs(takes)).await;
                drop(file);
                Instant::now()
            };
            let next = async {
                assert!(about_it.first().await);
                Instant::now()
            };
            let (fetched, next) = tokio::join!(fetched, next);
            assert_eq!(next >= fetched, in_order, "{takes} s");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_waits_for_one_that_was_called_off() {
        let lines = Lines::default();
        let (_file, after) = (lines.place(&with_file(1)), lines.place(&said(3, false)));
        lines.call_off(ChannelId::new(1), MessageId::new(2));
        let from = Instant::now();
        assert!(after.first().await && from.elapsed().is_zero());
    }

    #[tokio::test(start_paused = true)]
    async fn those_behind_one_that_takes_too_long_stay_in_order_whoever_asks_first() {
        let (lines, went) = (Lines::default(), Mutex::new(Vec::new()));
        let [_slow, second, third] = [1, 2, 3].map(|id| lines.place(&said(id, false)));
        let goes = |its: InLine, after: u64| {
            let went = &went;
            async move {
                tokio::time::sleep(Duration::from_secs(after)).await;
                its.first().await;
                went.lock().unwrap().push(its.id.get());
            }
        };
        tokio::join!(goes(third, 0), goes(second, 1));
        assert_eq!(*went.lock().unwrap(), [2, 3]);
    }
}
