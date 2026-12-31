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

/// A chat, and there which bot: each has a line of its own, as its messages take until it has finished them. People share one.
type Key = (ChannelId, Option<UserId>);

fn key(msg: &Message) -> Key {
    (msg.channel_id, msg.author.bot.then_some(msg.author.id))
}

/// What was said there and is still on its way to the agent.
struct Line {
    ids: BTreeMap<MessageId, Waits>,
    /// Since when the first of them is that.
    since: Instant,
}

#[derive(Default)]
struct Waits {
    /// How many are at it: a server may send one again, and an edit brings another bot's again.
    by: usize,
    /// It would go to the agent now, were it the first.
    is_ready: bool,
    is_called_off: bool,
}

#[derive(Default)]
struct All {
    waiting: Mutex<HashMap<Key, Line>>,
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
                Lines(all).add(key(&event.message), event.message.id, 0);
            }
            true
        })));
    }

    fn add(&self, key: Key, id: MessageId, by: usize) {
        let mut waiting = self.0.waiting.lock().unwrap();
        let line = waiting.entry(key).or_insert_with(|| Line { ids: BTreeMap::new(), since: Instant::now() });
        if line.ids.keys().next().is_some_and(|first| id < *first) {
            line.since = Instant::now();
        }
        line.ids.entry(id).or_default().by += by;
    }

    /// What was said there before that one doesn't go to the agent. Gives how much of it was ready to.
    pub(crate) fn call_off(&self, channel: ChannelId, before: MessageId) -> usize {
        let mut waiting = self.0.waiting.lock().unwrap();
        let lines = waiting.iter_mut().filter(|((its, _), _)| *its == channel);
        let those = lines.flat_map(|(_, line)| line.ids.range_mut(..before)).filter(|(_, its)| !its.is_called_off);
        let ready = those.map(|(_, its)| {
            its.is_called_off = true;
            usize::from(its.is_ready)
        });
        let ready = ready.sum();
        drop(waiting);
        self.0.moved.notify_waiters();
        ready
    }

    /// Its place in line, before anything is awaited: whoever has it is to let go of it.
    pub(crate) fn place(&self, msg: &Message) -> InLine {
        self.add(key(msg), msg.id, 1);
        InLine { lines: self.clone(), key: key(msg), id: msg.id }
    }
}

impl InLine {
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
                let first = line.ids.keys().next().copied();
                // Not among them: it held up the next one long enough, and comes after it now.
                let Some(its) = line.ids.get_mut(&self.id) else { return true };
                if its.is_called_off || first == Some(self.id) {
                    return !its.is_called_off;
                }
                its.is_ready = true;
                let until = line.since.max(asked) + ORDER;
                if Instant::now() >= until {
                    line.ids.pop_first();
                    line.since = Instant::now();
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
            let is_first = line.ids.keys().next() == Some(&self.id);
            if let Some(its) = line.ids.get_mut(&self.id) {
                its.by -= 1;
                if its.by == 0 {
                    line.ids.remove(&self.id);
                    if is_first {
                        line.since = Instant::now();
                    }
                }
            }
            if line.ids.is_empty() {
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

    #[tokio::test]
    async fn whoever_is_handled_first_the_one_said_first_goes_first() {
        let lines = Lines::default();
        let (one, two) = (said(1, false), said(2, false));
        // As the connection brings them.
        [&one, &two].into_iter().for_each(|msg| lines.add(key(msg), msg.id, 0));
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
        assert!(all[1].first().now_or_never().is_none() && all[3].first().now_or_never().is_none());
        // The first is still being read, the second only waits for that. The third is the reset.
        assert_eq!(lines.call_off(ChannelId::new(1), MessageId::new(3)), 1);
        assert_eq!((all[0].first().now_or_never(), all[1].first().now_or_never()), (Some(false), Some(false)));
        let mut all = all.into_iter();
        drop((all.next(), all.next(), all.next()));
        assert_eq!(all.next().unwrap().first().now_or_never(), Some(true));
    }

    #[tokio::test(start_paused = true)]
    async fn one_that_takes_too_long_holds_up_nobody_for_good() {
        let lines = Lines::default();
        let (_slow, second, third) = (lines.place(&said(1, false)), lines.place(&said(2, false)), lines.place(&said(3, false)));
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
    }
}
