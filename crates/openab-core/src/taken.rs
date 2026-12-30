//! fork: which messages the bot took on, so that it does none twice. A server may send one again, as it can't be sure that
//! the bot got it, an edit of another bot's brings it again, and so does looking for what the bot missed (`crate::missed`).
//!
//! One counts from when it is taken on. It doesn't any more where the bot couldn't answer it, as while all its
//! conversations were at work: that is when it is sent again for a reason. The bot said so then, so that one isn't looked
//! for either.
//!
//! With a file (`[discord] missed`) this outlasts OpenAB, and so does up to where the bot heard all there was.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// The last ones that count: a server sends one again within minutes, or as the bot connects.
const KEPT: usize = 500;
/// How long after a message those sent before it may still come.
const SETTLED: Duration = Duration::from_secs(2 * 60);

#[derive(Default)]
pub struct Taken {
    file: Option<PathBuf>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    all: VecDeque<Entry>,
    /// The bot heard all there was up to this one. `None` before there is a record.
    up_to: Option<u64>,
    /// The next one for that, and since when.
    next: Option<(u64, Instant)>,
    /// The same of single chats, further than that.
    read: HashMap<u64, u64>,
    /// Nothing was missed that isn't found yet: else `up_to` stays.
    is_known: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum How {
    At,
    Done,
    /// Called off, or OpenAB is ending: what goes on with it as it starts again may take it.
    Dropped,
    /// The bot couldn't answer it, or was ended as it was at it.
    Not,
}

struct Entry {
    message: u64,
    /// The last of those the agent has with it as one, which stands for all of them.
    with: u64,
    how: How,
}

/// A message the bot took on. Dropped before it is on its way to the agent, the message may be taken on again.
pub struct Once {
    taken: Arc<Taken>,
    message: u64,
    /// What becomes of it when this is dropped: `None` is as if it had never been taken on.
    leaves: Option<How>,
}

impl Taken {
    pub fn kept_in(file: PathBuf) -> Self {
        let mut state = State::default();
        let text = std::fs::read_to_string(&file).unwrap_or_default();
        if let Ok((up_to, read, all)) = serde_json::from_str::<(u64, HashMap<u64, u64>, Vec<(u64, u64, bool)>)>(&text) {
            (state.up_to, state.read) = (Some(up_to), read);
            let entry = |(message, with, is_done)| Entry { message, with, how: if is_done { How::Done } else { How::Not } };
            state.all = all.into_iter().map(entry).collect();
        }
        Self { file: Some(file), state: Mutex::new(state) }
    }

    /// `None` for one that is taken already.
    pub fn take(self: &Arc<Self>, message: u64) -> Option<Once> {
        self.take_with(message, message)
    }

    /// The same of one the agent gets as one with others, of which `with` is the last.
    pub fn take_with(self: &Arc<Self>, message: u64, with: u64) -> Option<Once> {
        let mut state = self.state();
        if state.has(message) {
            return None;
        }
        state.all.retain(|its| its.message != message);
        state.all.push_back(Entry { message, with, how: How::At });
        if state.all.len() > KEPT {
            state.all.pop_front();
        }
        self.keep(&state);
        Some(Once { taken: self.clone(), message, leaves: None })
    }

    pub fn has(&self, message: u64) -> bool {
        self.state().has(message)
    }

    /// Whether the bot is at it now.
    pub fn is_at(&self, message: u64) -> bool {
        self.state().all.iter().any(|its| its.message == message && its.how == How::At)
    }

    /// Whether it was ever taken on, whatever became of it.
    pub fn had(&self, message: u64) -> bool {
        self.state().all.iter().any(|its| its.message == message)
    }

    /// The agent never got `with`, nor what was to go as one with it, if there was any: all of that is to be found again.
    pub fn never_went(&self, with: u64) -> bool {
        let mut state = self.state();
        let those: Vec<u64> = state.all.iter().filter(|its| its.with == with).map(|its| its.message).collect();
        if those.len() < 2 {
            return false;
        }
        let first = those.iter().min().copied().unwrap_or_default();
        state.up_to = state.up_to.min(Some(first - 1));
        state.read.retain(|_, up_to| *up_to < first);
        state.all.retain(|its| !those.contains(&its.message));
        self.keep(&state);
        true
    }

    /// A message came by the connection, for the bot or not.
    pub fn hears(&self, message: u64) {
        let mut state = self.state();
        let next = state.next.filter(|(_, since)| since.elapsed() < SETTLED);
        if !state.is_known || next.is_some() {
            return;
        }
        if let Some((settled, _)) = state.next.replace((message, Instant::now())) {
            state.up_to = state.up_to.max(Some(settled));
            self.keep(&state);
        }
    }

    /// The connection was lost, and with it what was said meanwhile: where to look for that from.
    pub fn lost(&self) -> Option<u64> {
        let mut state = self.state();
        (state.is_known, state.next) = (false, None);
        state.up_to
    }

    /// All there was up to that one was found.
    pub fn found(&self, up_to: u64) {
        let mut state = self.state();
        (state.is_known, state.up_to) = (true, state.up_to.max(Some(up_to)));
        let from = state.up_to.unwrap_or_default();
        state.read.retain(|_, its| *its > from);
        self.keep(&state);
    }

    /// All there was in a chat up to that one was handed over, or is said to be too much.
    pub fn is_read(&self, chat: u64, up_to: u64) {
        let mut state = self.state();
        state.read.insert(chat, up_to);
        self.keep(&state);
    }

    pub fn read_up_to(&self, chat: u64) -> Option<u64> {
        self.state().read.get(&chat).copied()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Written while it is held, so that the file has what came last.
    fn keep(&self, state: &State) {
        let (Some(file), Some(up_to)) = (&self.file, state.up_to) else { return };
        let all: Vec<_> = state.all.iter().map(|its| (its.message, its.with, its.how == How::Done)).collect();
        let next = file.with_extension("next");
        let text = serde_json::to_string(&(up_to, &state.read, all)).unwrap_or_default();
        if let Err(e) = std::fs::write(&next, text).and_then(|()| std::fs::rename(&next, file)) {
            tracing::warn!(file = %file.display(), error = %e, "couldn't keep which messages the bot took on");
        }
    }
}

impl State {
    fn has(&self, message: u64) -> bool {
        self.all.iter().any(|its| its.message == message && its.how != How::Not)
    }
}

impl Once {
    /// It was seen to: it stays taken.
    pub fn done(mut self) {
        self.leaves = Some(How::Done);
    }

    /// From here on it stays taken, also where it is dropped, as by `/reset`: the agent may have done some of it.
    pub fn is_on_its_way(&mut self) {
        self.leaves = Some(How::Dropped);
    }

    /// The bot couldn't answer it: it may be taken on again.
    pub fn free(mut self) {
        self.leaves = Some(How::Not);
    }
}

impl Drop for Once {
    fn drop(&mut self) {
        let mut state = self.taken.state();
        match self.leaves {
            None => state.all.retain(|its| its.message != self.message),
            Some(how) => state.all.iter_mut().filter(|its| its.message == self.message).for_each(|its| its.how = how),
        }
        self.taken.keep(&state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_is_taken_once_unless_it_couldnt_be_answered() {
        let taken = Arc::new(Taken::default());
        let one = taken.take(1).unwrap();
        assert!(taken.take(1).is_none(), "while the bot is at it");
        let two = taken.take(2).unwrap();
        one.done();
        assert!(taken.take(1).is_none() && taken.has(1), "once it is done");
        drop(two);
        assert!(!taken.had(2), "nothing was done with it");
        taken.take(2).unwrap().free();
        assert!(!taken.has(2) && taken.had(2) && taken.take(2).is_some(), "it couldn't be answered");
    }

    #[test]
    fn only_the_last_ones_are_kept() {
        let taken = Arc::new(Taken::default());
        for message in 1..=KEPT as u64 + 1 {
            taken.take(message).unwrap().done();
        }
        assert!(!taken.has(1) && taken.has(2));
    }

    #[test]
    fn it_outlasts_openab() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-missed.json");
        let start = || Arc::new(Taken::kept_in(file.clone()));
        let first = start();
        assert_eq!(first.lost(), None, "nothing is looked for the first time");
        first.found(100);
        first.take(101).unwrap().done();
        let mut cut = first.take(150).unwrap();
        cut.is_on_its_way();
        drop(cut);
        assert!(first.has(150), "a server sending it again doesn't bring it back");
        // Killed as it was at these, which it had as one.
        std::mem::forget([first.take_with(102, 103).unwrap(), first.take(103).unwrap()]);

        let again = start();
        assert_eq!(again.lost(), Some(100));
        assert!(again.take(101).is_none(), "it was done");
        assert!(again.had(150) && again.take(150).is_some(), "it is gone on with");
        assert!(again.had(102) && again.had(103), "it isn't looked for: what was cut off is gone on with");
        assert!(!again.never_went(101) && again.had(101), "one alone is found by what was cut off");
        again.is_read(7, 300);
        again.found(200);
        assert_eq!(start().read_up_to(7), Some(300));
        assert!(again.never_went(103) && !again.had(102) && !again.had(103));
        assert_eq!((start().lost(), start().read_up_to(7)), (Some(101), None), "the agent never got them");
    }

    #[test]
    fn what_comes_counts_as_heard_only_once_nothing_is_missed() {
        let taken = Taken::default();
        taken.hears(50);
        assert_eq!(taken.lost(), None);
        taken.found(40);
        taken.hears(50);
        assert_eq!(taken.lost(), Some(40), "one sent before it may still come");
        taken.found(40);
        taken.hears(50);
        taken.state().next = Some((50, Instant::now().checked_sub(SETTLED).unwrap()));
        taken.hears(60);
        assert_eq!(taken.lost(), Some(50));
    }
}
