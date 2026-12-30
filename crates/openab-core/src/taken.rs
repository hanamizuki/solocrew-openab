//! fork: which messages the bot took on, so that it does none twice. A server may send one again, as it can't be sure that
//! the bot got it, and an edit of another bot's brings it again.
//!
//! One counts from when it is taken on. It doesn't any more where the bot couldn't answer it, as while all its
//! conversations were at work: that is when it is sent again for a reason.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

/// The last ones that count: a server sends one again within minutes, or as the bot connects.
const KEPT: usize = 500;

#[derive(Default)]
pub struct Taken(Mutex<VecDeque<u64>>);

/// A message the bot took on. Dropped before it is on its way to the agent, the message may be taken on again.
pub struct Once {
    taken: Arc<Taken>,
    message: u64,
    stays: bool,
}

impl Taken {
    /// `None` for one that is taken already.
    pub fn take(self: &Arc<Self>, message: u64) -> Option<Once> {
        let mut all = self.all();
        if all.contains(&message) {
            return None;
        }
        all.push_back(message);
        if all.len() > KEPT {
            all.pop_front();
        }
        Some(Once { taken: self.clone(), message, stays: false })
    }

    pub fn has(&self, message: u64) -> bool {
        self.all().contains(&message)
    }

    fn all(&self) -> MutexGuard<'_, VecDeque<u64>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Once {
    /// It was seen to: it stays taken.
    pub fn done(mut self) {
        self.stays = true;
    }

    /// From here on it stays taken, also where it is dropped, as by `/reset`: the agent may have done some of it.
    pub fn is_on_its_way(&mut self) {
        self.stays = true;
    }

    /// The bot couldn't answer it: it may be taken on again.
    pub fn free(mut self) {
        self.stays = false;
    }
}

impl Drop for Once {
    fn drop(&mut self) {
        if !self.stays {
            self.taken.all().retain(|its| *its != self.message);
        }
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
        assert!(!taken.has(2) && taken.take(2).is_some(), "it couldn't be answered");
    }

    #[test]
    fn only_the_last_ones_are_kept() {
        let taken = Arc::new(Taken::default());
        for message in 1..=KEPT as u64 + 1 {
            taken.take(message).unwrap().done();
        }
        assert!(!taken.has(1) && taken.has(2));
    }
}
