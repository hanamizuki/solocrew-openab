//! fork: how many conversations are at work at once (`[pool] max_sessions`). One takes a place before its session is made
//! ready and has it until its turn is over: the next waits for one, the first first, rather than being refused. The session of
//! one that has a place isn't suspended to make room for another, also not before its turn begins.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

struct Taken {
    _permit: OwnedSemaphorePermit,
    /// Several turns of one conversation wait for each other in the one place it has.
    by: usize,
    id: u64,
    /// The agent has it: what stops it from then on is the agent's to do.
    has_begun: bool,
    is_called_off: bool,
}

struct All {
    free: Arc<Semaphore>,
    taken: Mutex<(HashMap<String, Taken>, u64)>,
    /// Whose turn waits for one. Without its sender it is called off.
    waiting: Mutex<Vec<(String, oneshot::Sender<()>)>>,
}

#[derive(Clone)]
pub struct Places(Arc<All>);

/// A conversation's place, until it is dropped.
pub struct Place {
    all: Places,
    key: String,
    id: u64,
}

impl Places {
    pub fn new(most: usize) -> Self {
        Self(Arc::new(All { free: Arc::new(Semaphore::new(most.max(1))), taken: Mutex::default(), waiting: Mutex::default() }))
    }

    /// The one the conversation has already, or else the one `permit` is for.
    fn sit(&self, key: &str, permit: Option<OwnedSemaphorePermit>) -> Option<Place> {
        let (taken, last) = &mut *self.0.taken.lock().unwrap();
        if let Some(its) = taken.get_mut(key) {
            its.by += 1;
            return Some(Place { all: self.clone(), key: key.into(), id: its.id });
        }
        *last += 1;
        taken.insert(key.into(), Taken { _permit: permit?, by: 1, id: *last, has_begun: false, is_called_off: false });
        Some(Place { all: self.clone(), key: key.into(), id: *last })
    }

    /// `None` where it was called off while it waited.
    pub async fn take(&self, key: &str) -> Option<Place> {
        if let Some(place) = self.sit(key, None) {
            return Some(place);
        }
        let (waits, called_off) = oneshot::channel();
        {
            let mut waiting = self.0.waiting.lock().unwrap();
            waiting.retain(|(_, its)| !its.is_closed());
            waiting.push((key.into(), waits));
        }
        let permit = tokio::select! {
            biased;
            _ = called_off => return None,
            permit = self.0.free.clone().acquire_owned() => permit.expect("never closed"),
        };
        self.sit(key, Some(permit))
    }

    /// Whether that conversation has a turn that hasn't begun: one that waits for a place, or whose session is made ready.
    pub fn is_pending(&self, key: &str) -> bool {
        self.0.waiting.lock().unwrap().iter().any(|(whose, its)| whose == key && !its.is_closed())
            || self.0.taken.lock().unwrap().0.get(key).is_some_and(|its| !its.has_begun && !its.is_called_off)
    }

    /// None of those begins any more. Whether there was one.
    pub fn call_off(&self, key: &str) -> bool {
        let is_pending = self.is_pending(key);
        self.0.waiting.lock().unwrap().retain(|(whose, _)| whose != key);
        if let Some(its) = self.0.taken.lock().unwrap().0.get_mut(key) {
            its.is_called_off |= !its.has_begun;
        }
        is_pending
    }

    /// How many conversations `counts` have a place or wait for one.
    pub fn count(&self, counts: impl Fn(&str) -> bool) -> usize {
        let waiting = self.0.waiting.lock().unwrap();
        let taken = self.0.taken.lock().unwrap();
        let waiting = waiting.iter().filter(|(_, its)| !its.is_closed()).map(|(key, _)| key);
        waiting.chain(taken.0.keys()).filter(|key| counts(key)).collect::<std::collections::HashSet<_>>().len()
    }

    /// One that is free now, before which nobody waits.
    pub fn try_take(&self, key: &str) -> Option<Place> {
        self.sit(key, None).or_else(|| self.sit(key, self.0.free.clone().try_acquire_owned().ok()))
    }

    pub fn has(&self, key: &str) -> bool {
        self.0.taken.lock().unwrap().0.contains_key(key)
    }

    /// Its turn hangs and never ends: others don't wait for it.
    pub fn forget(&self, key: &str) {
        self.0.taken.lock().unwrap().0.remove(key);
    }
}

impl Place {
    /// Its session is ready. `false` where it was called off by now.
    pub fn begins(&self) -> bool {
        let taken = &mut self.all.0.taken.lock().unwrap().0;
        let Some(its) = taken.get_mut(&self.key).filter(|its| its.id == self.id) else { return true };
        its.has_begun |= !its.is_called_off;
        !its.is_called_off
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let taken = &mut self.all.0.taken.lock().unwrap().0;
        let Some(its) = taken.get_mut(&self.key).filter(|its| its.id == self.id) else { return };
        its.by -= 1;
        if its.by == 0 {
            taken.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;

    #[test]
    fn who_comes_when_all_are_taken_waits_and_the_first_goes_first() {
        let places = Places::new(2);
        let (a, _b) = (places.try_take("a").unwrap(), places.try_take("b").unwrap());
        let (mut c, mut d) = (Box::pin(places.take("c")), Box::pin(places.take("d")));
        assert!((&mut c).now_or_never().is_none() && (&mut d).now_or_never().is_none());
        assert!(places.try_take("e").is_none());
        drop(a);
        // Whoever asks then doesn't get in before those who wait.
        assert!(places.try_take("e").is_none() && (&mut d).now_or_never().is_none());
        let _c = (&mut c).now_or_never().unwrap().unwrap();
        assert!(places.has("c") && !places.has("a"));
    }

    #[test]
    fn one_that_no_longer_waits_leaves_its_turn_to_the_next() {
        let places = Places::new(1);
        let a = places.try_take("a").unwrap();
        let (mut b, mut c) = (Box::pin(places.take("b")), Box::pin(places.take("c")));
        assert!((&mut b).now_or_never().is_none() && (&mut c).now_or_never().is_none());
        drop(b);
        drop(a);
        assert!((&mut c).now_or_never().is_some());
    }

    #[test]
    fn one_that_is_called_off_gets_no_place() {
        let places = Places::new(1);
        let a = places.try_take("a").unwrap();
        assert!(a.begins() && !places.call_off("a") && !places.call_off("b"));
        let mut b = Box::pin(places.take("b"));
        assert!((&mut b).now_or_never().is_none());
        assert_eq!(places.count(|key| key != "a"), 1);
        assert!(places.call_off("b") && !places.call_off("b"));
        drop(a);
        assert!((&mut b).now_or_never().unwrap().is_none());
        // Nor does one begin whose session was still made ready. The next one there does.
        let c = places.try_take("c").unwrap();
        assert!(places.call_off("c") && !c.begins());
        drop(c);
        assert!(places.try_take("c").unwrap().begins());
    }

    #[test]
    fn a_conversation_has_one_place_until_its_last_turn_is_over() {
        let places = Places::new(1);
        let (one, two) = (places.try_take("a").unwrap(), places.try_take("a").unwrap());
        drop(one);
        assert!(places.try_take("b").is_none());
        drop(two);
        assert!(places.try_take("b").is_some());
    }

    #[test]
    fn a_turn_that_hangs_keeps_nobody_waiting_and_its_end_takes_nothing_from_the_next() {
        let places = Places::new(1);
        let hangs = places.try_take("a").unwrap();
        places.forget("a");
        let _next = places.try_take("a").unwrap();
        drop(hangs);
        assert!(places.has("a") && places.try_take("b").is_none());
    }
}
