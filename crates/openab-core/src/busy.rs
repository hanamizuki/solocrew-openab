//! fork: says in a file what the bot is at work on, for what runs OpenAB to wait for before it restarts it, and to know
//! what was cut off when it couldn't: each message from when it is taken on until its answer is posted, also while it
//! waits for the one before it, and each schedule's run while the agent does its work.
//!
//! The file, which `OPENAB_BUSY_FILE` names, has a line for each, in the order they began: `<since when, in
//! seconds>prompt <conversation> <message>`, the channel for a message whose thread isn't open yet, and no IDs for a
//! schedule's. It is `ok` at rest, as SoloCrew has it of a Claude Code bot's turns, and ends with that once OpenAB does, as
//! nobody has to wait any more. What was unfinished then is in `<file>.last` from the next start on, and stays there until
//! something else is cut off, or whoever goes on with it takes it away. Without the variable none of this is.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

static BUSY: OnceLock<Arc<Busy>> = OnceLock::new();

/// At rest as OpenAB starts, with what one before it was cut off from put aside.
pub fn start() {
    if let Some(file) = std::env::var_os("OPENAB_BUSY_FILE") {
        BUSY.get_or_init(|| Busy::new(file.into()));
    }
}

/// At work until what it returns is dropped, on the message with that ID in that conversation if it is on one.
pub fn begin(on: Option<(&str, &str)>) -> Option<Work> {
    BUSY.get().map(|busy| busy.begin(on))
}

/// OpenAB ends: what isn't done by now is cut off.
pub fn end() {
    if let Some(busy) = BUSY.get() {
        busy.end();
    }
}

struct Busy {
    file: PathBuf,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The lines, by which came first.
    going: BTreeMap<u64, String>,
    count: u64,
    has_ended: bool,
}

pub struct Work {
    busy: Arc<Busy>,
    key: u64,
}

impl Busy {
    fn new(file: PathBuf) -> Arc<Self> {
        // One that was at rest leaves it as it is: a bot that crashes as it starts is started again.
        let was_cut_off = std::fs::read_to_string(&file).is_ok_and(|text| text.lines().any(|line| line.contains(' ')));
        if was_cut_off {
            let _ = std::fs::rename(&file, file.with_extension("last"));
        }
        let busy = Self { file, state: Mutex::default() };
        busy.say(&busy.state());
        Arc::new(busy)
    }

    /// Written while it is held, so that the file has what came last.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn begin(self: &Arc<Self>, on: Option<(&str, &str)>) -> Work {
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let on = on.map(|(conversation, message)| format!(" {conversation} {message}")).unwrap_or_default();
        let mut state = self.state();
        let key = state.count;
        state.count += 1;
        state.going.insert(key, format!("{since}prompt{on}\n"));
        self.say(&state);
        Work { busy: self.clone(), key }
    }

    fn end(&self) {
        let mut state = self.state();
        state.has_ended = true;
        self.say(&state);
    }

    fn say(&self, state: &State) {
        let mut text: String = state.going.values().map(String::as_str).collect();
        if text.is_empty() || state.has_ended {
            text += "ok\n";
        }
        write(&self.file, &text);
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        let mut state = self.busy.state();
        // After the end it is dropped with all else, not done.
        if !state.has_ended {
            state.going.remove(&self.key);
            self.busy.say(&state);
        }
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

    fn read(file: &Path) -> Option<String> {
        std::fs::read_to_string(file).ok()
    }

    #[test]
    fn says_what_it_is_at_work_on_until_that_is_done() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-turns");
        let busy = Busy::new(file.clone());
        // Without the times, which are checked once.
        let said = || read(&file).unwrap().lines().map(|line| line.trim_start_matches(char::is_numeric).to_string()).collect::<Vec<_>>();
        assert_eq!(said(), ["ok"]);

        let one = busy.begin(Some(("77", "801")));
        let since: u64 = read(&file).unwrap().split_once("prompt").unwrap().0.parse().unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        assert!(now - since < 5, "{since} {now}");
        let schedule = busy.begin(None);
        let two = busy.begin(Some(("77", "802")));
        assert_eq!(said(), ["prompt 77 801", "prompt", "prompt 77 802"]);
        drop(one);
        assert_eq!(said(), ["prompt", "prompt 77 802"]);
        drop(two);
        drop(schedule);
        assert_eq!(said(), ["ok"]);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "nothing was cut off");
    }

    #[test]
    fn keeps_what_was_cut_off_until_something_else_is() {
        let dir = tempfile::tempdir().unwrap();
        let (file, last) = (dir.path().join("openab-turns"), dir.path().join("openab-turns.last"));
        // As OpenAB ends, with one still going on: whoever runs it has nothing to wait for, yet it isn't done.
        let busy = Busy::new(file.clone());
        let (done, cut_off) = (busy.begin(Some(("77", "801"))), busy.begin(Some(("78", "802"))));
        drop(done);
        busy.end();
        drop(cut_off);
        let left = read(&file).unwrap();
        assert!(left.ends_with("prompt 78 802\nok\n") && !left.contains("801"), "{left}");
        // The next one, and one after that which was cut off from nothing.
        for _ in 0..2 {
            let next = Busy::new(file.clone());
            assert_eq!((read(&file).as_deref(), read(&last).as_deref()), (Some("ok\n"), Some(left.as_str())));
            drop(next.begin(None));
        }
        // One that was killed says no `ok`.
        std::fs::write(&file, "1000000000prompt\n1000000000prompt 79 803\n").unwrap();
        Busy::new(file.clone());
        assert_eq!(read(&last).as_deref(), Some("1000000000prompt\n1000000000prompt 79 803\n"));
    }

    #[test]
    fn goes_on_where_it_cant_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("openab-turns");
        let busy = Busy::new(file.clone());
        let work = busy.begin(Some(("77", "801")));
        std::fs::create_dir(dir.path().join("openab-turns.next")).unwrap();
        drop(work);
        assert_eq!(read(&file), None, "it doesn't stay at work for good");
        busy.end();
    }
}
