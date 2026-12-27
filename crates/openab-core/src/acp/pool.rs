use crate::acp::connection::{verify_config_option_applied, AcpConnection, SessionActivity};
use crate::acp::protocol::ConfigOption;
use crate::config::AgentConfig;
use anyhow::{anyhow, Result};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tokio::time::Instant;
use tracing::{info, warn};

/// Error substrings produced by `AcpConnection::send_request` that indicate a
/// transient failure worth preserving the session ID for retry, as opposed to
/// a permanent agent-side rejection.
const TRANSIENT_LOAD_ERRORS: &[&str] = &["timeout waiting for", "channel closed"];

/// Broker-side session credential hook (Facade mode). Implemented by the root
/// (closing over the facade's `SessionTokens` registry — core stays free of
/// the openab-mcp dependency); the pool calls it at session spawn/evict.
pub trait SessionTokenRegistrar: Send + Sync {
    /// Mint a fresh token for `channel_id`; returns the value the pool injects as
    /// `OPENAB_SESSION_TOKEN` in the agent's environment.
    ///
    /// Does **not** replace a token the channel already has — tokens for a channel coexist, so a
    /// respawned or racing session gets its own credential without invalidating one a running
    /// agent is still presenting.
    fn mint(&self, channel_id: &str) -> String;
    /// Revoke one specific token (the session that held it was evicted).
    ///
    /// Deliberately keyed by token, not by channel. Because tokens coexist and session lifetimes
    /// overlap, a replaced session's teardown runs *after* its successor has already minted its
    /// own token for the same channel. Revoking by channel would take the successor's live
    /// credential with it and silently cut the new agent off from the facade; revoking this exact
    /// token is a no-op by then instead (review R1).
    fn revoke(&self, token: &str);
}

/// fork: the MCP server OpenAB has on this machine for its own conversations, which each know it by a key of their own.
pub struct Tools {
    /// `http://127.0.0.1:<port>/mcp`
    pub url: String,
    pub keys: Arc<dyn SessionTokenRegistrar>,
}

impl Tools {
    /// As ACP's `mcpServers` has it.
    fn for_conversation(&self, key: &str) -> serde_json::Value {
        let headers = [serde_json::json!({"name": "Authorization", "value": format!("Bearer {key}")})];
        serde_json::json!({"type": "http", "name": "solocrew", "url": self.url, "headers": headers})
    }
}

/// fork: a conversation's key to [`Tools`], taken back as this goes: with its entry in [`PoolState`], or when the
/// conversation never began. Not the connection's to have, as the turn of a hung one holds on to that.
struct ToolsKey {
    key: String,
    keys: Arc<dyn SessionTokenRegistrar>,
}

impl Drop for ToolsKey {
    fn drop(&mut self) {
        self.keys.revoke(&self.key);
    }
}

/// fork: the channel, thread or direct message a conversation is in, by its key.
fn channel_of(thread_id: &str) -> Option<&str> {
    let id = thread_id.strip_prefix("discord:")?;
    (!id.is_empty() && id.bytes().all(|b| b.is_ascii_digit())).then_some(id)
}

/// Combined state protected by a single lock to prevent deadlocks.
/// Lock ordering: never await a per-connection mutex while holding `state`.
struct PoolState {
    /// Active connections: thread_key → AcpConnection handle.
    active: HashMap<String, Arc<Mutex<AcpConnection>>>,
    /// Lock-free cancel handles: thread_key → (stdin, session_id).
    /// Stored separately so cancel can work without locking the connection.
    cancel_handles: HashMap<String, CancelHandle>,
    /// Lock-free facade tokens: thread_key → the exact `OPENAB_SESSION_TOKEN` minted for the
    /// connection currently under that key. Stored here, not just inside the connection, so hung
    /// eviction can revoke the exact token **synchronously** — the `AcpConnection` DropGuard that
    /// normally revokes it cannot fire while a hung streaming task still holds an Arc of the
    /// connection, and `AcpTunnelSource` authorizes by channel alone, so an un-revoked predecessor
    /// token would keep reaching whatever tunnel a successor registers for that channel (F3).
    #[cfg(feature = "acp-mcp")]
    facade_tokens: HashMap<String, String>,
    /// Lock-free activity handles for hung-session detection without the connection mutex.
    activity: HashMap<String, Arc<SessionActivity>>,
    /// Child process-group ids, captured at insert time so hung eviction can
    /// kill the agent process without ever locking the connection.
    pgids: HashMap<String, i32>,
    /// fork: thread_key → the key to OpenAB's own tools its connection was given.
    tools_keys: HashMap<String, ToolsKey>,
    /// Suspended sessions: thread_key → ACP sessionId.
    /// Used at runtime to decide which thread can be resumed via `session/load`
    /// because it no longer has a live in-memory connection.
    suspended: HashMap<String, String>,
    /// Persisted resumable sessions: thread_key → ACP sessionId.
    /// Includes both suspended sessions and active sessions so a process restart
    /// can recover any live thread via `session/load`.
    persisted: HashMap<String, String>,
    /// Serializes create/resume work per thread so rapid same-thread requests
    /// cannot race each other into duplicate `session/load` attempts.
    creating: HashMap<String, Arc<Mutex<()>>>,
    /// Per-thread `[[ws:...]]` workspace: thread_key → canonical workspace path.
    /// It belongs to the thread, not to one ACP session: it survives suspend/resume and hung or
    /// idle eviction (ADR control-directives §3.1), and outranks a new `[[ws:...]]` in
    /// `get_or_create`. Only [`SessionPool::reset_session`] (`/reset`) forgets it.
    session_workdirs: HashMap<String, String>,
}

pub struct SessionPool {
    state: RwLock<PoolState>,
    config: AgentConfig,
    max_sessions: usize,
    /// Force-evict sessions stuck in-flight longer than this threshold
    /// (`prompt_hard_timeout_secs + hung_grace_secs`, wired in main.rs).
    hung_threshold_secs: u64,
    mapping_path: PathBuf,
    meta_path: PathBuf,
    default_config_options: HashMap<String, String>,
    /// Fail session creation when a default config option is not applied.
    strict_default_config_options: bool,
    /// fork: `[pool] session_options`.
    session_options: BTreeMap<String, String>,
    /// fork: tools of OpenAB's own, and whether the agent has said that it takes no such server.
    tools: Option<Tools>,
    takes_no_tools: std::sync::atomic::AtomicBool,
    #[cfg(feature = "acp-mcp")]
    session_registrar: Option<Arc<dyn crate::acp_mcp::SessionTokenRegistrar>>,
    #[cfg(feature = "acp-mcp")]
    facade_url: Option<String>,
}

type CancelHandle = (Arc<tokio::sync::Mutex<tokio::process::ChildStdin>>, String);
type ActiveSnapshot = Vec<(String, Arc<Mutex<AcpConnection>>)>;
type EvictionCandidate = (String, Instant, Option<String>);

fn remove_if_same_handle<T>(
    map: &mut HashMap<String, Arc<Mutex<T>>>,
    key: &str,
    expected: &Arc<Mutex<T>>,
) -> Option<Arc<Mutex<T>>> {
    let should_remove = map
        .get(key)
        .is_some_and(|current| Arc::ptr_eq(current, expected));
    if should_remove {
        map.remove(key)
    } else {
        None
    }
}

fn get_or_insert_gate(map: &mut HashMap<String, Arc<Mutex<()>>>, key: &str) -> Arc<Mutex<()>> {
    map.entry(key.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

/// fork: what the conversation of a schedule's run (`[discord] wakes`) goes by, before its ID, until it has a thread.
pub(crate) const WAKE_KEY: &str = "discord:wake-";

/// Returns true when a session should be treated as stale during idle cleanup.
fn classify_idle(last_active: Instant, alive: bool, cutoff: Instant) -> bool {
    last_active < cutoff || !alive
}

/// Returns true when a locked, in-flight session has exceeded the hung threshold.
fn classify_hung(
    in_flight: bool,
    last_active_age: std::time::Duration,
    threshold: std::time::Duration,
) -> bool {
    in_flight && last_active_age > threshold
}

/// Emit the force-evict warning with **both** ids redacted.
///
/// `key` is a pool key `<platform>:<channel_id>` (`acp_<uuid>`) and `session_id` is `sess_<uuid>`;
/// either resumes the session, so both are credentials. Extracted from the loop in `cleanup_idle`
/// so the redaction can be exercised by a test for real — R1 redacted the sites it enumerated and
/// this force-evict site was outside that list, logging both ids raw.
fn warn_force_evicting_hung(key: &str, session_id: Option<&str>, age_secs: u64, threshold_secs: u64) {
    warn!(
        thread_id = %crate::redact::redact_session_ids(key),
        session_id = %session_id.map(crate::redact::redact_session_ids).unwrap_or_default(),
        age_secs,
        threshold_secs,
        "force-evicting hung session"
    );
}

/// Returns true when `candidate_last_active` is a better eviction target than `current_oldest`.
fn better_candidate(current_oldest: Option<Instant>, candidate_last_active: Instant) -> bool {
    match current_oldest {
        Some(oldest) => candidate_last_active < oldest,
        None => true,
    }
}

/// Prepare facade browser capabilities for one session: write the agent's facade MCP entry, and
/// mint its session token **only if that write succeeded**.
///
/// The token is useless without the config. The file carries
/// `Authorization: Bearer ${OPENAB_SESSION_TOKEN}`, and it is the artifact the OPERATOR wires in
/// — since D-15 openab writes only `.openab/mcp-facade.json`, which no agent reads on its own, so
/// the import or `--mcp-config` flag is what actually points the agent at the facade. The ordering
/// still holds for a narrower reason: if openab cannot even author that file, the session has no
/// path to the facade it could be wired to, and minting regardless would register a live
/// credential for a session that cannot use it and leave it valid until eviction, while the
/// failure showed up only as a warning. Returning `None` keeps the session running without
/// browser capabilities, which is the honest description of what actually happened.
#[cfg(feature = "acp-mcp")]
async fn setup_facade_session(
    workdir: &str,
    facade_url: &str,
    channel_id: &str,
    registrar: &Arc<dyn crate::acp_mcp::SessionTokenRegistrar>,
) -> Option<String> {
    match crate::acp_mcp::write_facade_mcp_config(workdir, facade_url).await {
        Ok(()) => Some(registrar.mint(channel_id)),
        Err(e) => {
            tracing::error!(
                workdir, error = %e,
                "facade mcp config write failed — starting this session WITHOUT browser \
                 capabilities and not minting a session token that could never be presented"
            );
            None
        }
    }
}

/// Remove every non-`active` pool entry for `key`, except its creating gate and its workspace.
///
/// The single implementation for hung eviction, [`SessionPool::discard_session`] and (through
/// [`purge_for_reset`]) [`SessionPool::reset_session`]; the latter two remove `active` themselves.
/// It used to be a second copy of the same list, which is how reset and eviction could drift — and
/// the lines most likely to be lost from a copy are the ones below, because they say *not* to
/// remove something.
///
/// Hung eviction must NOT leave the session resumable: the old streaming task still holds an Arc
/// clone of the connection, so the agent process may be alive and mid-turn. If the session id
/// stayed in `suspended`/`persisted`, the next message would `session/load` the same session while
/// the old process still owns an in-flight turn.
fn purge_session_entries(state: &mut PoolState, key: &str) {
    state.cancel_handles.remove(key);
    state.activity.remove(key);
    state.pgids.remove(key);
    state.tools_keys.remove(key);
    state.suspended.remove(key);
    state.persisted.remove(key);
    // Do NOT remove the creating gate: it is concurrency control, not session
    // state. Removing it while a holder still owns the old gate Arc would let
    // a concurrent get_or_create mint a fresh gate and run two creations for
    // the same key.
    //
    // Do NOT remove `session_workdirs` either: the workspace belongs to the thread (see the field
    // doc). Without it the replacement session starts in the default `working_dir`.
}

/// [`purge_session_entries`], plus the thread's workspace: the `/reset` path.
fn purge_for_reset(state: &mut PoolState, key: &str) {
    purge_session_entries(state, key);
    state.session_workdirs.remove(key);
}

/// fork: gives a conversation that just began, or was resumed, the `[pool] session_options` it isn't on, in their IDs'
/// order. Stops at one the agent doesn't take: those after it were chosen to go with it, as an effort with its model.
async fn apply_session_options(conn: &mut AcpConnection, options: &BTreeMap<String, String>) {
    for (config_id, value) in options {
        let offered = conn.config_options.iter().any(|o| &o.id == config_id);
        if !offered || verify_config_option_applied(&conn.config_options, config_id, value).is_ok() {
            continue;
        }
        let refused = match conn.set_config_option_reported(config_id, value).await {
            Ok(reported) if verify_config_option_applied(&reported, config_id, value).is_ok() => continue,
            Ok(_) => "it reports another value".to_string(),
            Err(e) => e.to_string(),
        };
        warn!(config_id, value, refused, "the agent didn't take a session option");
        break;
    }
}

/// Escalating kill for a hung agent's process group: wait 10s after the
/// session/cancel attempt, SIGTERM, wait 2s, SIGKILL. Mirrors
/// `AcpConnection::kill_process_group`, which cannot run here because the
/// hung task never drops its connection Arc.
async fn kill_pgid_after_grace(pgid: Option<i32>) {
    let Some(pgid) = pgid.filter(|p| *p > 0) else {
        return;
    };
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    #[cfg(unix)]
    {
        unsafe {
            libc::kill(-pgid, libc::SIGTERM);
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        unsafe {
            libc::kill(-pgid, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    {
        // No process-group kill on non-unix; rely on AcpConnection::Drop's
        // Windows handling if/when the hung task eventually unwinds.
        let _ = pgid;
    }
}

/// Remove a hung session from all pool maps. Returns true if the exact
/// connection captured at classification time was still registered; when a
/// fresh replacement exists for the key, nothing is touched.
fn apply_hung_eviction(
    state: &mut PoolState,
    key: &str,
    expected: &Arc<Mutex<AcpConnection>>,
) -> bool {
    if remove_if_same_handle(&mut state.active, key, expected).is_none() {
        return false;
    }
    purge_session_entries(state, key);
    true
}

/// Record `token` as the facade token for `key`, revoking whatever token it supersedes.
///
/// A superseded token belongs to a predecessor connection under the same key. Its `AcpConnection`
/// DropGuard normally revokes it, but if that predecessor is hung (a stuck streaming task still
/// holds an Arc) the guard never fires — so revoking the superseded token here is what stops it
/// staying valid for the channel after a successor takes over (F3). Revocation is by exact token
/// and idempotent, so overlapping with the guard on a clean replacement is harmless.
#[cfg(feature = "acp-mcp")]
fn install_facade_token(
    state: &mut PoolState,
    key: &str,
    token: String,
    registrar: Option<&Arc<dyn crate::acp_mcp::SessionTokenRegistrar>>,
) {
    if let Some(superseded) = state.facade_tokens.insert(key.to_string(), token) {
        if let Some(registrar) = registrar {
            registrar.revoke(&superseded);
        }
    }
}

/// Revoke and forget the facade token recorded for `key`, if any.
///
/// Called from every path that removes a connection from `active` (hung eviction, idle eviction,
/// reset, suspend). On the clean paths the connection also drops and its guard revokes the same
/// token — idempotent — but the hung path is the one that needs this: the guard cannot fire while
/// the hung task holds an Arc, so without a synchronous revoke here the token outlives the eviction
/// and `AcpTunnelSource` (channel-only authorization) would let the hung predecessor reach a
/// successor's tunnel (F3). `purge_session_entries` deliberately does NOT touch `facade_tokens`, so
/// this can run *after* `apply_hung_eviction` and still find the token to revoke.
#[cfg(feature = "acp-mcp")]
fn revoke_facade_token_for_key(
    state: &mut PoolState,
    key: &str,
    registrar: Option<&Arc<dyn crate::acp_mcp::SessionTokenRegistrar>>,
) {
    if let Some(token) = state.facade_tokens.remove(key) {
        if let Some(registrar) = registrar {
            registrar.revoke(&token);
        }
    }
}

impl SessionPool {
    pub fn new(
        config: AgentConfig,
        max_sessions: usize,
        hung_threshold_secs: u64,
        default_config_options: HashMap<String, String>,
    ) -> Self {
        let openab_dir = std::env::var("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/tmp"))
            .join(".openab");
        Self::new_in(
            config,
            max_sessions,
            hung_threshold_secs,
            default_config_options,
            openab_dir,
        )
    }

    /// [`Self::new`] with the `thread_map.json` / `session_meta.json` directory given explicitly.
    pub(crate) fn new_in(
        config: AgentConfig,
        max_sessions: usize,
        hung_threshold_secs: u64,
        default_config_options: HashMap<String, String>,
        openab_dir: PathBuf,
    ) -> Self {
        let _ = std::fs::create_dir_all(&openab_dir);
        let mapping_path = openab_dir.join("thread_map.json");
        let meta_path = openab_dir.join("session_meta.json");
        let suspended = Self::load_mapping(&mapping_path);
        let session_workdirs = Self::load_mapping(&meta_path);
        Self {
            state: RwLock::new(PoolState {
                active: HashMap::new(),
                cancel_handles: HashMap::new(),
                #[cfg(feature = "acp-mcp")]
                facade_tokens: HashMap::new(),
                activity: HashMap::new(),
                pgids: HashMap::new(),
                tools_keys: HashMap::new(),
                persisted: suspended.clone(),
                suspended,
                creating: HashMap::new(),
                session_workdirs,
            }),
            config,
            max_sessions,
            hung_threshold_secs,
            mapping_path,
            meta_path,
            default_config_options,
            strict_default_config_options: false,
            session_options: BTreeMap::new(),
            tools: None,
            takes_no_tools: Default::default(),
            #[cfg(feature = "acp-mcp")]
            session_registrar: None,
            #[cfg(feature = "acp-mcp")]
            facade_url: None,
        }
    }

    /// Verify `default_config_options` after `session/set_config_option`
    /// (`[pool] strict_default_config_options`). Default: off.
    pub fn with_strict_default_config_options(mut self, strict: bool) -> Self {
        self.strict_default_config_options = strict;
        self
    }

    /// fork: the options every conversation has (`[pool] session_options`). Default: none.
    pub fn with_session_options(mut self, options: BTreeMap<String, String>) -> Self {
        self.session_options = options;
        self
    }

    /// True when `[agent].session_new_meta` enables Kiro workflows.
    pub fn workflows_enabled(&self) -> bool {
        crate::config::meta_enables_workflows(self.config.session_new_meta.as_ref())
    }

    /// Wire the facade session-token registrar + facade URL, set by the root
    /// when `[mcp]` is running. With both present the pool does its half: mints
    /// one token per session, injects it as `OPENAB_SESSION_TOKEN` in the agent
    /// process env, and writes the static facade MCP entry once per workdir.
    ///
    /// That is necessary but NOT sufficient for browser capabilities to route
    /// through the facade. The operator must still put the written entry in front
    /// of the agent, and a `type:acp` server must actually attach over `/acp` —
    /// admission is that transport auth, not a config allowlist (D-29 removed
    /// `[[mcp.acp_servers]]`, reversing D-20).
    #[cfg(feature = "acp-mcp")]
    pub fn with_facade_sessions(
        mut self,
        registrar: Option<Arc<dyn crate::acp_mcp::SessionTokenRegistrar>>,
        facade_url: Option<String>,
    ) -> Self {
        self.session_registrar = registrar;
        self.facade_url = facade_url;
        self
    }

    /// fork: gives the conversations of Discord channels tools of OpenAB's own.
    pub fn with_tools(mut self, tools: Option<Tools>) -> Self {
        self.tools = tools;
        self
    }

    /// fork: whether they have them, as far as is known: an agent says what it takes once its first conversation begins.
    pub fn has_tools(&self) -> bool {
        self.tools.is_some() && !self.takes_no_tools.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn load_mapping(path: &Path) -> HashMap<String, String> {
        match std::fs::read_to_string(path) {
            Ok(data) => serde_json::from_str(&data).unwrap_or_else(|e| {
                warn!(path = %path.display(), error = %e, "corrupt mapping file, starting fresh");
                HashMap::new()
            }),
            Err(_) => HashMap::new(),
        }
    }

    fn save_mapping(&self, persisted: &HashMap<String, String>) {
        let data = match serde_json::to_string_pretty(persisted) {
            Ok(d) => d,
            Err(e) => {
                warn!(error = %e, "failed to serialize thread mapping");
                return;
            }
        };
        let tmp = self.mapping_path.with_extension("json.tmp");
        if let Err(e) =
            std::fs::write(&tmp, &data).and_then(|_| std::fs::rename(&tmp, &self.mapping_path))
        {
            warn!(path = %self.mapping_path.display(), error = %e, "failed to persist thread mapping");
        }
    }

    fn save_meta(&self, workdirs: &HashMap<String, String>) {
        let data = match serde_json::to_string_pretty(workdirs) {
            Ok(d) => d,
            Err(e) => {
                warn!(error = %e, "failed to serialize session metadata");
                return;
            }
        };
        let tmp = self.meta_path.with_extension("json.tmp");
        if let Err(e) =
            std::fs::write(&tmp, &data).and_then(|_| std::fs::rename(&tmp, &self.meta_path))
        {
            warn!(path = %self.meta_path.display(), error = %e, "failed to persist session metadata");
        }
    }

    /// Check if session state exists for this thread (active, suspended, or persisted).
    #[allow(dead_code)]
    pub async fn has_active_session(&self, thread_id: &str) -> bool {
        let state = self.state.read().await;
        // Any of these means the thread already has session state.
        if state.suspended.contains_key(thread_id) || state.persisted.contains_key(thread_id) {
            return true;
        }
        if let Some(conn) = state.active.get(thread_id) {
            match conn.try_lock() {
                Ok(c) => return c.alive(),
                Err(_) => return true, // lock held = connection busy streaming = alive
            }
        }
        false
    }

    /// The ACP session this thread's next message goes on with, or tries to
    /// resume: `None` when that message begins one.
    pub async fn session_id(&self, thread_id: &str) -> Option<String> {
        let state = self.state.read().await;
        let saved = state.persisted.get(thread_id);
        saved.or_else(|| state.suspended.get(thread_id)).cloned()
    }

    pub async fn get_or_create(
        &self,
        thread_id: &str,
        working_dir_override: Option<&str>,
    ) -> Result<bool> {
        self.get_or_create_in(thread_id, working_dir_override, channel_of(thread_id)).await
    }

    /// fork: with the channel whose people hear what comes of it, for a conversation whose key doesn't say.
    pub async fn get_or_create_in(
        &self,
        thread_id: &str,
        working_dir_override: Option<&str>,
        channel: Option<&str>,
    ) -> Result<bool> {
        let create_gate = {
            let mut state = self.state.write().await;
            get_or_insert_gate(&mut state.creating, thread_id)
        };
        let _create_guard = create_gate.lock().await;

        let (existing, saved_session_id) = {
            let state = self.state.read().await;
            (
                state.active.get(thread_id).cloned(),
                state.suspended.get(thread_id).cloned(),
            )
        };

        let had_existing = existing.is_some();
        let mut saved_session_id = saved_session_id;
        if let Some(conn) = existing.clone() {
            // Never await the existing connection's mutex here: we hold the
            // per-thread creating gate, so blocking on a hung connection would
            // permanently jam ALL future messages for this thread_id (F1).
            // Lock held = busy streaming = alive (same convention as
            // has_active_session); cleanup_idle owns hung recovery.
            let Ok(conn) = conn.try_lock() else {
                return Ok(false);
            };
            if conn.alive() {
                return Ok(false);
            }
            if saved_session_id.is_none() {
                saved_session_id = conn.acp_session_id.clone();
            }
        }

        // Resolve effective working directory: stored per-session > explicit override > global config.
        // Stored value has highest priority to enforce immutability (ADR §4.5).
        let stored_workdir = {
            let state = self.state.read().await;
            state.session_workdirs.get(thread_id).cloned()
        };

        let effective_workdir = if let Some(stored) = stored_workdir {
            if working_dir_override.is_some_and(|wd| wd != stored) {
                // A fresh session after an eviction rebuild: the thread already has a workspace.
                warn!(
                    thread_id = %crate::redact::redact_session_ids(thread_id),
                    "ignoring [[ws:]] directive: the thread keeps its stored workspace until /reset"
                );
            }
            stored
        } else if let Some(wd) = working_dir_override {
            wd.to_string()
        } else {
            self.config.working_dir.clone()
        };

        // Browser capabilities for an `acp:` session come from the OAB MCP Facade and nowhere
        // else: mint a per-session token (it rides the agent spawn below as OPENAB_SESSION_TOKEN)
        // and write the static facade entry before the agent boots. The returned guard revokes
        // that token when this connection is dropped, on any evict path.
        //
        // There is no transport fallback. Without `[mcp]` the root wires no registrar, and the
        // session simply starts without browser capabilities — which is the honest outcome and is
        // reported once at startup rather than being silently substituted per session.
        #[cfg(feature = "acp-mcp")]
        let mut session_token: Option<String> = None;
        #[cfg(feature = "acp-mcp")]
        let facade_token_guard: Option<tokio_util::sync::DropGuard> = match (
            thread_id.strip_prefix("acp:"),
            self.session_registrar.as_ref(),
            self.facade_url.as_ref(),
        ) {
            (Some(channel_id), Some(registrar), Some(facade_url)) => {
                match setup_facade_session(&effective_workdir, facade_url, channel_id, registrar)
                    .await
                {
                    Some(token) => {
                        session_token = Some(token.clone());
                        info!(thread_id = %crate::redact::redact_session_ids(thread_id), "session token minted for facade browser capabilities");
                        // The guard carries the TOKEN it minted, not the channel. A replaced
                        // session's teardown runs after its successor has already re-minted for
                        // the same channel, so revoking by channel would strip the live token and
                        // silently cut the new agent off from the facade; revoking this exact
                        // token is a no-op by then (R1).
                        let ct = tokio_util::sync::CancellationToken::new();
                        let child = ct.child_token();
                        let registrar = registrar.clone();
                        tokio::spawn(async move {
                            child.cancelled().await;
                            registrar.revoke(&token);
                        });
                        Some(ct.drop_guard())
                    }
                    // No config, so no token and no revoke guard to arm. The session still
                    // starts — it simply has no browser capabilities.
                    None => None,
                }
            }
            _ => None,
        };

        // Build the replacement connection outside the state lock so one stuck
        // initialization does not block all unrelated sessions.
        #[cfg(feature = "acp-mcp")]
        let spawn_env: std::collections::HashMap<String, String> = {
            let mut env = self.config.env.clone();
            if let Some(tok) = &session_token {
                // The static facade MCP entry references ${OPENAB_SESSION_TOKEN};
                // the value lives only in this agent process's environment.
                env.insert("OPENAB_SESSION_TOKEN".to_string(), tok.clone());
            }
            env
        };
        #[cfg(not(feature = "acp-mcp"))]
        let spawn_env = self.config.env.clone();
        let mut new_conn = AcpConnection::spawn(
            &self.config.command,
            &self.config.args,
            &effective_workdir,
            &spawn_env,
            &self.config.inherit_env,
        )
        .await?;

        new_conn.system_prompt = self.config.system_prompt.clone();
        // fork: told with the conversation and nowhere else: what the agent runs has its environment.
        let tools_key = self.tools.as_ref().zip(channel).map(|(tools, channel)| {
            let (key, keys) = (tools.keys.mint(channel), tools.keys.clone());
            new_conn.tools = Some(tools.for_conversation(&key));
            ToolsKey { key, keys }
        });
        new_conn.initialize().await?;
        self.takes_no_tools.store(!new_conn.takes_http_servers, std::sync::atomic::Ordering::Relaxed);

        let mut resumed = false;
        let mut load_failed: Option<&str> = None;
        if let Some(ref sid) = saved_session_id {
            if new_conn.supports_load_session {
                let meta = self.config.session_load_meta.as_ref();
                match new_conn.session_load(sid, &effective_workdir, meta).await {
                    Ok(()) => {
                        info!(thread_id = %crate::redact::redact_session_ids(thread_id), session_id = %crate::redact::redact_session_ids(sid), "session resumed via session/load");
                        resumed = true;
                    }
                    Err(e) => {
                        let err_str = e.to_string();
                        let is_transient =
                            TRANSIENT_LOAD_ERRORS.iter().any(|s| err_str.contains(s));
                        if is_transient {
                            warn!(thread_id = %crate::redact::redact_session_ids(thread_id), session_id = %crate::redact::redact_session_ids(sid), error = %e,
                                "session/load failed transiently, preserving session ID for retry");
                            load_failed = Some(if err_str.contains("timeout waiting for") {
                                "timeout"
                            } else {
                                "connection lost"
                            });
                        } else {
                            warn!(thread_id = %crate::redact::redact_session_ids(thread_id), session_id = %crate::redact::redact_session_ids(sid), error = %e,
                                "session/load failed, creating new session");
                        }
                    }
                }
            }
        }

        if let Some(reason) = load_failed {
            // session/load failed transiently. The original session ID is already
            // in state.persisted (we haven't touched it), so the next message will
            // retry session/load automatically. Return an error so the current message
            // is not processed against a context-free session.
            return Err(anyhow!(
                "session load {reason}: could not restore previous session"
            ));
        }

        if !resumed {
            new_conn
                .session_new_with_meta(&effective_workdir, self.config.session_new_meta.as_ref())
                .await?;

            // Apply default config options (e.g. mode=bypass, model=swe-1-6)
            for (config_id, value) in &self.default_config_options {
                let result = if self.strict_default_config_options {
                    // No slash-command fallback: only a value the agent
                    // reports counts as applied.
                    new_conn.set_config_option_reported(config_id, value).await
                } else {
                    new_conn.set_config_option(config_id, value).await
                };
                match result {
                    Ok(opts) => {
                        if self.strict_default_config_options {
                            // Returning drops `new_conn`, which kills the agent process group.
                            super::connection::verify_config_option_applied(
                                &opts, config_id, value,
                            )
                            .map_err(|msg| anyhow!(msg))?;
                        }
                    }
                    Err(e) => {
                        if self.strict_default_config_options {
                            return Err(anyhow!(
                                "failed to set default config option `{config_id}`: {e}"
                            ));
                        }
                        warn!(config_id, value, error = %e, "failed to set default config option");
                    }
                }
            }

            // Surface the reset banner both for restored sessions and for stale
            // live entries that died before we could recover a resumable
            // session id. In both cases the caller is continuing after an
            // unexpected session loss.
            if had_existing || saved_session_id.is_some() {
                new_conn.session_reset = true;
            }
        }

        // fork: also of a resumed one, which some agents go on with by their own defaults.
        apply_session_options(&mut new_conn, &self.session_options).await;

        let cancel_handle = new_conn.cancel_handle();
        let activity_handle = new_conn.activity_handle();
        let child_pgid = new_conn.child_pgid();
        let cancel_session_id = new_conn.acp_session_id.clone().unwrap_or_default();
        #[cfg(feature = "acp-mcp")]
        new_conn.set_facade_token_guard(facade_token_guard);
        let new_conn = Arc::new(Mutex::new(new_conn));

        let mut state = self.state.write().await;

        // Another task may have created a healthy connection while we were
        // initializing this one.
        if let Some(existing) = state.active.get(thread_id).cloned() {
            let Ok(existing) = existing.try_lock() else {
                return Ok(false);
            };
            if existing.alive() {
                return Ok(false);
            }
            warn!(thread_id = %crate::redact::redact_session_ids(thread_id), "stale connection, rebuilding");
            drop(existing);
            state.active.remove(thread_id);
            state.cancel_handles.remove(thread_id);
            state.activity.remove(thread_id);
            state.pgids.remove(thread_id);
            state.tools_keys.remove(thread_id);
        }

        if state.active.len() >= self.max_sessions {
            // fork: chosen now, not before this one's CLI started: a turn may have begun in any of them since.
            let mut eviction_candidate: Option<EvictionCandidate> = None;
            let mut skipped_locked_candidates = 0usize;
            for (key, conn) in &state.active {
                let Ok(conn) = conn.try_lock() else {
                    skipped_locked_candidates += 1;
                    continue;
                };
                let oldest = eviction_candidate.as_ref().map(|(_, last_active, _)| *last_active);
                if better_candidate(oldest, conn.last_active) {
                    eviction_candidate = Some((key.clone(), conn.last_active, conn.acp_session_id.clone()));
                }
            }
            if let Some((key, _, sid)) = eviction_candidate {
                state.active.remove(&key);
                state.cancel_handles.remove(&key);
                state.activity.remove(&key);
                state.pgids.remove(&key);
                state.tools_keys.remove(&key);
                #[cfg(feature = "acp-mcp")]
                revoke_facade_token_for_key(&mut state, &key, self.session_registrar.as_ref());
                info!(evicted = %crate::redact::redact_session_ids(&key), "pool full, suspending oldest idle session");
                if let Some(sid) = sid {
                    state.persisted.insert(key.clone(), sid.clone());
                    state.suspended.insert(key, sid);
                } else {
                    state.persisted.remove(&key);
                }
            } else if skipped_locked_candidates > 0 {
                warn!(
                    max_sessions = self.max_sessions,
                    skipped_locked_candidates,
                    "pool full but all other sessions were busy during eviction scan"
                );
            }
        }

        if state.active.len() >= self.max_sessions {
            return Err(anyhow!("pool exhausted ({} sessions)", self.max_sessions));
        }

        if cancel_session_id.is_empty() {
            state.persisted.remove(thread_id);
        } else {
            state
                .persisted
                .insert(thread_id.to_string(), cancel_session_id.clone());
        }
        state.suspended.remove(thread_id);
        state.active.insert(thread_id.to_string(), new_conn);
        state
            .activity
            .insert(thread_id.to_string(), activity_handle);
        if let Some(pgid) = child_pgid {
            state.pgids.insert(thread_id.to_string(), pgid);
        }
        if let Some(key) = tools_key {
            state.tools_keys.insert(thread_id.to_string(), key);
        }
        if !cancel_session_id.is_empty() {
            state
                .cancel_handles
                .insert(thread_id.to_string(), (cancel_handle, cancel_session_id));
        }
        // Record this connection's exact token lock-free, revoking any predecessor token it
        // supersedes under the same key (its guard cannot fire if that predecessor is hung). F3.
        #[cfg(feature = "acp-mcp")]
        if let Some(token) = session_token {
            install_facade_token(&mut state, thread_id, token, self.session_registrar.as_ref());
        }
        self.save_mapping(&state.persisted);

        // Persist workspace override only after session spawn succeeded (口渡 F2).
        if working_dir_override.is_some() {
            state
                .session_workdirs
                .entry(thread_id.to_string())
                .or_insert_with(|| effective_workdir.clone());
            self.save_meta(&state.session_workdirs);
        }

        // Return true only for genuinely new sessions — not resumed or reconnected ones.
        // A session with prior state (saved_session_id or had_existing) is a resume,
        // even if we had to spawn a new ACP process. ADR §2.2: directives are first-message-only.
        let is_fresh = !had_existing && saved_session_id.is_none();
        Ok(is_fresh)
    }

    /// Get mutable access to a connection. Caller must have called get_or_create first.
    ///
    /// Only the per-connection `Mutex` is held during `f`; the pool-level
    /// `RwLock` is acquired briefly (read-only) to look up the `Arc` and then
    /// released, so other connections can be used concurrently.
    pub async fn with_connection<F, R>(&self, thread_id: &str, f: F) -> Result<R>
    where
        F: for<'a> FnOnce(
            &'a mut AcpConnection,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<R>> + Send + 'a>,
        >,
    {
        let conn = {
            let state = self.state.read().await;
            state
                .active
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no connection for thread {}", crate::redact::redact_session_ids(thread_id)))?
        };

        let mut conn = conn.lock().await;
        f(&mut conn).await
    }

    /// fork: whether a turn of the thread's session is under way.
    pub async fn is_at_work(&self, thread_id: &str) -> bool {
        let state = self.state.read().await;
        state.activity.get(thread_id).is_some_and(|activity| activity.in_flight())
    }

    /// fork: how many conversations have a turn under way, but for those of schedules' runs.
    pub async fn at_work(&self) -> usize {
        let state = self.state.read().await;
        state.activity.iter().filter(|(key, activity)| !key.starts_with(WAKE_KEY) && activity.in_flight()).count()
    }

    pub fn max_sessions(&self) -> usize {
        self.max_sessions
    }

    /// fork: has a conversation go by another thread from now on, unless that has one.
    pub async fn move_session(&self, from: &str, to: &str) {
        fn moved<T>(all: &mut HashMap<String, T>, from: &str, to: &str) {
            if let Some(its) = all.remove(from) {
                all.insert(to.to_string(), its);
            }
        }
        let mut state = self.state.write().await;
        if state.active.contains_key(to) || state.persisted.contains_key(to) {
            return;
        }
        moved(&mut state.active, from, to);
        moved(&mut state.cancel_handles, from, to);
        #[cfg(feature = "acp-mcp")]
        moved(&mut state.facade_tokens, from, to);
        moved(&mut state.activity, from, to);
        moved(&mut state.pgids, from, to);
        moved(&mut state.tools_keys, from, to);
        moved(&mut state.suspended, from, to);
        moved(&mut state.persisted, from, to);
        self.save_mapping(&state.persisted);
    }

    /// Get cached configOptions for a session (e.g. available models).
    pub async fn get_config_options(&self, thread_id: &str) -> Vec<ConfigOption> {
        let state = self.state.read().await;
        let conn = match state.active.get(thread_id) {
            Some(c) => c.clone(),
            None => return Vec::new(),
        };
        drop(state);
        let conn = conn.lock().await;
        conn.config_options.clone()
    }

    /// Set a config option (e.g. model) via ACP and return updated options.
    pub async fn set_config_option(
        &self,
        thread_id: &str,
        config_id: &str,
        value: &str,
    ) -> Result<Vec<ConfigOption>> {
        let conn = {
            let state = self.state.read().await;
            state
                .active
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no connection for thread {}", crate::redact::redact_session_ids(thread_id)))?
        };
        let mut conn = conn.lock().await;
        conn.set_config_option(config_id, value).await
    }

    /// Query account-level usage/billing from the backend agent for a session
    /// (kiro-cli extension). Fails when there is no active session for the
    /// thread or the backend does not support usage queries.
    pub async fn get_usage(&self, thread_id: &str) -> Result<crate::acp::protocol::UsageReport> {
        let conn = {
            let state = self.state.read().await;
            state
                .active
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no connection for thread {}", crate::redact::redact_session_ids(thread_id)))?
        };
        let mut conn = conn.lock().await;
        conn.get_usage().await
    }

    /// Cancel the current in-flight operation for a session.
    /// Uses pre-stored cancel handles to avoid locking the connection (which is held during streaming).
    pub async fn cancel_session(&self, thread_id: &str) -> Result<()> {
        let (stdin, session_id) = {
            let state = self.state.read().await;
            state
                .cancel_handles
                .get(thread_id)
                .cloned()
                .ok_or_else(|| anyhow!("no session for thread {}", crate::redact::redact_session_ids(thread_id)))?
        };
        let data = serde_json::to_string(&serde_json::json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {"sessionId": session_id}
        }))?;
        tracing::info!(session_id = %crate::redact::redact_session_ids(&session_id), "sending session/cancel");
        use tokio::io::AsyncWriteExt;
        let mut w = stdin.lock().await;
        w.write_all(data.as_bytes()).await?;
        w.write_all(b"\n").await?;
        w.flush().await?;
        Ok(())
    }

    /// Reset a session: cancel any in-flight operation, remove the active connection,
    /// and clear all suspended state and the thread's workspace. The ACP process will be
    /// killed once the last Arc reference is dropped (after streaming finishes). The next
    /// message will trigger a fresh `get_or_create` with a new ACP session.
    pub async fn reset_session(&self, thread_id: &str) -> Result<()> {
        if self.tear_down(thread_id, "reset", purge_for_reset).await? {
            info!(thread_id = %crate::redact::redact_session_ids(thread_id), "session reset");
            Ok(())
        } else {
            Err(anyhow!("no session for thread {}", crate::redact::redact_session_ids(thread_id)))
        }
    }

    /// Tear down a session the current turn just created, for the directive rollback in
    /// `dispatch_batch`. Unlike [`Self::reset_session`] it keeps the thread's workspace: on that
    /// path `get_or_create` got no override, so any stored workspace predates this turn.
    pub async fn discard_session(&self, thread_id: &str) -> Result<()> {
        self.tear_down(thread_id, "discard", purge_session_entries)
            .await?;
        Ok(())
    }

    /// Cancel any in-flight turn, drop the active connection, `purge` the rest, and persist.
    /// `op` names the caller in the log. Returns whether the thread had anything to tear down: a
    /// connection, a resumable session id, or a workspace.
    async fn tear_down(
        &self,
        thread_id: &str,
        op: &'static str,
        purge: fn(&mut PoolState, &str),
    ) -> Result<bool> {
        // Send session/cancel via the lock-free stdin handle first.
        // This stops in-flight streaming even while with_connection() holds the
        // connection mutex, so the old process finishes promptly.
        if let Some((stdin, session_id)) = {
            let state = self.state.read().await;
            state.cancel_handles.get(thread_id).cloned()
        } {
            let data = serde_json::to_string(&serde_json::json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {"sessionId": session_id}
            }))?;
            tracing::info!(session_id = %crate::redact::redact_session_ids(&session_id), "{op}: sending session/cancel");
            use tokio::io::AsyncWriteExt;
            let mut w = stdin.lock().await;
            let _ = w.write_all(data.as_bytes()).await;
            let _ = w.write_all(b"\n").await;
            let _ = w.flush().await;
        }

        let mut state = self.state.write().await;
        // Read before `purge`: a thread with no connection can still hold a resumable session id
        // or a workspace (all that is left after a hung eviction), and clearing those is a reset.
        let had_state = state.active.contains_key(thread_id)
            || state.suspended.contains_key(thread_id)
            || state.persisted.contains_key(thread_id)
            || state.session_workdirs.contains_key(thread_id);
        state.active.remove(thread_id);
        // `purge` is `purge_session_entries` or a wrapper around it, never a second copy of the
        // list: the copies are what let reset and hung eviction drift, and the creating-gate rule
        // is precisely the kind of line that gets dropped from a duplicate without anyone noticing.
        purge(&mut state, thread_id);
        // Tearing down a hung session drops the map's Arc but not the one the stuck task holds, so
        // the guard cannot revoke — do it synchronously here too (F3).
        #[cfg(feature = "acp-mcp")]
        revoke_facade_token_for_key(&mut state, thread_id, self.session_registrar.as_ref());
        self.save_mapping(&state.persisted);
        self.save_meta(&state.session_workdirs);
        Ok(had_state)
    }

    pub async fn cleanup_idle(&self, ttl_secs: u64) {
        let cutoff = Instant::now() - std::time::Duration::from_secs(ttl_secs);
        let hung_threshold = std::time::Duration::from_secs(self.hung_threshold_secs);

        let (snapshot, activity_map, cancel_map, pgid_map) = {
            let state = self.state.read().await;
            let snapshot: ActiveSnapshot = state
                .active
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect();
            (
                snapshot,
                state.activity.clone(),
                state.cancel_handles.clone(),
                state.pgids.clone(),
            )
        };

        let mut stale = Vec::new();
        let mut hung: Vec<(String, Arc<Mutex<AcpConnection>>)> = Vec::new();
        for (key, conn) in snapshot {
            // Skip active sessions for this cleanup round instead of waiting on
            // their per-connection mutex. A busy session is not idle unless hung.
            let conn_handle = Arc::clone(&conn);
            let Ok(conn) = conn.try_lock() else {
                // fork: a schedule's run has a longer limit of its own, and ends itself.
                if let Some(activity) = activity_map.get(&key).filter(|_| !key.starts_with(WAKE_KEY)) {
                    if classify_hung(activity.in_flight(), activity.age(), hung_threshold) {
                        let session_id = cancel_map.get(&key).map(|(_, sid)| sid.clone());
                        warn_force_evicting_hung(
                            &key,
                            session_id.as_deref(),
                            activity.age().as_secs(),
                            self.hung_threshold_secs,
                        );
                        // Best-effort session/cancel via the lock-free stdin
                        // handle, detached so a wedged stdin can never block
                        // cleanup (and never while holding `state`). The hung
                        // task never unwinds, so AcpConnection::Drop never
                        // fires; after the cancel attempt, kill the child
                        // process group directly or the agent leaks forever (F4).
                        let stdin_handle = cancel_map.get(&key).map(|(stdin, _)| Arc::clone(stdin));
                        let pgid = pgid_map.get(&key).copied();
                        tokio::spawn(async move {
                            if let (Some(stdin), Some(session_id)) = (stdin_handle, session_id) {
                                let _ = tokio::time::timeout(
                                    std::time::Duration::from_secs(5),
                                    async move {
                                        if let Ok(data) =
                                            serde_json::to_string(&serde_json::json!({
                                                "jsonrpc": "2.0",
                                                "method": "session/cancel",
                                                "params": {"sessionId": session_id}
                                            }))
                                        {
                                            use tokio::io::AsyncWriteExt;
                                            let mut w = stdin.lock().await;
                                            let _ = w.write_all(data.as_bytes()).await;
                                            let _ = w.write_all(b"\n").await;
                                            let _ = w.flush().await;
                                        }
                                    },
                                )
                                .await;
                            }
                            kill_pgid_after_grace(pgid).await;
                        });
                        hung.push((key, conn_handle));
                    }
                }
                continue;
            };
            // try_lock success means no turn is streaming under
            // with_connection, so a true in_flight flag is stale (the turn
            // aborted without prompt_done). Self-heal it so the session can
            // never be falsely classified as hung later.
            if let Some(activity) = activity_map.get(&key) {
                if activity.in_flight() {
                    activity.set_in_flight(false);
                    activity.touch();
                }
            }
            if classify_idle(conn.last_active, conn.alive(), cutoff) {
                stale.push((key, conn_handle, conn.acp_session_id.clone()));
            }
        }

        if stale.is_empty() && hung.is_empty() {
            return;
        }

        let mut state = self.state.write().await;
        for (key, expected_conn, sid) in stale {
            if remove_if_same_handle(&mut state.active, &key, &expected_conn).is_some() {
                info!(thread_id = %crate::redact::redact_session_ids(&key), "cleaning up idle session");
                state.cancel_handles.remove(&key);
                state.activity.remove(&key);
                state.pgids.remove(&key);
                state.tools_keys.remove(&key);
                #[cfg(feature = "acp-mcp")]
                revoke_facade_token_for_key(&mut state, &key, self.session_registrar.as_ref());
                if let Some(sid) = sid {
                    state.persisted.insert(key.clone(), sid.clone());
                    state.suspended.insert(key, sid);
                } else {
                    // Not resumable, but the workspace stays with the thread.
                    state.persisted.remove(&key);
                }
            }
        }
        for (key, expected_conn) in hung {
            if apply_hung_eviction(&mut state, &key, &expected_conn) {
                // The DropGuard cannot fire — the hung streaming task still holds an Arc, so the
                // connection never drops. Revoke the exact token synchronously, or it keeps
                // resolving to the channel and a successor's tunnel becomes reachable by the hung
                // predecessor (F3). Safe after `apply_hung_eviction`: its `purge_session_entries`
                // leaves `facade_tokens` alone.
                #[cfg(feature = "acp-mcp")]
                revoke_facade_token_for_key(&mut state, &key, self.session_registrar.as_ref());
            } else {
                warn!(thread_id = %crate::redact::redact_session_ids(&key), "hung session was replaced before eviction; maps untouched");
            }
        }
        self.save_mapping(&state.persisted);
        self.save_meta(&state.session_workdirs);
    }

    pub async fn shutdown(&self) {
        // Snapshot active handles, then drop state lock before awaiting
        // per-connection mutexes (lock ordering: never hold state while
        // awaiting a connection lock).
        let snapshot: Vec<(String, Arc<Mutex<AcpConnection>>)> = {
            let state = self.state.read().await;
            state
                .active
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };

        let mut session_ids: Vec<(String, String)> = Vec::new();
        for (key, conn) in snapshot {
            let conn = conn.lock().await;
            if let Some(sid) = conn.acp_session_id.clone() {
                session_ids.push((key, sid));
            }
        }

        let mut state = self.state.write().await;
        for (key, sid) in session_ids {
            state.persisted.insert(key.clone(), sid.clone());
            state.suspended.insert(key, sid);
        }
        self.save_mapping(&state.persisted);
        let count = state.active.len();
        state.active.clear();
        state.cancel_handles.clear();
        state.activity.clear();
        state.pgids.clear();
        state.tools_keys.clear();
        info!(count, "pool shutdown complete");
    }
}

#[cfg(test)]
mod tests {
    use super::{
        better_candidate, classify_hung, classify_idle, get_or_insert_gate, purge_session_entries,
        remove_if_same_handle, PoolState,
    };
    use crate::acp::connection::SessionActivity;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::Mutex;
    use tokio::time::Instant;

    /// Registrar double that records every mint, so a test can assert one never happened.
    #[cfg(feature = "acp-mcp")]
    #[derive(Default)]
    struct CountingRegistrar {
        minted: std::sync::Mutex<Vec<String>>,
        revoked: std::sync::Mutex<Vec<String>>,
    }

    #[cfg(feature = "acp-mcp")]
    impl CountingRegistrar {
        fn revoked(&self) -> Vec<String> {
            self.revoked.lock().unwrap().clone()
        }
    }

    #[cfg(feature = "acp-mcp")]
    impl crate::acp_mcp::SessionTokenRegistrar for CountingRegistrar {
        fn mint(&self, channel_id: &str) -> String {
            self.minted.lock().unwrap().push(channel_id.to_string());
            "token-xyz".to_string()
        }
        fn revoke(&self, token: &str) {
            self.revoked.lock().unwrap().push(token.to_string());
        }
    }

    /// Build an empty `PoolState` for a helper-level test.
    #[cfg(feature = "acp-mcp")]
    fn empty_pool_state() -> super::PoolState {
        super::PoolState {
            active: HashMap::new(),
            cancel_handles: HashMap::new(),
            facade_tokens: HashMap::new(),
            activity: HashMap::new(),
            pgids: HashMap::new(),
            tools_keys: HashMap::new(),
            suspended: HashMap::new(),
            persisted: HashMap::new(),
            creating: HashMap::new(),
            session_workdirs: HashMap::new(),
        }
    }

    /// F3: replacing a hung predecessor's token revokes the predecessor's EXACT token and leaves
    /// the successor's standing. Without the revoke the predecessor token keeps resolving to the
    /// channel and — since `AcpTunnelSource` authorizes by channel — could reach the successor's
    /// tunnel. Exercises the production `install_facade_token`.
    #[cfg(feature = "acp-mcp")]
    #[test]
    fn installing_a_successor_token_revokes_only_the_superseded_predecessor() {
        let reg = Arc::new(CountingRegistrar::default());
        let registrar: Arc<dyn crate::acp_mcp::SessionTokenRegistrar> = reg.clone();
        let mut state = empty_pool_state();

        // Predecessor registers, then a successor takes over the SAME key.
        super::install_facade_token(&mut state, "discord:acp_x", "T_pred".into(), Some(&registrar));
        assert!(reg.revoked().is_empty(), "nothing to revoke on the first install");
        super::install_facade_token(&mut state, "discord:acp_x", "T_succ".into(), Some(&registrar));

        assert_eq!(reg.revoked(), vec!["T_pred"], "the predecessor token must be revoked");
        assert_eq!(
            state.facade_tokens.get("discord:acp_x").map(String::as_str),
            Some("T_succ"),
            "the successor's token stands"
        );
    }

    /// F3: hung eviction revokes the exact facade token synchronously (the DropGuard cannot fire
    /// while the hung task holds an Arc). Exercises the production `revoke_facade_token_for_key`,
    /// which the hung-eviction loop calls after `apply_hung_eviction`.
    #[cfg(feature = "acp-mcp")]
    #[test]
    fn hung_eviction_revokes_the_exact_facade_token_and_forgets_it() {
        let reg = Arc::new(CountingRegistrar::default());
        let registrar: Arc<dyn crate::acp_mcp::SessionTokenRegistrar> = reg.clone();
        let mut state = empty_pool_state();
        state.facade_tokens.insert("discord:acp_x".into(), "T_hung".into());
        // A different session's token must be untouched.
        state.facade_tokens.insert("discord:acp_y".into(), "T_other".into());

        super::revoke_facade_token_for_key(&mut state, "discord:acp_x", Some(&registrar));

        assert_eq!(reg.revoked(), vec!["T_hung"], "only the evicted session's token is revoked");
        assert!(!state.facade_tokens.contains_key("discord:acp_x"), "and it is forgotten");
        assert_eq!(
            state.facade_tokens.get("discord:acp_y").map(String::as_str),
            Some("T_other"),
            "an unrelated session's token is untouched"
        );
    }

    /// A failed facade config write must not mint a token. The agent has no `openab` entry, so it
    /// can never present one; minting anyway would leave a live credential registered for a
    /// session that cannot use it until eviction.
    #[cfg(feature = "acp-mcp")]
    #[tokio::test]
    async fn no_token_is_minted_when_the_facade_config_write_fails() {
        let dir = tempfile::tempdir().unwrap();
        // Make `<workdir>/.openab` a FILE, so `create_dir_all` inside the writer fails.
        //
        // This used to block on `.cursor`, which openab no longer creates: since D-15 it authors
        // only `.openab/mcp-facade.json` and never touches a vendor directory. Left pointing at
        // `.cursor` the write would SUCCEED, the test would fail, and — worse if it had been
        // written the other way round — a test asserting "no mint on failure" would have been
        // passing against a call that never failed.
        std::fs::write(dir.path().join(".openab"), b"not a directory").unwrap();

        let counting = Arc::new(CountingRegistrar::default());
        let registrar: Arc<dyn crate::acp_mcp::SessionTokenRegistrar> = counting.clone();
        let token = super::setup_facade_session(
            dir.path().to_str().unwrap(),
            "http://127.0.0.1:8848/mcp",
            "acp_x",
            &registrar,
        )
        .await;

        assert!(token.is_none(), "a failed config write must yield no token");
        assert!(
            counting.minted.lock().unwrap().is_empty(),
            "the registrar must never be asked to mint when the config could not be written"
        );
    }

    /// The happy path still mints exactly once, for the right channel.
    #[cfg(feature = "acp-mcp")]
    #[tokio::test]
    async fn a_successful_facade_config_write_mints_one_token() {
        let dir = tempfile::tempdir().unwrap();
        let counting = Arc::new(CountingRegistrar::default());
        let registrar: Arc<dyn crate::acp_mcp::SessionTokenRegistrar> = counting.clone();
        let token = super::setup_facade_session(
            dir.path().to_str().unwrap(),
            "http://127.0.0.1:8848/mcp",
            "acp_x",
            &registrar,
        )
        .await;

        assert_eq!(token.as_deref(), Some("token-xyz"));
        assert_eq!(counting.minted.lock().unwrap().as_slice(), ["acp_x"]);
    }

    #[test]
    fn remove_if_same_handle_removes_matching_entry() {
        let expected = Arc::new(Mutex::new(1_u8));
        let mut map = HashMap::from([("thread".to_string(), Arc::clone(&expected))]);

        let removed = remove_if_same_handle(&mut map, "thread", &expected);

        assert!(removed.is_some());
        assert!(map.is_empty());
    }

    #[test]
    fn remove_if_same_handle_keeps_replaced_entry() {
        let stale = Arc::new(Mutex::new(1_u8));
        let fresh = Arc::new(Mutex::new(2_u8));
        let mut map = HashMap::from([("thread".to_string(), Arc::clone(&fresh))]);

        let removed = remove_if_same_handle(&mut map, "thread", &stale);

        assert!(removed.is_none());
        let current = map.get("thread").expect("entry should remain");
        assert!(Arc::ptr_eq(current, &fresh));
    }

    #[test]
    fn get_or_insert_gate_reuses_gate_for_same_thread() {
        let mut map = HashMap::new();

        let first = get_or_insert_gate(&mut map, "thread");
        let second = get_or_insert_gate(&mut map, "thread");

        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn classify_idle_marks_stale_by_time() {
        let now = Instant::now();
        let cutoff = now - std::time::Duration::from_secs(60);
        let last_active = now - std::time::Duration::from_secs(120);
        assert!(classify_idle(last_active, true, cutoff));
    }

    #[test]
    fn classify_idle_marks_stale_by_death() {
        let now = Instant::now();
        let cutoff = now - std::time::Duration::from_secs(60);
        assert!(classify_idle(now, false, cutoff));
    }

    #[test]
    fn classify_idle_keeps_fresh_alive_sessions() {
        let now = Instant::now();
        let cutoff = now - std::time::Duration::from_secs(60);
        assert!(!classify_idle(now, true, cutoff));
    }

    #[test]
    fn better_candidate_prefers_empty_current() {
        assert!(better_candidate(None, Instant::now()));
    }

    #[test]
    fn better_candidate_prefers_older_last_active() {
        let older = Instant::now() - std::time::Duration::from_secs(120);
        let newer = Instant::now() - std::time::Duration::from_secs(30);
        assert!(better_candidate(Some(newer), older));
    }

    #[test]
    fn better_candidate_rejects_newer_last_active() {
        let older = Instant::now() - std::time::Duration::from_secs(120);
        let newer = Instant::now() - std::time::Duration::from_secs(30);
        assert!(!better_candidate(Some(older), newer));
    }

    #[test]
    fn classify_hung_detects_in_flight_session_past_threshold() {
        assert!(classify_hung(
            true,
            std::time::Duration::from_secs(200),
            std::time::Duration::from_secs(120),
        ));
    }

    #[test]
    fn classify_hung_ignores_in_flight_session_within_threshold() {
        assert!(!classify_hung(
            true,
            std::time::Duration::from_secs(30),
            std::time::Duration::from_secs(120),
        ));
    }

    #[test]
    fn classify_hung_never_marks_idle_sessions() {
        assert!(!classify_hung(
            false,
            std::time::Duration::from_secs(200),
            std::time::Duration::from_secs(120),
        ));
    }

    #[test]
    fn better_candidate_keeps_existing_on_equal_last_active() {
        let ts = Instant::now() - std::time::Duration::from_secs(60);
        assert!(!better_candidate(Some(ts), ts));
    }

    /// The force-evict warning must log NEITHER id raw — both the `acp_<uuid>` channel (inside the
    /// `<platform>:<channel_id>` pool key) and the `sess_<uuid>` session id resume the session. A
    /// capture subscriber exercises the real `warn!` macro, so a revert to raw fields fails here
    /// rather than silently shipping a credential to the logs (F6 / round 6).
    #[test]
    fn force_evict_warning_redacts_both_ids() {
        use std::io::Write;
        use std::sync::{Arc as StdArc, Mutex as StdMutex};

        #[derive(Clone)]
        struct Cap(StdArc<StdMutex<Vec<u8>>>);
        impl Write for Cap {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let uuid = "00000000-0000-0000-0000-000000000000";
        let buf = StdArc::new(StdMutex::new(Vec::new()));
        let cap = Cap(buf.clone());
        let sub = tracing_subscriber::fmt()
            .with_writer(move || cap.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(sub, || {
            super::warn_force_evicting_hung(
                &format!("discord:acp_{uuid}"),
                Some(&format!("sess_{uuid}")),
                999,
                600,
            );
        });

        let out = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        assert!(out.contains("force-evicting hung session"), "the warning must fire: {out}");
        assert!(!out.contains(uuid), "no raw uuid may reach the log: {out}");
        assert!(!out.contains("acp_") && !out.contains("sess_"), "no raw id prefix either: {out}");
        assert!(out.contains('#'), "the redaction tag must be present: {out}");
        assert!(out.contains("discord"), "the readable platform half must survive: {out}");
    }

    #[test]
    fn purge_session_entries_drops_resumable_state_for_evicted_key_only() {
        let mut state = PoolState {
            active: HashMap::new(),
            cancel_handles: HashMap::new(),
            #[cfg(feature = "acp-mcp")]
            facade_tokens: HashMap::new(),
            activity: HashMap::from([
                ("hung".to_string(), Arc::new(SessionActivity::new())),
                ("other".to_string(), Arc::new(SessionActivity::new())),
            ]),
            pgids: HashMap::from([("hung".to_string(), 1234), ("other".to_string(), 5678)]),
            tools_keys: HashMap::new(),
            suspended: HashMap::from([
                ("hung".to_string(), "session-hung".to_string()),
                ("other".to_string(), "session-other".to_string()),
            ]),
            persisted: HashMap::from([
                ("hung".to_string(), "session-hung".to_string()),
                ("other".to_string(), "session-other".to_string()),
            ]),
            creating: HashMap::from([("hung".to_string(), Arc::new(Mutex::new(())))]),
            session_workdirs: HashMap::from([("hung".to_string(), "/tmp/ws".to_string())]),
        };

        purge_session_entries(&mut state, "hung");

        // Evicted key must not be resumable: no suspended/persisted entry left.
        assert!(!state.activity.contains_key("hung"));
        assert!(!state.cancel_handles.contains_key("hung"));
        assert!(!state.pgids.contains_key("hung"));
        assert!(!state.suspended.contains_key("hung"));
        assert!(!state.persisted.contains_key("hung"));
        // The workspace belongs to the thread, not the evicted session: the replacement session
        // must land back in it (#1556).
        assert_eq!(
            state.session_workdirs.get("hung").map(String::as_str),
            Some("/tmp/ws")
        );
        // The creating gate is concurrency control, not session state: it must
        // survive so an in-flight get_or_create holder stays serialized.
        assert!(state.creating.contains_key("hung"));
        assert_eq!(state.pgids.get("other"), Some(&5678));
        // Other keys survive untouched.
        assert_eq!(
            state.persisted.get("other"),
            Some(&"session-other".to_string())
        );
        assert_eq!(
            state.suspended.get("other"),
            Some(&"session-other".to_string())
        );
        assert!(state.activity.contains_key("other"));
    }

    /// A pool whose `thread_map.json` / `session_meta.json` live in `dir`, with these
    /// `(thread, workspace)` pairs already stored and no session for any of them.
    async fn pool_with_workspaces(
        dir: &std::path::Path,
        workspaces: &[(&str, &str)],
    ) -> super::SessionPool {
        let pool = super::SessionPool::new_in(
            crate::config::AgentConfig::default(),
            1,
            60,
            HashMap::new(),
            dir.to_path_buf(),
        );
        pool.state.write().await.session_workdirs = workspaces
            .iter()
            .map(|(thread, ws)| (thread.to_string(), ws.to_string()))
            .collect();
        pool
    }

    fn workspaces_on_disk(dir: &std::path::Path) -> HashMap<String, String> {
        serde_json::from_str(&std::fs::read_to_string(dir.join("session_meta.json")).unwrap())
            .unwrap()
    }

    /// After a hung eviction the thread keeps its workspace but has no session, so the next
    /// message builds a fresh one. If that message carries a `[[ws:...]]` that fails to resolve,
    /// `dispatch_batch` rolls the fresh session back. The rollback must not take the thread's
    /// workspace with it, or every later message lands in the default `working_dir` again.
    #[tokio::test]
    async fn discard_session_keeps_the_thread_workspace() {
        let dir = tempfile::tempdir().unwrap();
        let pool =
            pool_with_workspaces(dir.path(), &[("thread", "/ws"), ("other", "/other")]).await;

        let _ = pool.discard_session("thread").await;

        let expected = HashMap::from([
            ("thread".to_string(), "/ws".to_string()),
            ("other".to_string(), "/other".to_string()),
        ]);
        assert_eq!(pool.state.read().await.session_workdirs, expected);
        assert_eq!(workspaces_on_disk(dir.path()), expected);
    }

    /// `/reset` is how a thread gets a different workspace: a stored workspace outranks a new
    /// `[[ws:...]]`, so reset must forget it — for the reset thread only.
    #[tokio::test]
    async fn reset_session_forgets_the_workspace_of_the_reset_thread_only() {
        let dir = tempfile::tempdir().unwrap();
        let pool =
            pool_with_workspaces(dir.path(), &[("thread", "/ws"), ("other", "/other")]).await;

        // "thread" has only a workspace, as it does after a hung eviction. The reset clears it, so
        // it must not come back as "no session": the `/reset` handlers turn that into
        // "No active session to reset" on the very step `docs/workspaces.md` tells the user to take.
        assert!(pool.reset_session("thread").await.is_ok());

        let expected = HashMap::from([("other".to_string(), "/other".to_string())]);
        assert_eq!(pool.state.read().await.session_workdirs, expected);
        assert_eq!(workspaces_on_disk(dir.path()), expected);
    }

    /// An idle-evicted thread has no connection either, only a resumable session id. `/reset`
    /// clears that id, so it is a successful reset too.
    #[tokio::test]
    async fn reset_session_succeeds_for_a_thread_that_only_has_a_resumable_session_id() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool_with_workspaces(dir.path(), &[]).await;
        {
            let mut state = pool.state.write().await;
            state
                .suspended
                .insert("suspended".to_string(), "session-1".to_string());
            state
                .persisted
                .insert("persisted".to_string(), "session-2".to_string());
        }

        assert!(pool.reset_session("suspended").await.is_ok());
        assert!(pool.reset_session("persisted").await.is_ok());
    }

    /// A resumable session id counts as a session, so a thread keeps it across an idle eviction
    /// or a restart; Discord's `thread_history_messages` relies on this to give history only to
    /// a session that is really new.
    #[tokio::test]
    async fn has_active_session_counts_suspended_and_persisted_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool_with_workspaces(dir.path(), &[]).await;
        {
            let mut state = pool.state.write().await;
            state
                .suspended
                .insert("suspended".to_string(), "session-1".to_string());
            state
                .persisted
                .insert("persisted".to_string(), "session-2".to_string());
        }

        assert!(pool.has_active_session("suspended").await);
        assert!(pool.has_active_session("persisted").await);
        assert!(!pool.has_active_session("new").await);
        let id = |thread: &'static str| pool.session_id(thread);
        assert_eq!(id("suspended").await.as_deref(), Some("session-1"));
        assert_eq!(id("persisted").await.as_deref(), Some("session-2"));
        assert_eq!(id("new").await, None);
    }

    /// A thread the pool holds nothing for has nothing to reset, and the `/reset` handlers rely
    /// on the error to say so.
    #[tokio::test]
    async fn reset_session_fails_for_a_thread_with_no_state() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool_with_workspaces(dir.path(), &[("other", "/other")]).await;

        assert!(pool.reset_session("thread").await.is_err());
    }

    #[test]
    fn persisted_mapping_can_include_active_and_suspended_sessions() {
        let persisted = HashMap::from([
            ("active-thread".to_string(), "session-active".to_string()),
            (
                "suspended-thread".to_string(),
                "session-suspended".to_string(),
            ),
        ]);

        let serialized =
            serde_json::to_string_pretty(&persisted).expect("serialize persisted mapping");
        let roundtrip: HashMap<String, String> =
            serde_json::from_str(&serialized).expect("deserialize persisted mapping");

        assert_eq!(
            roundtrip.get("active-thread"),
            Some(&"session-active".to_string())
        );
        assert_eq!(
            roundtrip.get("suspended-thread"),
            Some(&"session-suspended".to_string())
        );
    }
}

#[cfg(all(test, unix))]
mod config_option_tests {
    use super::SessionPool;
    use crate::acp::connection::mock_agent;
    use crate::config::AgentConfig;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    fn pool(
        dir: &std::path::Path,
        set_cfg_reply: &str,
        require_meta: bool,
        meta: Option<serde_json::Value>,
        strict: bool,
    ) -> SessionPool {
        pool_with_prompt(dir, set_cfg_reply, require_meta, meta, strict, false)
    }

    fn pool_with_prompt(
        dir: &std::path::Path,
        set_cfg_reply: &str,
        require_meta: bool,
        meta: Option<serde_json::Value>,
        strict: bool,
        prompt_ok: bool,
    ) -> SessionPool {
        let agent = AgentConfig {
            command: "sh".into(),
            args: mock_agent::args(mock_agent::script_with_prompt(
                set_cfg_reply,
                require_meta,
                prompt_ok,
            )),
            working_dir: "/tmp".into(),
            env: HashMap::new(),
            inherit_env: vec![],
            command_explicit: true,
            session_new_meta: meta,
            session_load_meta: None,
            system_prompt: String::new(),
        };
        SessionPool::new_in(
            agent,
            1,
            60,
            HashMap::from([("mode".to_string(), "e2e".to_string())]),
            dir.to_path_buf(),
        )
        .with_strict_default_config_options(strict)
    }

    #[tokio::test]
    async fn mismatch_is_ignored_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let p = pool(
            dir.path(),
            &mock_agent::mode_reply("vibe"),
            false,
            None,
            false,
        );
        assert!(p.get_or_create("t", None).await.is_ok());
    }

    #[tokio::test]
    async fn strict_mismatch_fails_session_creation() {
        let dir = tempfile::tempdir().unwrap();
        let p = pool(
            dir.path(),
            &mock_agent::mode_reply("vibe"),
            false,
            None,
            true,
        );
        let err = p.get_or_create("t", None).await.unwrap_err().to_string();
        assert!(err.contains("was not applied"), "{err}");
        assert!(err.contains("`e2e`") && err.contains("`vibe`"), "{err}");
        assert!(p.state.read().await.active.is_empty());
    }

    #[tokio::test]
    async fn strict_match_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let p = pool(
            dir.path(),
            &mock_agent::mode_reply("e2e"),
            false,
            None,
            true,
        );
        assert!(p.get_or_create("t", None).await.is_ok());
    }

    #[tokio::test]
    async fn strict_response_without_options_fails_session_creation() {
        let dir = tempfile::tempdir().unwrap();
        let reply = r#"{"jsonrpc":"2.0","id":3,"result":{}}"#;
        let p = pool(dir.path(), reply, false, None, true);
        let err = p.get_or_create("t", None).await.unwrap_err().to_string();
        assert!(err.contains("did not report the `mode` option"), "{err}");
        assert!(p.state.read().await.active.is_empty());
    }

    #[tokio::test]
    async fn strict_response_lacking_the_requested_option_fails_session_creation() {
        let dir = tempfile::tempdir().unwrap();
        let reply = r#"{"jsonrpc":"2.0","id":3,"result":{"configOptions":[{"type":"select","id":"model","name":"Model","currentValue":"x","options":[]}]}}"#;
        let p = pool(dir.path(), reply, false, None, true);
        let err = p.get_or_create("t", None).await.unwrap_err().to_string();
        assert!(err.contains("did not report the `mode` option"), "{err}");
    }

    #[tokio::test]
    async fn non_strict_response_without_options_is_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let reply = r#"{"jsonrpc":"2.0","id":3,"result":{}}"#;
        let p = pool(dir.path(), reply, false, None, false);
        assert!(p.get_or_create("t", None).await.is_ok());
    }

    #[tokio::test]
    async fn strict_error_response_fails_session_creation() {
        let dir = tempfile::tempdir().unwrap();
        let reply = r#"{"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"bad"}}"#;
        let p = pool(dir.path(), reply, false, None, true);
        let err = p.get_or_create("t", None).await.unwrap_err().to_string();
        assert!(err.contains("failed to set default config option"), "{err}");
    }

    #[tokio::test]
    async fn non_strict_error_response_is_only_a_warning() {
        let dir = tempfile::tempdir().unwrap();
        let reply = r#"{"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"bad"}}"#;
        let p = pool(dir.path(), reply, false, None, false);
        assert!(p.get_or_create("t", None).await.is_ok());
    }

    #[tokio::test]
    async fn session_new_meta_is_sent_when_configured() {
        let dir = tempfile::tempdir().unwrap();
        let meta = serde_json::json!({"kiro": {"settings": {"workflows": {"enabled": true}}}});
        let reply = mock_agent::mode_reply("e2e");
        // The mock refuses session/new without the meta.
        let with = pool(dir.path(), &reply, true, Some(meta), true);
        assert!(with.workflows_enabled());
        assert!(with.get_or_create("t", None).await.is_ok());
        let dir2 = tempfile::tempdir().unwrap();
        let without = pool(dir2.path(), &reply, true, None, true);
        assert!(!without.workflows_enabled());
        assert!(without.get_or_create("t", None).await.is_err());
    }

    /// The mock resumes `s-0` only when `session/load` carries `"roots":["/r"]`, and otherwise
    /// refuses, which starts the new session `s-1` (refused in turn if it carries that).
    async fn resumed_session(session_load_meta: Option<serde_json::Value>) -> String {
        let script = r#"while IFS= read -r l; do
case "$l" in
*'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"agentInfo":{"name":"mock"},"agentCapabilities":{"loadSession":true}}}';;
*'"method":"session/load"'*'"roots":["/r"]'*) echo '{"jsonrpc":"2.0","id":2,"result":{}}';;
*'"method":"session/load"'*) echo '{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"missing _meta"}}';;
*'"method":"session/new"'*'"roots":["/r"]'*) echo '{"jsonrpc":"2.0","id":3,"error":{"code":-32000,"message":"unexpected _meta"}}';;
*'"method":"session/new"'*) echo '{"jsonrpc":"2.0","id":3,"result":{"sessionId":"s-1"}}';;
esac
done"#;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("thread_map.json"), r#"{"t":"s-0"}"#).unwrap();
        let agent = AgentConfig {
            command: "sh".into(),
            args: mock_agent::args(script.to_string()),
            working_dir: "/tmp".into(),
            session_load_meta,
            ..Default::default()
        };
        let pool = SessionPool::new_in(agent, 1, 60, HashMap::new(), dir.path().to_path_buf());
        pool.get_or_create("t", None).await.unwrap();
        let state = pool.state.read().await;
        let conn = state.active["t"].lock().await;
        conn.acp_session_id.clone().unwrap()
    }

    /// fork: the conversation a mock agent begins (`s-1`) or resumes (`s-0`) once it is told `system_prompt` the way ACP has
    /// it, `untold` for one that isn't told anything. `takes` is whether the agent says it takes a system prompt.
    async fn told(saved: &str, system_prompt: &str, takes: bool) -> anyhow::Result<String> {
        let script = r#"while IFS= read -r l; do
case "$l" in
*'"method":"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"agentInfo":{"name":"mock"},"agentCapabilities":{"loadSession":true,"sessionCapabilities":{TAKES}}}}';;
*'"systemPrompt":{"content":[{"text":"Be brief.","type":"text"}],"mode":"append"}'*) case "$l" in
  *'"method":"session/load"'*) echo '{"jsonrpc":"2.0","id":2,"result":{}}';;
  *) echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"s-1"}}';; esac;;
*'"systemPrompt"'*) echo '{"jsonrpc":"2.0","id":2,"error":{"code":-32602,"message":"another shape"}}';;
*'"method":"session/new"'*) echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"untold"}}';;
esac
done"#;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("thread_map.json"), saved).unwrap();
        let agent = AgentConfig {
            command: "sh".into(),
            args: mock_agent::args(script.replace("TAKES", if takes { r#""systemPrompt":{}"# } else { "" })),
            working_dir: "/tmp".into(),
            system_prompt: system_prompt.into(),
            ..Default::default()
        };
        let pool = SessionPool::new_in(agent, 1, 60, HashMap::new(), dir.path().to_path_buf());
        pool.get_or_create("t", None).await?;
        let state = pool.state.read().await;
        let conn = state.active["t"].lock().await;
        Ok(conn.acp_session_id.clone().unwrap())
    }

    #[tokio::test]
    async fn system_prompt_goes_with_a_conversation_as_it_begins_and_as_it_is_resumed() {
        assert_eq!(told("{}", "Be brief.", true).await.unwrap(), "s-1");
        assert_eq!(told(r#"{"t":"s-0"}"#, "Be brief.", true).await.unwrap(), "s-0");
        assert_eq!(told("{}", "", true).await.unwrap(), "untold");
    }

    #[tokio::test]
    async fn system_prompt_is_an_error_with_an_agent_that_takes_none_rather_than_lost() {
        let lost = told("{}", "Be brief.", false).await.unwrap_err().to_string();
        assert!(lost.contains("system_prompt") && lost.contains("mock"), "{lost}");
        assert_eq!(told("{}", "", false).await.unwrap(), "untold");
    }

    #[tokio::test]
    async fn session_load_meta_is_sent_when_configured() {
        let meta = serde_json::json!({"roots": ["/r"]});
        assert_eq!(resumed_session(Some(meta)).await, "s-0");
        assert_eq!(resumed_session(None).await, "s-1");
    }

    /// fork: a pool over an agent that begins and resumes every conversation on its own model (`own`, shown as `Own`) and
    /// effort, as Antigravity does, refuses the model `gone`, says yes to `kept` and keeps its own, and writes what it is
    /// asked to `asked`.
    fn options_pool(dir: &std::path::Path, options: &[(&str, &str)]) -> SessionPool {
        let script = r#"model=own effort=medium
say() { printf '{"jsonrpc":"2.0","id":%s,%s}\n' "$id" "$1"; }
has() { printf '"configOptions":[{"type":"select","id":"model","name":"Model","currentValue":"%s","options":[{"value":"own","name":"Own"}]},{"type":"select","id":"reasoning_effort","name":"Effort","currentValue":"%s","options":[]}]' "$model" "$effort"; }
of() { printf %s "$l" | sed "s/.*\"$1\":\"\([^\"]*\)\".*/\1/"; }
while IFS= read -r l; do
id=$(printf %s "$l" | sed 's/.*"id":\([0-9]*\).*/\1/')
case "$l" in
*'"method":"initialize"'*) [ ! -e "$ASKED.slow" ] || sleep 2; say '"result":{"agentInfo":{"name":"mock"},"agentCapabilities":{"loadSession":true}}';;
*'"method":"session/new"'*) echo new >> "$ASKED"; say "\"result\":{\"sessionId\":\"s-1\",$(has)}";;
*'"method":"session/load"'*) echo "load $(of sessionId)" >> "$ASKED"; say "\"result\":{$(has)}";;
*'"method":"session/set_config_option"'*) v=$(of value); echo "$(of configId)=$v" >> "$ASKED"
  case "$v $(of configId)" in
  gone*) say '"error":{"code":-32602,"message":"Invalid params"}'; continue;;
  kept*) ;;
  *' model') model=$v;;
  *) effort=$v;;
  esac
  say "\"result\":{$(has)}";;
*'"method":"session/prompt"'*) echo prompt >> "$ASKED"; say '"result":{"stopReason":"end_turn"}';;
esac
done"#;
        let asked = dir.join("asked").display().to_string();
        let agent = AgentConfig {
            command: "sh".into(),
            args: mock_agent::args(script.to_string()),
            working_dir: "/tmp".into(),
            env: HashMap::from([("ASKED".to_string(), asked)]),
            ..Default::default()
        };
        let options = options.iter().map(|(id, value)| (id.to_string(), value.to_string()));
        SessionPool::new_in(agent, 4, 60, HashMap::new(), dir.to_path_buf())
            .with_session_options(options.collect())
    }

    /// fork: what the agent in `dir` was asked since this was last called.
    fn asked(dir: &std::path::Path) -> Vec<String> {
        let log = dir.join("asked");
        let lines = std::fs::read_to_string(&log).unwrap_or_default();
        let _ = std::fs::remove_file(log);
        lines.lines().map(String::from).collect()
    }

    #[tokio::test]
    async fn session_options_are_given_as_a_conversation_begins_and_as_it_is_resumed() {
        let dir = tempfile::tempdir().unwrap();
        // The effort second, whatever order they are given in: it has to be one of that model's.
        let begun = options_pool(dir.path(), &[("reasoning_effort", "high"), ("model", "big")]);
        assert!(begun.get_or_create("t", None).await.unwrap());
        assert_eq!(asked(dir.path()), ["new", "model=big", "reasoning_effort=high"]);
        begun.shutdown().await;
        // Resumed on the agent's own ones, and given only what it has otherwise.
        let resumed = options_pool(dir.path(), &[("reasoning_effort", "medium"), ("model", "small")]);
        assert!(!resumed.get_or_create("t", None).await.unwrap());
        assert_eq!(asked(dir.path()), ["load s-1", "model=small"]);
        resumed.shutdown().await;
        // Its own model, by the name it shows for it, is what it is on.
        let own = options_pool(dir.path(), &[("model", "Own")]);
        assert!(!own.get_or_create("t", None).await.unwrap());
        assert_eq!(asked(dir.path()), ["load s-1"]);
    }

    #[tokio::test]
    async fn one_at_work_makes_no_room_though_it_was_idle_while_the_new_ones_agent_started() {
        let dir = tempfile::tempdir().unwrap();
        let pool = options_pool(dir.path(), &[]);
        for thread in ["a", "b", "c", "d"] {
            pool.get_or_create(thread, None).await.unwrap();
        }
        std::fs::write(dir.path().join("asked.slow"), "").unwrap();
        let ends = std::sync::Arc::new(tokio::sync::Notify::new());
        let end = ends.clone();
        let at_work = async {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            pool.with_connection("a", |_| Box::pin(async move { Ok(end.notified().await) })).await
        };
        let begins = async {
            let made = pool.get_or_create("e", None).await;
            ends.notify_one();
            made
        };
        let (made, turn) = tokio::join!(begins, at_work);
        assert!(made.unwrap() && turn.is_ok());
        let mut left: Vec<_> = pool.state.read().await.active.keys().cloned().collect();
        left.sort();
        assert_eq!(left, ["a", "c", "d", "e"]);
    }

    #[tokio::test]
    async fn a_conversation_goes_on_as_the_threads_it_is_moved_to() {
        let dir = tempfile::tempdir().unwrap();
        let pool = options_pool(dir.path(), &[]);
        assert!(pool.get_or_create("discord:wake-1", None).await.unwrap());
        pool.move_session("discord:wake-1", "discord:7").await;
        assert!(!pool.get_or_create("discord:7", None).await.unwrap());
        // What is there already stays.
        assert!(pool.get_or_create("discord:wake-2", None).await.unwrap());
        pool.move_session("discord:wake-2", "discord:7").await;
        assert!(!pool.get_or_create("discord:wake-2", None).await.unwrap());
        pool.discard_session("discord:wake-2").await.unwrap();
        pool.shutdown().await;
        // Also once OpenAB is started again, and nothing goes by the other name any more.
        let again = options_pool(dir.path(), &[]);
        assert!(!again.get_or_create("discord:7", None).await.unwrap());
        assert!(again.get_or_create("discord:wake-1", None).await.unwrap());
        assert_eq!(asked(dir.path()), ["new", "new", "load s-1", "new"]);
    }

    #[tokio::test]
    async fn a_session_option_the_agent_does_not_take_is_never_a_prompt_and_leaves_out_those_after_it() {
        // Refused, or answered with a yes while it keeps its own.
        for model in ["gone", "kept"] {
            let dir = tempfile::tempdir().unwrap();
            let pool = options_pool(dir.path(), &[("model", model), ("reasoning_effort", "high")]);
            pool.get_or_create("t", None).await.unwrap();
            assert_eq!(asked(dir.path()), ["new".to_string(), format!("model={model}")]);
        }
        // Nor is one it doesn't offer asked for, as a model without efforts.
        let dir = tempfile::tempdir().unwrap();
        let unknown = options_pool(dir.path(), &[("thought_level", "high")]);
        unknown.get_or_create("t", None).await.unwrap();
        assert_eq!(asked(dir.path()), ["new"]);
    }

    /// fork: the keys to OpenAB's own tools that are out, each with the channel it is for.
    #[derive(Default)]
    struct Keys(std::sync::Mutex<(usize, BTreeMap<String, String>)>);

    impl super::SessionTokenRegistrar for Keys {
        fn mint(&self, channel: &str) -> String {
            let mut its = self.0.lock().unwrap();
            its.0 += 1;
            let key = format!("key-{}", its.0);
            its.1.insert(key.clone(), channel.to_string());
            key
        }
        fn revoke(&self, key: &str) {
            self.0.lock().unwrap().1.remove(key);
        }
    }

    impl Keys {
        fn out(&self) -> Vec<String> {
            self.0.lock().unwrap().1.iter().map(|(key, channel)| format!("{key} for {channel}")).collect()
        }
    }

    /// fork: a pool with tools of OpenAB's own, over an agent that takes an MCP server by HTTP if `http`, writes what it is
    /// asked to `asked`, and refuses to begin a conversation while there is an `asked.shut`.
    fn tools_pool(dir: &std::path::Path, max: usize, hung_secs: u64, http: bool) -> (SessionPool, Arc<Keys>) {
        let script = r#"while IFS= read -r l; do
id=$(printf %s "$l" | sed 's/.*"id":\([0-9]*\).*/\1/')
say() { printf '{"jsonrpc":"2.0","id":%s,%s}\n' "$id" "$1"; }
printf '%s\n' "$l" >> "$ASKED"
case "$l" in
*'"method":"initialize"'*) say '"result":{"agentInfo":{"name":"mock"},"agentCapabilities":{"loadSession":true,"mcpCapabilities":{"http":HTTP}}}';;
*'"method":"session/new"'*) if [ -e "$ASKED.shut" ]; then say '"error":{"code":-1,"message":"shut"}'; else say '"result":{"sessionId":"s-1"}'; fi;;
*'"method":"session/load"'*) say '"result":{}';;
esac
done"#;
        let agent = AgentConfig {
            command: "sh".into(),
            args: mock_agent::args(script.replace("HTTP", if http { "true" } else { "false" })),
            working_dir: "/tmp".into(),
            env: HashMap::from([("ASKED".to_string(), dir.join("asked").display().to_string())]),
            ..Default::default()
        };
        let keys = Arc::new(Keys::default());
        let tools = super::Tools { url: "http://127.0.0.1:9/mcp".into(), keys: keys.clone() };
        let pool = SessionPool::new_in(agent, max, hung_secs, HashMap::new(), dir.to_path_buf());
        (pool.with_tools(Some(tools)), keys)
    }

    /// fork: the keys the agent in `dir` was told of since this was last called, a list for each conversation, and that the
    /// rest is as ACP has it.
    fn told_keys(dir: &std::path::Path) -> Vec<Vec<String>> {
        let told = asked(dir).into_iter().map(|line| serde_json::from_str::<serde_json::Value>(&line).unwrap());
        told.filter_map(|asked| asked["params"].get("mcpServers").cloned())
            .map(|servers| {
                let servers = servers.as_array().unwrap().clone();
                servers.into_iter().map(|mut server| {
                    let key = server["headers"][0]["value"].take();
                    let rest = serde_json::json!({
                        "type": "http", "name": "solocrew", "url": "http://127.0.0.1:9/mcp",
                        "headers": [{"name": "Authorization", "value": null}],
                    });
                    assert_eq!(server, rest);
                    key.as_str().unwrap().strip_prefix("Bearer ").unwrap().to_string()
                })
                .collect()
            })
            .collect()
    }

    #[tokio::test]
    async fn a_conversation_is_told_of_the_tools_with_a_key_for_its_channel_also_when_it_is_resumed() {
        let dir = tempfile::tempdir().unwrap();
        let (pool, keys) = tools_pool(dir.path(), 8, 60, true);
        pool.get_or_create("discord:7", None).await.unwrap();
        // A schedule's, which says where it reports, and one that doesn't.
        pool.get_or_create_in("discord:wake-1", None, Some("5")).await.unwrap();
        pool.get_or_create("discord:wake-2", None).await.unwrap();
        // Whatever isn't in a Discord channel.
        for elsewhere in ["slack:7", "discord:", "ambient:discord:7", "7"] {
            pool.get_or_create(elsewhere, None).await.unwrap();
        }
        let none = Vec::<String>::new();
        assert_eq!(
            told_keys(dir.path()),
            [vec!["key-1".to_string()], vec!["key-2".into()], none.clone(), none.clone(), none.clone(), none.clone(), none]
        );
        assert_eq!(keys.out(), ["key-1 for 7", "key-2 for 5"]);
        // The thread its report is posted in goes on with the key it has.
        pool.move_session("discord:wake-1", "discord:8").await;
        pool.discard_session("discord:wake-1").await.unwrap();
        assert_eq!(keys.out(), ["key-1 for 7", "key-2 for 5"]);
        pool.shutdown().await;
        assert_eq!(keys.out(), [""; 0]);
        let (again, keys) = tools_pool(dir.path(), 8, 60, true);
        assert!(!again.get_or_create("discord:8", None).await.unwrap(), "resumed");
        assert_eq!(told_keys(dir.path()), [["key-1"]]);
        assert_eq!(keys.out(), ["key-1 for 8"]);
        assert!(again.has_tools());
    }

    #[tokio::test]
    async fn a_key_is_taken_back_however_its_conversation_ends() {
        let dir = tempfile::tempdir().unwrap();
        let (pool, keys) = tools_pool(dir.path(), 1, 0, true);
        let begin = |thread: &'static str| pool.get_or_create(thread, None);
        begin("discord:1").await.unwrap();
        pool.reset_session("discord:1").await.unwrap();
        assert_eq!(keys.out(), [""; 0], "reset");
        begin("discord:1").await.unwrap();
        begin("discord:2").await.unwrap();
        assert_eq!(keys.out(), ["key-3 for 2"], "another took its place");
        pool.cleanup_idle(0).await;
        assert_eq!(keys.out(), [""; 0], "idle");
        // Its agent died, and was started again.
        begin("discord:1").await.unwrap();
        let pgid = pool.state.read().await.pgids["discord:1"];
        unsafe { libc::kill(-pgid, libc::SIGKILL) };
        let conn = pool.state.read().await.active["discord:1"].clone();
        while conn.lock().await.alive() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(conn);
        begin("discord:1").await.unwrap();
        assert_eq!(keys.out(), ["key-5 for 1"], "died");
        // Stuck, and so still held by its turn.
        let conn = pool.state.read().await.active["discord:1"].clone();
        let stuck = conn.lock().await;
        stuck.activity.set_in_flight(true);
        pool.cleanup_idle(3600).await;
        assert_eq!(keys.out(), [""; 0], "hung");
        drop(stuck);
        // It never began.
        std::fs::write(dir.path().join("asked.shut"), "").unwrap();
        assert!(begin("discord:3").await.is_err());
        assert_eq!(keys.out(), [""; 0], "never began");
        assert_eq!(keys.0.lock().unwrap().0, 6);
    }

    #[tokio::test]
    async fn an_agent_that_takes_no_server_by_http_is_told_of_none() {
        let dir = tempfile::tempdir().unwrap();
        let (pool, _) = tools_pool(dir.path(), 4, 60, false);
        assert!(pool.has_tools(), "not known yet");
        pool.get_or_create("discord:7", None).await.unwrap();
        assert_eq!(told_keys(dir.path()), [Vec::<String>::new()]);
        assert!(!pool.has_tools());
        assert!(!options_pool(dir.path(), &[]).has_tools());
    }

    #[tokio::test]
    async fn strict_error_is_not_masked_by_a_successful_slash_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let reply = r#"{"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"bad"}}"#;
        // The fallback prompt (id 4) succeeds, yet strict mode must still fail.
        let strict = pool_with_prompt(dir.path(), reply, false, None, true, true);
        let err = strict
            .get_or_create("t", None)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("failed to set default config option"), "{err}");
        // Non-strict keeps the legacy fallback behaviour.
        let dir2 = tempfile::tempdir().unwrap();
        let lenient = pool_with_prompt(dir2.path(), reply, false, None, false, true);
        assert!(lenient.get_or_create("t", None).await.is_ok());
    }
}
