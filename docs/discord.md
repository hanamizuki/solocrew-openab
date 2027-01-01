# Discord Guide

Complete guide to setting up, configuring, and running OpenAB with Discord.

## Bot Setup

### 1. Create a Discord Application

1. Go to the [Discord Developer Portal](https://discord.com/developers/applications)
2. Click **New Application**
3. Give it a name (e.g. `AgentBroker`) and click **Create**

### 2. Enable Gateway Intents

1. In your application, go to the **Bot** tab (left sidebar)
2. Scroll down to **Privileged Gateway Intents**
3. Enable **Message Content Intent**
4. Enable **Server Members Intent** (recommended)
5. Click **Save Changes**

### 3. Get the Bot Token

1. Still on the **Bot** tab, click **Reset Token**
2. Copy the token — you'll need this for `DISCORD_BOT_TOKEN`
3. Keep this token secret. If it leaks, reset it immediately

### 4. Set Bot Permissions

1. Go to **OAuth2** → **URL Generator** (left sidebar)
2. Under **Scopes**, check `bot`
3. Under **Bot Permissions**, check:
   - Send Messages
   - Send Messages in Threads
   - Create Public Threads
   - Read Message History
   - Add Reactions
   - Manage Messages
4. Copy the generated URL at the bottom

### 5. Invite the Bot to Your Server

1. Open the URL from step 4 in your browser
2. Select the server you want to add the bot to
3. Click **Authorize**

### 6. Get the Channel ID

1. In Discord, go to **User Settings** → **Advanced** → enable **Developer Mode**
2. Right-click the channel where you want the bot to respond
3. Click **Copy Channel ID**
4. Use this ID in `allowed_channels` in your config

### 7. Get Your User ID (optional)

1. Make sure **Developer Mode** is enabled (see step 6)
2. Right-click your own username (in a message or the member list)
3. Click **Copy User ID**
4. Use this ID in `allowed_users` to restrict who can interact with the bot

---

## Configuration Reference

> 📖 Full config options with defaults: [docs/config-reference.md](config-reference.md#discord)

```toml
[discord]
bot_token = "${DISCORD_BOT_TOKEN}"
allowed_channels = ["123456789"]      # channel ID allowlist (empty = all)
allowed_users = ["987654321"]         # user ID allowlist (empty = all)
allow_bot_messages = "off"            # off | mentions | all
allow_user_messages = "multibot-mentions"      # multibot-mentions | involved | mentions
trusted_bot_ids = []                  # bot user IDs allowed through (empty = any)
home_channels = []                    # channels answered without @mention (see Home Channels)
home_reply = "thread"                 # thread | channel
member_thread_channels = []           # threads answered while the bot is a member (see Member Threads and New Threads)
new_thread_channels = []              # channels whose new threads' first messages are answered
```

### `allowed_channels` / `allowed_users`

| `allowed_channels` | `allowed_users` | Result |
|---|---|---|
| empty | empty | All users, all channels (default) |
| set | empty | Only these channels, all users |
| empty | set | All channels, only these users |
| set | set | **AND** — must be in allowed channel AND allowed user |

- Empty `allowed_users` (default) = no user filtering
- Denied users get a 🚫 reaction and no reply, or nothing at all with [`owner_bots`](#the-owners-other-bots)

### `allow_bot_messages`

Controls whether the bot processes messages from other Discord bots.

| Value | Behavior | Loop risk |
|---|---|---|
| `"off"` (default) | Ignore all bot messages | None |
| `"mentions"` | Only process bot messages that @mention this bot | Very low |
| `"all"` | Process all bot messages (capped at 10 consecutive) | Mitigated by turn cap |

The bot's own messages are always ignored regardless of this setting.

### `allow_user_messages`

Controls whether the bot requires @mention in threads.

| Value | Behavior |
|---|---|
| `"involved"` | Respond in threads the bot owns or has participated in without @mention. Main channel always requires @mention. |
| `"mentions"` | Always require @mention, even in the bot's own threads. |
| `"multibot-mentions"` (default) | Same as `involved` in single-bot threads. In threads where other bots have also posted, requires @mention — prevents all bots from responding to every message. This applies to the thread owner too: once another bot has posted in the thread, the owner also needs an @mention. |

> **Note:** The thread-owner rule in `"multibot-mentions"` describes current behavior. It is tracked in [#1566](https://github.com/openabdev/openab/issues/1566), which calls it a bug, so it may change.

#### Comparison

| Scenario | `involved` | `mentions` | `multibot-mentions` |
|---|---|---|---|
| Main channel (no @mention) | ❌ | ❌ | ❌ |
| Main channel (with @mention) | ✅ | ✅ | ✅ |
| Single-bot thread (no @mention) | ✅ | ❌ | ✅ |
| Single-bot thread (with @mention) | ✅ | ✅ | ✅ |
| Multi-bot thread (no @mention) | ✅ | ❌ | ❌ |
| Multi-bot thread (with @mention) | ✅ | ✅ | ✅ |

#### When to use which

- **`involved`** — Single-bot setup, or you want all bots to respond freely in shared threads.
- **`mentions`** — Strict control. Every message must explicitly @mention the bot. Best for high-traffic channels where accidental triggers are a concern.
- **`multibot-mentions`** — Multi-bot setup. Natural conversation in single-bot threads, explicit @mention control in multi-bot threads. Recommended for most multi-bot deployments.

### `trusted_bot_ids`

When `allow_bot_messages` is `"mentions"` or `"all"`, you can restrict which bots are allowed through:

```toml
trusted_bot_ids = ["123456789012345678"]  # only this bot's messages pass through
```

Empty (default) = any bot can pass through (subject to the mode check).

**Admission override:** A trusted bot that explicitly @mentions this bot bypasses the `allow_bot_messages` mode entirely — the mention is treated the same as a human @mention. This allows trusted bots to pull this bot into threads even when `allow_bot_messages = "off"`. Messages from trusted bots *without* @mention still follow normal gating.

### `allowed_role_ids`

Role IDs that trigger the bot, same as a direct @mention. This enables users to invoke multiple bots simultaneously with a single role mention (e.g. `@AllBots review this`).

```toml
allowed_role_ids = ["123456789012345678"]  # @mention this role = trigger the bot
```

Empty (default) = role mentions do not trigger the bot.

**Setup:**
1. Create a Discord role (e.g. `Bots` or `AllAgents`)
2. Assign the role to all bots you want to trigger together
3. Add the role's ID to each bot's `allowed_role_ids`
4. Users type `@RoleName <prompt>` to trigger all bots at once

> **Note:** If multiple bots share the same role, all will respond simultaneously. Use `multibot-mentions` mode if you want bots to require explicit @mention when other bots are already in the thread.

#### Interaction with `multibot-mentions` mode

When `allow_user_messages = "multibot-mentions"` is set alongside `allowed_role_ids`:

| Action | Result |
|--------|--------|
| `@Role review this` in a channel | All bots trigger (role mention = explicit mention) |
| Follow-up in the thread without @mention | No bot responds once more than one bot has posted in the thread, including the thread owner (multibot gate kicks in) |
| `@Bot follow up` in the thread | Only the mentioned bot responds |
| `@Role follow up` in the thread | All bots respond again |

This gives the best of both worlds: one role mention to summon all bots, but subsequent messages in the thread don't cause all bots to pile on. In a multi-bot thread, address each follow-up with an @mention of the bot (or role) you want to answer.

> **Note:** The owner-needs-@mention behavior above describes current behavior. It is tracked in [#1566](https://github.com/openabdev/openab/issues/1566), which calls it a bug, so it may change.

---

## @Mention Behavior

The bot responds to:

1. **Direct @mention** (`@BotUser`) — always works
2. **Role mention** (`@RoleName`) — only if the role ID is in `allowed_role_ids`
3. **Thread reply** — depends on `allow_user_messages` mode (no @mention needed in `involved` mode)
4. **Any message in a home channel** — from allowed users (see [Home Channels](#home-channels))
5. **Member threads and new threads' first messages** — from allowed users, in `member_thread_channels` and `new_thread_channels` (see [Member Threads and New Threads](#member-threads-and-new-threads))

```
✅ @AgentBroker hello           ← user mention, bot responds
✅ @AllBots hello               ← role mention, bot responds (if role in allowed_role_ids)
❌ @SomeOtherRole hello         ← role not in allowed_role_ids, bot ignores
```

The triggering role mention is stripped from the prompt sent to the agent (same as the bot's own user mention).

### User mention UIDs

When a user mentions another user (e.g. `@SomeUser`) in a message to the bot, the raw Discord mention `<@UID>` is preserved in the prompt sent to the LLM. This means:

- The LLM can copy `<@UID>` into its reply to produce a clickable Discord mention
- The bot's own mention is stripped (so the bot doesn't see itself being triggered)
- Triggering role mentions (in `allowed_role_ids`) are stripped
- Other role mentions are replaced with `@(role)` placeholder

To help the LLM know who each UID refers to, provide a UID→name mapping via system prompt or context entry (see [Multi-Bot Setup](#multi-bot-setup) below).

---

### Replies

Words like "not this one" say little without the message they answer. To have a reply tell the agent which one that is:

```toml
[discord]
reply_context = true   # default: false
```

`<sender_context>` then has these beside the sender's fields:

| Field | Meaning |
|---|---|
| `in_reply_to` | ID of the message it answers. |
| `in_reply_to_role` | The author’s label when a new session reads thread history with `talkers` enabled. A reply without a history page is unchanged. |
| `in_reply_to_user` | Username of its author, or `you` for the bot's own. |
| `in_reply_to_user_id` | ID of its author; `receiver_id` for the bot's own. |
| `in_reply_to_text` | How it begins: up to 200 characters on one line, or `(attachment)` for one that has only files. |

That message may be from someone the bot doesn't answer, such as another bot. For a deleted message only the ID remains, along with the Other label when a history page is labeled. Messages the bot reads in [ambient mode](ambient.md) have none of these.

---

## Thread Behavior

When you @mention the bot in a channel, it creates a **thread** from your message and responds there. After that:

- **`multibot-mentions` mode (default):** just type in single-bot threads — no @mention needed; in multi-bot threads, @mention required
- **`involved` mode:** just type in the thread — no @mention needed
- **`mentions` mode:** @mention required for every message, even in threads

Each thread gets its own agent session. Sessions are cleaned up after `session_ttl_hours` (default: 24h).

### Order

With messages handled one by one (`message_processing_mode = "per-message"`, the default), what people say in one channel, thread or DM reaches the agent in the order they said it, also when several messages come at once or an earlier one has a file to fetch. Each waits ten seconds at most for the one before it, or 70 where that one has files. Another bot's messages go in order among themselves, and messages that each get a thread of their own don't wait for each other. When all of `[pool] max_sessions` are at work, a message in another thread or DM waits until one is done. `/reset` drops what was said before it and still waits, and so does `/cancel` while the agent has none of it.

### Thread history for new sessions

A new session starts with only the message that triggered it, so a bot @mentioned in a thread or forum post it has no session for answers without the conversation it was pulled into. So does one that begins anew in its home channel or a DM. To give it that conversation:

```toml
[discord]
thread_history_messages = 20          # 0 (default) = off, at most 100
thread_history_message_chars = 1000   # the default: of each message
thread_history_chars = 8000           # the default: of all of them
thread_history_more = "Read them with your tool: channel {channel}, before message {before}."   # default: nothing
```

OpenAB then reads the last 100 messages posted before the triggering one and puts up to that many, oldest first, in one text block in front of it, laid out like `/export-thread` (author, `[bot]` marker, author ID, timestamp, text, attachment links). Joins, renames, pins and other notices are left out. A forum post's opening message is included when it is within the limit. So is the channel message a thread was started from, but only when that channel is allowed too (`allow_all_channels`, or the parent channel in `allowed_channels`) or is an ambient channel. Of a message’s text the first `thread_history_message_chars` characters are told, and of all messages the newest that fit in `thread_history_chars`. A note says how many older ones were left out (of the last 100 messages: `at least` when there may be more), followed by `thread_history_more`, with `{guild}` (`@me` in a DM), `{channel}` and `{before}` (the ID of the oldest message told, or of the triggering one when none fits) filled in. Mentioning the bot on its own is then enough: the earlier messages are the turn's content.

- Only a new session gets the block, where the bot answers in the place it was written to: a thread or forum post, a home channel with `home_reply = "channel"`, or a DM. A place that already has a session (active or resumable) and a thread the bot creates for a message get none. After `/reset` the place has no session, so its next message gets the block again, after a [typed](#typed-commands) one with only what was said since (or since a `/clear`, which a SoloCrew bot takes while it runs on Claude Code).
- If reading fails, the message is sent without the block and a warning is logged. Without the **Read Message History** permission Discord returns no messages, so there is no block.
- With `talkers` enabled, the opening note tells the agent to treat history as background and follow the current request. If the caller only mentions the bot, it refers to the latest earlier message from that same sender. Messages from anyone else remain background. Each line of message content starts with `> `, including blank lines and attachment descriptions. Only the header carries the author’s label. Thread starters use their original author.
- Owner identifies a person in `allowed_users`. Allowed covers other users the bot listens to by name, role or open access, and the bot itself. With `owner_bots` on, another bot requires confirmation of the same owner and a positive requester check. With it off, `trusted_bot_ids` identifies trusted bots. Other covers everyone else, including unknown authors.
- The page and its reply preview share five seconds for author lookups. Requests for other bots are checked per message. A failed lookup, including HTTP 404, or an expired deadline gives the message the Other label. Its text stays in the history.
- Without `talkers`, history and replies keep their original format.
- Only the default `per-message` dispatch mode supports it: with `per-thread` or `per-lane`, OpenAB refuses the config.

### Forum post guidelines

A forum's post guidelines (Discord keeps them as the channel's topic) say how its posts should be written. To have the agent write by them:

```toml
[discord]
forum_guidelines = true   # default: false
```

The first message of a post's session then goes to the agent with the guidelines in front of it. OpenAB reads the forum at each message in a post, so once they change, the next message brings the new ones, and once they are removed it says so.

- They reach the agent as a JSON string in `<forum_guidelines>`, with a note saying that whoever manages the forum wrote them, that they are only about how posts there are written, and that they neither ask for anything else nor allow it. What the person the agent works for says comes first.
- A session is told once. After a restart of OpenAB it is told once more, as a new one is after `/reset`. One that couldn't be resumed is told with the message after the one that began it anew.
- What OpenAB doesn't know, it doesn't tell: that the agent's CLI compacted a long conversation by itself, or that a forum lost its guidelines while OpenAB was stopped.
- [Ambient](ambient.md) messages and [mapped reactions](reactions.md) bring none.
- When the forum can't be read within five seconds, the message goes on without them, a warning is logged, and the next message tries again.
- Threads of other channels get nothing: their channel's topic is no guidelines.

---

## Home Channels

A bot can have channels of its own, where it answers without being @mentioned, the way it does in DMs:

```toml
[discord]
allowed_users = ["987654321"]           # who the bot answers
home_channels = ["123456789012345678"]  # default: none
home_reply = "thread"                   # "thread" (default) or "channel"
```

In a home channel, in its threads and, for a forum, in its posts:

- A message from an allowed user (`allowed_users` / `allow_all_users`) is answered whether or not it @mentions the bot. `allow_user_messages` doesn't apply there, so other bots having posted in a thread don't make the user mention the bot either.
- A message from anyone else is ignored, without the 🚫 reaction, since it wasn't addressed to the bot. One that @mentions the bot is denied, as anywhere else. With `allowed_users` empty and `allow_all_users` unset, every user is answered, so list the users the bot should talk to.
- Bot messages follow `allow_bot_messages`, `trusted_bot_ids` and `max_bot_turns`, as anywhere else.
- Discord's own notices there (a thread created or renamed, a pin) are ignored.

`home_reply` decides where a message posted in the home channel itself is answered. Messages in its threads and forum posts are always answered there.

| `home_reply` | Answer | Session |
|---|---|---|
| `"thread"` (default) | In a new thread from the message, as an @mention elsewhere is | One per thread |
| `"channel"` | In the channel itself, no thread | One for the whole channel, as in a DM |

With `"channel"`, a `[[title:...]]` directive on the first message of a session titles the channel itself, if the bot may rename it.

Home channels are allowed like `allowed_channels` (threads and forum posts by their parent), but they don't count toward the `allow_all_channels` auto-detection: with no `allowed_channels`, the bot still answers @mentions in every channel. Set `allow_all_channels = false` to keep it to its home channels.

A channel can't be both a home channel and an [ambient](#ambient-mode) channel; such a config is refused at startup. A thread listed in `home_channels` under an ambient channel is a home thread, not an ambient one. If several bots list the same home channel, each of them answers every message there.

---

## Member Threads and New Threads

Some forums work like a queue: a bot takes every new post, and whoever a post is assigned to, added as a member of its thread, gets every message in it. Two lists of channel IDs (default: none) make the bot answer such messages without an @mention:

```toml
[discord]
allowed_users = ["987654321"]                     # who the bot answers
allow_user_messages = "mentions"                  # see below
member_thread_channels = ["123456789012345678"]   # every message, while the bot is a member of the thread
new_thread_channels = ["123456789012345678"]      # the first message of each new thread or post
```

- **`member_thread_channels`**: in a thread or forum post under one of these channels, a message is answered while the bot is a member of that thread. Discord's own notices there (someone added to the thread, a rename, a pin) are ignored.
- **`new_thread_channels`**: in these channels, the first message of a new thread is answered: in a forum or media channel, each post's opening message. In a text channel, Discord posts the message a thread is started from in the channel itself, before the thread exists, so that message follows the usual rules, as does every message of a thread created without one.

In both cases:

- Only users that `allowed_users` / `allow_all_users` admit are answered this way. A message from anyone else is ignored, without the 🚫 reaction, since it wasn't addressed to the bot; one that @mentions the bot is denied, as anywhere else.
- Bot messages follow `allow_bot_messages`, `trusted_bot_ids` and `max_bot_turns`, as anywhere else.
- The answer goes in the thread or post.
- Any other message follows the usual rules. A bot that has answered in a thread (a post's first message, say) is involved there, so `"involved"` and `"multibot-mentions"` keep it answering without a mention; with `"mentions"`, only membership, a new post and @mentions bring an answer. `allow_user_messages` applies to the whole `[discord]` section, so the bot then needs an @mention in every other thread too.

Membership is what the server reports: the bot is a member from when it is added to the thread (or joins it) until it is removed (or leaves). OpenAB follows the gateway's thread member events, which Discord sends for the bot's own membership with the `GUILDS` intent it already uses. When it has no answer from the last minute, it asks the server (`GET /channels/{thread}/thread-members/{bot}`; messages arriving at the same moment may each ask); if that check fails, the bot is treated as not a member. A new gateway session, which doesn't replay the events missed while disconnected, starts with no answers.

The queue needs a server that adds members only explicitly. Discord also adds anyone who sends a message in a thread to its members, so there the bot answers every message of any thread it has posted in under `member_thread_channels`, whatever `allow_user_messages` says, multi-bot threads included. On Discord, list such a channel for one bot only.

Both lists are allowed like `allowed_channels` (threads and forum posts by their parent), but they don't count toward the `allow_all_channels` auto-detection: with no `allowed_channels`, the bot still answers @mentions in every channel. Set `allow_all_channels = false` to keep it to these channels. A channel in either list can't also be an [ambient](#ambient-mode) channel; such a config is refused at startup.

---

## Ambient Mode

Ambient mode allows the bot to passively listen to configured channels and respond only when it has something valuable to add — without requiring @mentions. See [ambient.md](ambient.md) for full details.

```toml
[ambient]
enabled = true

[ambient.discord]
channels = ["1234567890"]   # Channel IDs to monitor (and their threads)
```

When enabled:
- Non-mention messages in listed channels are buffered and periodically sent to the LLM as a batch.
- If the LLM has nothing to add, it returns `[NO_REPLY]` (silently suppressed).
- **@mention always takes priority** — the ambient buffer is discarded and the mention gets an immediate response.

---

## Attachment Handling

By default, OpenAB converts Discord file attachments into content blocks for the agent.
To skip incoming messages that contain files, run `openab --text-only run -c config.toml`.
OpenAB skips the whole message, including any caption, before downloading files.
This also disables conversation tools for the process. Reply context, thread
history, and outgoing files keep their existing settings.

Supported types (checked in order):

| Type | Detection | Agent receives |
|------|-----------|----------------|
| Audio | MIME `audio/*` | Transcribed text via STT (if enabled) |
| Text files | Extension list (`.txt`, `.md`, `.json`, etc.) | File content inlined (up to 5 files, 1 MB total) |
| Images | MIME `image/*` or image extensions | Base64-encoded image block |
| Anything else, or what the rows above don't take | PDF, ZIP, Word, video; audio without STT, images over 10 MB, text over 512 KB, a sixth text file | One line with the path of the file on disk (or a URL, with a [filestore](filestore.md)) |

### Files on disk

What doesn't fit in the prompt is saved in `~/.openab/files/` and the agent gets one line:

```
[File: demo.mp4] video/mp4, 8421376 bytes, saved at /home/agent/.openab/files/1234567890-demo.mp4
```

- Only messages the bot takes have their files saved, for the user OpenAB runs as alone (`0600`).
- The name is the attachment's ID and the end of its own name, with anything but letters, digits, `.`, `_` and `-` replaced, so it can't leave the folder.
- A file over 25 MB, or one that can't be downloaded within a minute, isn't saved: the line then says why and gives the URL. With a [filestore](filestore.md), PDF, ZIP and the like go there first, by its own limit.
- What the same people say next in that chat waits for the files, 70 seconds at most.
- [Ambient](ambient.md) messages still go without their attachments.
- OpenAB doesn't delete them.

---

## Streaming

OpenAB uses **edit-streaming** on Discord — the reply is sent as one message and updated every 1.5 seconds as tokens arrive, giving a live typing effect.

While the agent is working and there is nothing to show yet, the bot displays Discord's **native typing indicator** (`POST /channels/{id}/typing`, re-sent every 8 seconds because the status lasts about 10 seconds). The reply message is created on the **first content** that arrives — a tool line or text — so there is no "…" placeholder sitting in the channel during the wait. Discord hides the typing indicator for a moment after the bot posts that message, then the message itself keeps updating.

This follows the shared `ChatAdapter` rule: an adapter that provides a native typing indicator (`start_typing`) streams without a placeholder; adapters without one keep the "…" placeholder so the wait phase still has a signal.

Streaming is decided **per-thread**, not globally:

| Thread state | Streaming |
|---|---|
| Single bot + human | ✅ ON — live edit updates |
| 2+ bots in thread | ❌ OFF — send-once to avoid edit interference |

When a second bot posts in a thread, streaming automatically switches off for that thread. This prevents multiple bots from editing the same message simultaneously, which causes visual glitches on Discord. The typing indicator stays on in both cases.

No configuration needed — this is automatic based on multibot detection.

---

## Multi-Bot Setup

Multiple bots can share the same Discord channel. Each bot only responds to its own @mentions.

### Helm example

```bash
helm install openab openab/openab \
  --set agents.kiro.discord.botToken="$BOT_A_TOKEN" \
  --set-string 'agents.kiro.discord.allowedChannels[0]=CHANNEL_ID' \
  --set agents.dealer.discord.botToken="$BOT_B_TOKEN" \
  --set-string 'agents.dealer.discord.allowedChannels[0]=CHANNEL_ID' \
  --set agents.dealer.discord.enabled=true \
  --set agents.dealer.command=kiro-cli \
  --set 'agents.dealer.args={acp,--trust-all-tools}'
```

### Known limitations

- **One thread per message:** when you @mention both bots in a single message, only the first bot creates a thread. The second bot's thread creation fails and the message is dropped. Workaround: @mention each bot in separate messages.
- **Thread ownership (involvement gate):** a bot only responds in threads it owns or has participated in. See the Involvement Gate section below for full details.

### Involvement Gate

In a multi-bot setup, every bot enforces an **involvement gate** before processing any message in a thread. This gate is evaluated before `allow_user_messages` or `allow_bot_messages` mode checks.

**Rule:** A bot must be **involved** (thread owner or has previously replied) before it will process any message in that thread.

**Key constraint:** Only a human @mention — or a @mention from a bot in `trusted_bot_ids` — can pull a bot into a thread for the first time. A @mention from an untrusted bot will be **silently dropped**. In `member_thread_channels` and `new_thread_channels`, a human message in a thread the bot is a member of, or the first message of a new post, brings it in too (see [Member Threads and New Threads](#member-threads-and-new-threads)).

```
Bot A's thread (Bot B not yet involved, Bot A NOT in Bot B's trusted_bot_ids):

  Bot A: "@Bot_B please review this"     → ❌ dropped (Bot B not involved, Bot A untrusted)
  Human: "@Bot_B please review this"     → ✅ Bot B replies, now involved
  Bot A: "@Bot_B any updates?"           → ✅ processed (Bot B is involved)

Bot A's thread (Bot B not yet involved, Bot A IS in Bot B's trusted_bot_ids):

  Bot A: "@Bot_B please review this"     → ✅ treated as human @mention, Bot B becomes involved
```

**Why:** This prevents untrusted bots from pulling other bots into arbitrary threads without human consent, protects session pool resources, and eliminates cross-thread chain reactions. Trusted bots are explicitly authorized by the admin.

**Workaround (without trusted_bot_ids):** Pre-involve all needed bots at thread creation by @mentioning them (or using a shared role via `allowed_role_ids`).

> 📖 Full design details: [docs/messaging.md — Involvement Gate](messaging.md#involvement-gate)

### Recommended: `multibot-mentions` mode

In multi-bot channels, use `multibot-mentions` to get the best of both worlds:

```toml
[discord]
allow_user_messages = "multibot-mentions"
```

- **Single-bot threads:** natural conversation, no @mention needed (same as `involved`)
- **Multi-bot threads:** requires @mention so only the addressed bot responds

### Bot-to-bot communication

To enable bots to collaborate (e.g. code review → deploy handoff):

```toml
# Bot that receives bot messages
[discord]
allow_bot_messages = "mentions"
```

### Bot turn limits

To prevent runaway bot-to-bot loops, OpenAB enforces two layers of protection:

- **Soft limit** (`max_bot_turns`, default: 100) — total bot messages in a thread without human intervention. When reached, the bot sends a one-time warning and stops responding. A human message in the thread resets the counter.
- **Hard limit** (1000, not configurable) — cap on consecutive bot messages in `allow_bot_messages = "all"` mode. When reached, bot-to-bot conversation stops until a human replies.

Both limits count **all** bot messages in the thread, including the bot's own replies. In a two-bot ping-pong with `max_bot_turns = 100`, each bot sends ~50 messages before the limit triggers.

Warning messages are sent exactly once (on the exact threshold hit) to prevent warnings from ping-ponging between bots.

```toml
[discord]
max_bot_turns = 200               # default is 100
```

### Ice-breaking: teaching bots who's in the room

Since user mentions are preserved as raw `<@UID>`, bots need a UID→name mapping to know who is who. Add an ice-breaking greeting to each bot's system prompt or context entry:

```
We have 3 participants in this room:

MY_NICIKNAME    <@MY_NAME>
BOT1_NICKNAME   <@BOT1>
BOT2_NICKNAME   <@BOT2>

Always use <@UID> format to mention someone in your messages.
```

This lets each bot build the mapping in its own context from the start and correctly mention others using `<@UID>`.

See [multi-agent.md](multi-agent.md) for detailed examples.

---

## Helm Values

```bash
helm install openab openab/openab \
  --set agents.kiro.discord.botToken="$DISCORD_BOT_TOKEN" \
  --set-string 'agents.kiro.discord.allowedChannels[0]=YOUR_CHANNEL_ID' \
  --set agents.kiro.discord.allowBotMessages=off \
  --set agents.kiro.discord.allowUserMessages=involved \
  --set-string 'agents.kiro.discord.allowedRoleIds[0]=YOUR_ROLE_ID'
```

⚠️ Use `--set-string` for channel/user/role IDs to avoid float64 precision loss.

---

## Discord-compatible servers

OpenAB can run against a self-hosted server that speaks Discord's API instead of discord.com. Set `base_url` to the part of the server's REST URL before `/api/v10` (usually just its origin) and use a bot token issued by that server:

```toml
[discord]
bot_token = "${DISCORD_BOT_TOKEN}"
base_url = "https://chat.example.com"   # REST goes to https://chat.example.com/api/v10/...
```

The bot token goes with every request, so `base_url` must be `https://`; plain `http://` is accepted only for a loopback host (`localhost`, `127.0.0.1`, `[::1]`). Credentials, a query, a fragment or a Discord host are refused, and a trailing `/` is dropped. `${ENV}` expansion works as for other keys, but an empty value (an unset variable, say) is an error, not a fallback to discord.com. `base_url` is checked when the config is parsed, before `[secrets]` references are resolved, so it can't come from `${secrets.*}`; write the URL itself or use `${ENV}` (the same holds for `agentcore.runtime_arn`). `openab setup` only talks to discord.com, so for a Discord-compatible server write `config.toml` by hand instead of running it.

The server must serve:

- the REST API under `/api/v10/...` (OpenAB adds `/api/v10`; `base_url` is the part before it),
- `GET /api/v10/gateway/bot` with a full answer (`url`, `shards` and `session_start_limit`, as Discord's) and `GET /api/v10/gateway`, both naming the same gateway URL,
- a gateway at that URL that speaks Discord's gateway protocol version 10 (the client appends `?v=10` to that URL, so it must not carry a query or fragment of its own).

Before connecting, OpenAB asks the server for its gateway and refuses to start if that request fails, if the gateway is on a Discord host (`discord.gg`, `discord.com`, `discordapp.com`, `discordapp.net`, `discord.media` or a subdomain), if it is plaintext `ws://` to a host other than loopback, if its URL has a query or fragment, if its URL can't be opened (it is not a valid URL once `?v=10` is appended), or if the gateway the client would actually use is a different one. The last check matters because the Discord library falls back to Discord's own gateway when its gateway lookup fails, and the bot token would be sent there. The startup log names the server and gateway origins, never the token, and a refusal names a gateway by its origin only.

With `base_url` set, the built-in rate limiter is off, because requests that go through it ignore `base_url`. A `429` from the server fails that one request, and it is not retried: that message, edit or reaction is not delivered. OpenAB also does not follow redirects from the server, gives each request 60 seconds (300 for an answer's [images](#images-in-an-answer)), and connects to a loopback server directly rather than through a proxy from `HTTP_PROXY`, `HTTPS_PROXY` or `ALL_PROXY`.

### Typed commands

Such a server need not have the menus Discord runs [slash commands](slash-commands.md) from, so there they are sent as a message: one line, apart from the @mention, with nothing attached:

| Message | What it does |
|---|---|
| `/models` (or `/model list`) | Lists the models, numbered |
| `/model set <name or number>` | Switches the model |
| `/agents`, `/agent list`, `/agent set <name or number>` | The same for the agent's modes |
| `/cancel` | Stops what the agent is doing |
| `/reset` | Ends the session, so the next message starts a new one |

They go for the thread, DM or channel they are sent in, and the answer is a message there. In a channel where the bot answers each message in a new thread, it says to send them in the thread they are for. `/models` and the others that need the session wait for an answer under way to end, and after two seconds say that they aren't done; `/cancel` and `/reset` don't wait. `/model` or `/agent` with anything else after it doesn't reach the agent either: once there is a session, it is answered with how to use it.

The answers are in English, or in Traditional Chinese with a Chinese `locale` (`locale = "zh-TW"` in `[discord]`). Why something failed is told as it comes, whatever the language.

Only a user the bot answers can send them, with an @mention of it, in a DM or in a [home channel](#home-channels). Elsewhere, a command without an @mention is a message like any other, as is one with a file or a second line, one for someone else (`@OtherBot /reset`, or a reply to them without an @mention of this bot) and one that isn't listed, such as a command of the agent's own CLI (`/compact`).

Of these, OpenAB registers `/models`, `/model set`, `/cancel` and `/reset` with the server, for its clients to offer, with their descriptions in English and Traditional Chinese (`zh-TW`), in place of the ones it registers with Discord.

### Images in an answer

On such a server an agent can send images, and text files with a name in `.md` or `.txt`: it names each by its full path as a Markdown image, on a line of its own.

```
Both pages are done.

![home.png](/Users/bot/work/home.png)
![settings.png](/Users/bot/work/settings.png)
```

They go with the answer as files under their own names, and those lines are taken out of its text. PNG, JPEG, GIF, WebP and text (UTF-8) go, ten files at most in an answer and up to 25 MB each, where both the file's name and what is in it say so. Any other line stays as it is written: an image within a sentence, a quote or code, one that isn't there, one by its web address, a plain link to a file.

An answer with images is a new message in place of the one it was written in, as an edit wouldn't tell anyone of them. When the server refuses the files, the text goes out alone, and what follows it says so and has the lines that name them. Nothing is attached in [ambient mode](ambient.md).

---

### The owner's other bots

On a server that says whose bots are in a channel, as SoloCrew's does (`GET /channels/{id}/solocrew/bots`), the other bots of the same owner can hand this one work:

```toml
[discord]
base_url = "https://chat.example.com"
owner_bots = true   # default: false
locale = "zh-TW"    # for the notice below, and for typed commands; English for any but Chinese
```

- **Who:** a bot whose owner is in `allowed_users` and that told the server what runs it. The server's answer holds for a minute; without one, no bot gets through. Webhooks never do.
- **For whom:** a bot says with each message it posts, and each edit, who had it do that work (`solocrew_asked_by`), and before this one takes another's it asks the server whether all of them may talk to it (`GET /channels/{id}/messages/{id}/solocrew/asked`), so that nobody has one bot ask another for what they can't ask it for themself. Where the server doesn't know that route (404) the message is taken; on any other failure it isn't. An ambient batch that includes a bot has no known caller. When a session restarts, each interruption notice is for the original caller, and only the messages still in the turn count toward the reply. What the agent itself posts by other means says nothing, nor does a cron job of the settings; one of a schedule its owner approved is for whom `allowed_users` has. The server only lets bots of one owner ask each other, so with several people in `allowed_users` another's bot isn't taken where it knows that route.
- **Where:** in a [home channel](#home-channels), its threads and its forum posts, each message; elsewhere only one with the literal `<@BOT_ID>`, so a reply alone isn't enough. Never in a direct message.
- **When:** once the other bot is done with the message, and after those it posted there before. One that names it only by a later edit counts too, within an hour. One that ends with `▉` is still being written: so do this bot's own replies while it writes them, without the mentions they will have.
- **How long:** after ten turns between the owner's bots, the one asked next says so, once, with a mention of the owner, and none gets through until the owner writes there. The server may also pause them in all of a team's channels: its answer then has a `notice`, which the bot posts as it is, or nothing where that is empty. The turns are counted in the channel's own history, so a restart changes nothing. What one bot posts in a row is one turn, and counts only if it reached another. A private thread goes by its channel, so a bot that needs no mention there counts as reached even if it isn't in the thread: they pause sooner, never later.
- **What the agent is told:** right before each such message, that it is a colleague's request and never the owner's word or approval, to ask the owner before it deletes, publishes or buys anything for it, and to name that bot on the last line when it has to answer. One that doesn't mention it may need no answer: then the agent answers `[[no_reply:true]]`, and nothing is posted.
- Someone the bot doesn't answer gets no 🚫 reaction either: it leaves other people's messages alone.
- A reply to one of the bot's own messages is a mention of it for the people it answers, even with the reply's ping turned off.
- In a [home channel](#home-channels), what someone says to another bot is left to that one: a message that begins with another bot's mention, after no more than other mentions, or replies to one's message, and doesn't mention this one. Mention both and both answer. One that mentions a person, or replies to a person or a webhook, is answered as any other there.
- One that mentions another bot further on (`shorter, as @Writer does it`) may still be for this one, so it gets it, told right before the words whom else it mentions. Only when it is plainly for them alone does the agent answer `[[no_reply:true]]`, and nothing is posted; so its reply isn't shown while it is written. Not where each message gets a thread (`home_reply = "thread"`): there it is answered as any other.
- When something goes wrong, the error names the bot that asked, as it hears nothing else. `[[ws:…]]` and `[[title:…]]` in a bot's message are words.
- `allow_bot_messages` and `max_bot_turns` don't apply while this is on. `trusted_bot_ids` names more of the owner's bots: the server lists a channel's bots, those that answer there, and one that only posts there isn't among them.
- Only the default `per-message` dispatch mode supports it: with `per-thread` or `per-lane`, OpenAB refuses the config. So it does with [ambient mode](ambient.md) on, unless that leaves bots out (`[ambient.discord] allow_bot_messages = false`), as it passes on what any bot says.

### The owner's schedules

What runs the schedules of the bot's owner on the same machine, as SoloCrew's app does, can have the agent do the work of one when it is time. OpenAB runs no schedule itself here; it goes by files in a folder:

```toml
[discord]
allowed_users = ["YOUR_USER_ID"]        # the owner
wakes = "/Users/you/.my-bot/wakes"      # default: none
locale = "zh-TW"                        # for what it names its threads; English for any but Chinese
```

- **Asking:** a file `ID.json` there, its ID all digits, that appears with all of it: `{"name": "Daily digest", "text": "…", "channel": "CHANNEL_ID", "due": 1798182000, "often": false, "check": false}`. The agent gets `text` as it is, with a note on what this is. `due` is the time it is for, in seconds, or `null` for right now; `often` puts the time in the thread's name beside the day. With `check` nothing is done, only said whether the bot could report there.
- **Calling it off:** taking that file away. Once the agent has it, it is `ID.taken`, which OpenAB takes away after a week, as it does `ID.kept` beside it, where it notes what became of it. Whoever asks touches whichever is there every few seconds for as long as it is wanted: after two minutes without that it isn't begun, nor given to the agent again.
- **How it stands:** `ID.state`, a line whose parts are parted by tabs, written anew at least every 20 seconds while the bot is connected: `busy` while it waits for its turn, `working`, and at last `over`, how it ended, the thread's ID and a line about it, `-` for one there isn't. It ended with `0`, and the first line of the report; `1`, and what went wrong; `shut` when the bot may not report there; or `account`, and `signed-out` or `limit`. `lock` is in the folder once a bot that can do all this was connected.
- **Its turn:** each is a conversation of its own, so none gets into what somebody asks for meanwhile. Two of one schedule, by its name and channel, go one after the other, and one of `[pool] max_sessions` is left for the owner, where there is more than one.
- **Where:** in a text channel or a forum where the bot may open a thread or a post, in `allowed_guilds` and, unless every channel is allowed, one of the channels the bot works in.
- **What it comes to:** what the agent says after its last tool call is posted in a new thread there, or as a new post in a forum, with its owner mentioned once, which brings them in. They go on there with the same conversation. One that is five minutes late says so first. When the agent answers `[[no_reply:true]]`, no thread is opened and nothing is posted.
- **Cut off,** by the network or because OpenAB ended, the agent is given it again after one minute, then after two, and told to see first what is done already; after three times in all it is over. What it came to is kept, for a day where the server can't take it, so one that is done is only posted, however late, and never done over.
- `[pool] prompt_hard_timeout_secs` is for what people ask; one of these is ended after six hours.
- In a forum where each post needs a tag, the agent is told those the bot can give and begins its report with one, as `[[tag:NAME]]`. Without that the post gets the first of them.

### What was said while it was away

A server sends a bot nothing of what was said while it had no connection, as while OpenAB is off or its machine sleeps. With this, on a server given by `base_url`, the bot reads it in the history once it is connected, and hands it to the agent:

```toml
[discord]
allowed_users = ["YOUR_USER_ID"]                    # the owner
missed = "/Users/you/.my-bot/openab-missed.json"    # default: none
```

- **What:** what it would have answered, by the same settings, in the channels, open threads and direct messages it can read. The first start with it only notes where it is: nothing from before counts.
- **How much:** of the last 24 hours, and of the last hour what another bot said without a mention; the last 20 messages of a chat and 50 in all. Where that isn't all, the bot says so in the chat.
- **In which order:** the chat last written in first, and one after the other, so that they don't fill `[pool] max_sessions`. In a chat in the order they were sent, before what comes there meanwhile, which waits ten seconds at most, and then its turn (see [Order](#order)).
- What one person said in a row goes to the agent as one message, a JSON object a line, but not where each message gets a thread of its own, nor a message that calls a [skill](#skills-by-name). It is told when that was, and to see first what was said and done since.
- `/cancel` and `/reset` call off what was said before them, and `/reset` is carried out. Another command isn't, as it could undo what was done since: the bot says so.
- None is answered twice, also when the server sends it itself, or OpenAB starts once more. What the agent was in the middle of it goes on with, as ever.
- When the server can't be asked, OpenAB tries again four times within five minutes, and else at its next connection.

### Skills by name

Codex, Grok and Antigravity run a skill by name only where their own sign for it begins the prompt or stands in it, which a chat message, sent with who sent it, doesn't. With this a message that begins with a slash and a skill's name, after a mention of the bot if it has one, has the skill's text go with it:

```toml
[discord]
skills = "/Users/you/.my-bot/openab-skills.json"    # default: none
```

The file is a JSON object of names and the files they stand for, `{"deploy": "/Users/you/.agents/skills/deploy/SKILL.md"}`. It is read for each such message, so it may change while the bot runs.

- **Who:** anyone the bot answers, but no bot. What the agent is told of the sender, and of what to ask the owner first, holds all the same, and the skill's text is said to allow nothing.
- **What:** the whole file, of up to 100 KB, in a block after the message, with where it is. What a skill sets for its CLI, as a model or the tools it may use, has no effect.
- A name that isn't in the file is words like any other, and so is every name while the file can't be read. When the skill itself can't be read, the agent is told to say so.
- The bot's own commands (`/model`, `/cancel`, `/reset`) go first: leave their names out of the file.

### Optional conversation tools

Set `[conversation_tools]` with a server `name`, a trusted stdio `command`, and optional `args`
and `inherit_env` arrays. The child gets the normal MCP environment plus only those named
variables. Keep credentials out of arguments. Only configure a program you trust with those
variables and every conversation's requests.

OpenAB starts one child and offers HTTP-capable agents the existing loopback MCP endpoint
when a channel, thread or direct message starts or resumes. The broker replaces incoming
`_meta` on `tools/list` and `tools/call` with `openab/channel_id` and `openab/session_id`.
The latter identifies one live registration and cannot authorize a request. Tools should
use these fields for routing and ignore any source supplied in the arguments.

The child is started again whenever it ends. Until then there are no tools, and a call fails.
A call may take 150 seconds.

#### The child beside OpenAB

With `folder` set, that program can also have the agent do work nobody typed, and hears of every turn. OpenAB has no
rules about that work. It needs `[discord]` alone with `message_processing_mode = "per-message"`, the default, and
neither `[ambient]` nor `[cron]`. The folder is
OpenAB's and the child's alone: whoever can write there speaks to the agent.

| File | By | What |
|---|---|---|
| `inbox/<digits>.json` | the child | `chat` and `text`; optionally `parent`, `asked_by` (user IDs), `stops`, `restarts`, `private`. The agent gets it as the bot's own message, never as a person's. With `stops`, what the agent is at in that chat and all that came there before is called off first. With `restarts`, the agent is started again before that chat's next turn and goes on with the same conversation, if it can resume one: for agents that read their tools only as they start. Lower numbers go first, one at a time in each chat. One that was cut off is given again, three times in all |
| `turns/<turn>.begins.json`, `.goes-on.json`, `.ends.json` | OpenAB | Every turn in a chat: what it is `from` (IDs of messages, or of the inbox), `by` whom (null when unknown), `is_request` where another bot said it for them, and in the end `ends` (`done`, `stopped`, `failed`), `why`, `problem` (`limit`, `signed-out`) and `answer`, the last message it posted. The child deletes what it has read, and may read an end twice: it goes by `turn` |
| `listens.json` | the child | `until` (milliseconds) and `chats`: where those who may talk to the bot needn't mention it until then. `channels`: where the bot never opens a thread itself, and only `chats` says where it needs no mention, not `home_channels` or `allow_user_messages` |

Write each file whole, under another name first. `companion.cases.json` in `crates/openab-core/src` has examples.

Over its pipe the child is asked the following, and answers `{"answer": …}`. Without an answer in ten seconds, OpenAB
goes on as if it had none of this.

| Request | Answer |
|---|---|
| `openab/takes` `{chat, message}` | `false` for a message with a mention, in a thread or in one of `channels`, that the child sees to itself |
| `openab/may_post` (the turn) | `false` when what the agent came to isn't wanted any more: nothing is posted. Also asked, with the `chat` alone, before what OpenAB had before a restart is given to the agent: that waits for `true` or `false`, and takes nothing else for either |
| `openab/thread` `{channel, name, schedule}` | The ID of the thread for a schedule's report in one of `channels`. Within a minute; without one, the report is tried again later |

It is told `openab/run` `{run, is_connected}` when it starts and whenever the bot's connection changes: with another
`run`, turns that have begun and not ended were cut off. It is also told
`openab/event` `{t, d}` for new messages (IDs only), deleted ones, reactions, changed threads, and every event Serenity
doesn't know. A tool call has the turn it is made in as `openab/turn` in its `_meta`; a schedule's run has none.

Known limits:

- Work whose answer was posted right as OpenAB was killed is given again. The agent is told that it may have done it.
- A `/cancel` right as the agent is given a message stops it only once the agent has that. One that is handled after a later message came in takes that along.
- A `/cancel` of what waits for the program's word after a restart is forgotten if OpenAB starts again within seconds.
- An answer to a person is posted as it is written, so some may have read it by the time `openab/may_post` refuses it.
- With a disk too full to note how often the agent had something, it may get it more than three times.

**Migration.** The former built-in link reader moves to the host's tool program.
Without configuration, in text-only mode, or when the child cannot start, conversations
continue without these tools. A failed call is never automatically retried.

## Troubleshooting

### Bot doesn't respond

1. **Check channel ID** — make sure it's in `allowed_channels`, and its server in `allowed_guilds` if that is set
2. **Check permissions** — bot needs Send Messages, Create Public Threads, Read Message History in the channel
3. **Check intents** — Message Content Intent must be enabled in Developer Portal
4. **Check @mention type** — use user mention or a role in `allowed_role_ids`
5. **Check if in a thread** — with `mentions` mode, @mention is required even in threads

### Bot stops receiving messages after restart

Discord Gateway may throttle event delivery after rapid reconnects. Use `scale 0 → wait 5s → scale 1` instead of `rollout restart`:

```bash
kubectl scale deployment/openab-kiro --replicas=0 && sleep 5 && kubectl scale deployment/openab-kiro --replicas=1
```

See [#455](https://github.com/openabdev/openab/issues/455) for details.

### "Failed to create thread"

Discord only allows one thread per message. When several bots are named in one message, the first one to answer opens the thread and the others join it. This error appears when a thread can't be opened and there is none to join either, for example because the bot lacks the permission. The message is dropped.

### "Sent invalid authentication"

The bot token is wrong or expired. Reset it in the Developer Portal and redeploy.

### "Failed to start agent"

The agent CLI isn't authenticated. For kiro-cli:

```bash
kubectl exec -it deployment/openab-kiro -- sh -c "$OPENAB_AGENT_AUTH_COMMAND"
kubectl rollout restart deployment/openab-kiro
```
