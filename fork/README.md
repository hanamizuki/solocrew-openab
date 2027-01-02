# Fork notes (hanamizuki/solocrew-openab)

This fork of [openabdev/openab](https://github.com/openabdev/openab) is the
OpenAB that SoloCrew runs: upstream's code, the patches
[listed below](#what-the-fork-changes), and a macOS build of `openab`, which
upstream doesn't publish.

## Branches

| Branch | What it is |
|---|---|
| `main` | Exactly upstream's `main`, never a fork change. Fast-forwarded whenever we sync with upstream (`git push origin upstream/main:main`). |
| `dogfood` | The default branch: the upstream release we run and all our changes. The macOS builds SoloCrew runs are made from here ([below](#releases)), and every pull request targets it. |
| `fork/<topic>` | A change of our own, branched from `dogfood`, its commits titled `fork: …`. |
| `feat/<topic>`, `fix/<topic>` | An upstream candidate: a change useful to every OpenAB user. Branched from the upstream commit `dogfood` is on (`git merge-base origin/dogfood upstream/main`), holding only that change, written the way upstream writes code (conventional commits, upstream's docs), and its pull request says it is an upstream candidate. Merged into `dogfood` with a merge commit and the branch kept; proposing it upstream is a separate decision for each change, and the branch is then rebased onto upstream's latest `main`. When it conflicts with `dogfood`, a `fork/merge-<topic>` branch from `dogfood` merges it and resolves the conflict, so the candidate stays clean. |
| `sync/<version>` | Taking an upstream release: from `dogfood`, merge the release tag (`openab-<version>`) and open a pull request into `dogfood` ([below](#take-a-new-upstream-release)). |

Files only the fork has live in `fork/`.

`dogfood` is based on upstream release `openab-0.12.0` (`3756933f`).

### Take a new upstream release

```sh
git remote add upstream https://github.com/openabdev/openab.git   # once
git fetch --no-tags upstream main tag openab-<version>   # only main and this release's tag; upstream recreates some other tags
git fetch origin dogfood
git switch -c sync/<version> origin/dogfood
git merge openab-<version>             # resolve conflicts, if any
cargo update --workspace               # upstream's version bump can leave Cargo.lock behind
git diff --quiet -- Cargo.lock || git commit -m "fork: update Cargo.lock for openab <version>" -- Cargo.lock   # release.sh builds --locked
git push -u origin sync/<version>      # then open a pull request into dogfood; merge it with a merge commit
git push origin upstream/main:main     # main follows upstream; a fast-forward
```

Merge the sync pull request with a merge commit, never a squash or a rebase:
the release tag has to become part of `dogfood`'s history, or
`git merge-base origin/dogfood upstream/main` keeps returning the old release
and the next sync takes the same changes again. After the merge,
`git merge-base --is-ancestor openab-<version> origin/dogfood` succeeds.

## Releases

Upstream publishes `openab` for Linux and Windows only, and the SoloCrew app
downloads it onto each Mac that runs an agent, so this fork publishes a macOS
build:

```sh
fork/release.sh --dry-run <version>-<n>   # build, package and check; publish nothing
fork/release.sh <version>-<n>             # the same, then publish the release
```

A release and its tag are named `solocrew@<version>-<n>`. `<version>` is the
`version` in the root `Cargo.toml`, the latest upstream release in `dogfood`,
and `<n>` counts the builds on that version, from 1. Never move or reuse a tag.
A new upstream version starts again at 1.

The script stops unless the working tree is clean (untracked files count),
`HEAD` is the commit `dogfood` points to on `origin` (it fetches that branch
first), `<version>` is the one in `Cargo.toml`, and the tag exists neither
locally nor on `origin`. Local files in `.cargo/` stop it too, as the
`.gitignore` would hide `.cargo/config.toml` from `git status`. It
then runs `cargo build --release --locked --target aarch64-apple-darwin` into
`target/`, with the default features, as upstream builds its binaries, and
with the paths of downloaded crates mapped from `CARGO_HOME` to `/cargo`. It
stops if the checkout changed during the build. It packages
`openab-<version>-<n>-macos-arm64.tar.gz` with `openab`, its debug symbols
stripped, and `LICENSE` at its root, runs the packaged `openab --version`, and
prints the archive's SHA-256 and name, which the SoloCrew app pins. Without
`--dry-run`, it pushes the tag on the commit it built, then publishes the
archive and its `SHA256SUMS` as a prerelease on that tag. The tag push fails
if the tag appeared on another commit in the meantime (one already on the
built commit is left as it is, so the release still points at that commit).
If publishing fails after the tag is pushed, release again as the next `<n>`
(tags are never moved or reused). Every run packages the archive again, so pin
the SHA-256 the publishing run prints, not a dry run's.

Run it on an Apple silicon Mac with Rust, in a checkout of this repository
whose `origin` is this repository (it checks `dogfood` and the tag on `origin`
and pushes the tag there, while the release goes to
`hanamizuki/solocrew-openab`), and with `gh` signed in to an account that can
publish releases here. Intel Macs get no build for now: add
`x86_64-apple-darwin` to the script when one needs it.

## What the fork changes

Each patch `dogfood` carries, apart from this folder:

| Branch | Kind | Change | Config keys |
|---|---|---|---|
| `feat/discord-typing-lazy-stream` | Upstream candidate | Discord and Telegram show their native typing indicator while the agent works, and the reply message appears with its first content instead of a "…" placeholder. | None |
| `feat/discord-home-channels` | Upstream candidate | In a home channel, allowed users are answered without a mention, in the channel, its threads and its forum posts. A message in the channel itself is answered in a new thread, or in the channel as one conversation. | `[discord] home_channels`, `home_reply` |
| `feat/discord-thread-history` | Upstream candidate, merged through `fork/merge-thread-history` | A new session in a thread or forum post starts with up to that many earlier messages of the thread. Off by default. | `[discord] thread_history_messages` |
| `feat/discord-base-url` | Upstream candidate, merged through `fork/merge-discord-base-url` | Connects to a Discord-compatible server: REST and the gateway go to `base_url`, and OpenAB refuses to start when the gateway it would open isn't that server's, so the bot token never reaches a Discord host. | `[discord] base_url` |
| `feat/discord-member-threads` | Upstream candidate, merged through `fork/merge-member-threads` | In the threads and forum posts of a member thread channel, allowed users are answered without a mention while the bot is a member of the thread; in a new thread channel, so is the first message of each new thread or forum post. | `[discord] member_thread_channels`, `new_thread_channels` |
| `feat/session-load-meta` | Upstream candidate | A table of settings sent as `_meta` whenever a saved session is resumed, for agents that take them anew then. | `[agent] session_load_meta` |
| `fork/forum-guidelines` | Ours | An agent answering in a forum post is told the forum's post guidelines, with the first message of the post's session and again once they changed. Off by default. | `[discord] forum_guidelines` |
| `fork/typed-commands` | Ours | On a server given by `base_url`, `/models`, `/model set`, `/agents`, `/agent set`, `/cancel` and `/reset` sent to the bot as a message are carried out and answered there, as on the gateway's platforms, and it registers those a client should offer. After such a `/reset`, `thread_history_messages` counts from there. Discord is unchanged. | None |
| `feat/discord-reply-context` | Upstream candidate, merged through `fork/merge-reply-context` | A reply on Discord tells the agent which message it answers: `in_reply_to` (its ID), `in_reply_to_user` (`you` for the agent's own), `in_reply_to_user_id` and `in_reply_to_text` (its first 200 characters, or `(attachment)`), beside the sender's fields. Off by default. | `[discord] reply_context` |
| `fork/session-options` | Ours | Config options every conversation has, a model and its effort, say: given in that order as it begins and again as it is resumed, where Antigravity, and Codex with one set this way, go on with their own defaults. One the agent doesn't take is left out, never sent as a prompt. | `[pool] session_options` |
| `fork/system-prompt` | Ours | Text for the agent to add to its own system prompt, sent as ACP's `systemPrompt` as a conversation begins and as it is resumed. Codex's `CODEX_CONFIG` takes the place of the instructions of the folder it works in; this goes after them. Nothing is sent by default. | `[agent] system_prompt` |
| `fork/every-channel` | Ours | For an agent that answers a mention in every channel its bot can see: it works in the servers named alone, whoever writes in another it was brought into. Beside `owner_bots`, the owner's other bots reach it in private threads too, people it doesn't answer get no 🚫, and a reply to one of its messages is a mention even with its ping off. | `[discord] allowed_guilds` |
| `fork/owner-bots` | Ours | On a server given by `base_url`, the owner's other bots can hand this one work by the rules SoloCrew's Claude Code bots go by: the server says whose they are, each minute; in a home channel they need no mention, elsewhere the literal one; after ten turns between bots all wait for the owner, counted in the channel's history, and one notice says so. Each such message comes with what it is worth and how to hand back, and one that doesn't mention the agent may go unanswered (`[[no_reply:true]]`). An error names the bot that asked, a bot's `[[ws:…]]` and `[[title:…]]` are words, and a reply shown while it is written ends with `▉` and mentions nobody yet. Off by default; `allow_bot_messages` and `max_bot_turns` don't apply while it is on, and `trusted_bot_ids` names more of the owner's bots. | `[discord] owner_bots`, `locale` |
| `fork/asked-by` | Ours | Beside `owner_bots`: what the agent posts says who had it do that work, and what another of the owner's bots posts is taken only if the server says that each of those who had that one ask may talk to this one too. The agent is told who, when it isn't the owner. A server that doesn't know of this is as before. | None |
| `fork/talkers` | Ours | On a server given by `base_url`, the owner can let others talk to the agent, which `allowed_users` can't do without opening direct messages and buttons to them too: people by name, by a role, or everyone in the guild of the agent's own channel. The server keeps whom and is asked again each minute, so a change takes no restart; while it can't be asked, or doesn't say, nobody else may. They are answered as the owner is, commands typed to the agent among it, but never in direct messages; buttons, reactions and the agent's mode (`/agent`) stay the owner's. It takes `allowed_users` with the owner, and no ambient mode. Each such message comes with what it is worth and who the owner is, and its `[[ws:…]]` and `[[title:…]]` are words. Off by default. | `[discord] talkers` |
| `fork/leave-others` | Ours | Beside `owner_bots`, what someone says to another bot in a home channel is left to that one: a message that begins with its mention, or replies to its message, and doesn't mention this one. One that mentions it further on comes with a note of that, and may then go unanswered (`[[no_reply:true]]`). | None |
| `fork/command-locale` | Ours | Commands typed to the bot are answered in Traditional Chinese where `locale` is Chinese, in the words of SoloCrew's Claude Code bots where those have the same to say. English for any other, as before. | `[discord] locale` |
| `fork/attach-images` | Ours | On a server given by `base_url`, images an agent's answer names by a full path on lines of their own (`![home](/path/home.png)`) go with it as files, ten at most and 25 MB each, and are taken out of its text. The answer is a new message then, not an edit. A file goes by what is in it as well as by its name, so nothing but an image goes this way. | None |
| `fork/attach-texts` | Ours | Text files go with an answer the way images do: `.md` and `.txt`, named by a full path as an image is (`![notes](/path/notes.md)`), where what is in them is text (UTF-8). They count among the ten files, 25 MB each. | None |
| `fork/wakes` | Ours | A schedule of the owner's has the agent do its work: what runs it, on the same Mac, leaves the approved words in this folder, by the files SoloCrew's Claude Code bots go by. Each is a conversation of its own, two of one schedule never at once and one of `max_sessions` left for the owner. What the agent says in the end is posted in a thread, or a post on a board, opened for it, and the owner goes on there with the same conversation; with nothing to tell (`[[no_reply:true]]`) nothing is posted. One that was cut off, by the network or a restart, is given to the agent once more, three times in all, and one that is done is only posted. It says who can't when the account is signed out or at its limit. Off by default; `allowed_users` names the owner. | `[discord] wakes` |
| `fork/image-ids` | Ours | Whoever has an avatar is heard on a SoloCrew server, which names images by 8 digits where Discord's names have 32. Serenity takes any other length for an error and drops all that the image is in, without a word in OpenAB's log: a message by somebody who has one or that names them, a page of a thread's history, a whole guild with an icon. So `Cargo.toml` takes Serenity from [here](#the-changed-serenity). | None |
| `fork/at-work` | Ours | On a server given by `base_url`, each typing request says what the agent is at, in `at_work`: `state` (`working`), `doing` (`reading`, `editing`, `running`, `searching` or `thinking`, by the kind of the tool it runs, and left out where that can't be told) and `seconds`, whole ones, since the turn began. Never a command, a file name or a path. Discord gets none of it, as before. | None |
| `fork/long-work-openab` | Ours | The same typing request may include `activity` with the ages in seconds of the latest response chunk and tool or thought change, plus up to three recent tool categories with known durations. No content, identifiers or inference from silence. SoloCrew decides when to show progress. | None |
| `fork/thread-titles` | Ours | On a server given by `base_url`, a thread the bot opened for a message takes the title its agent makes up for the conversation, also one that comes after the answer. Once, and only while the thread is still called what the bot called it. A title with anything of the sender's data in it (an ID, a name, the channel's name, words of that format) is not used, nor one that repeats the message. Nor is one in another script than the message: English for a message in Chinese, Japanese or Korean, or the other way round. Everywhere, a thread named after its first message, which it stays where no title will do, is one line without mentions now, without URLs (but for one’s host where there is hardly anything else), as wide as 40 letters or 20 Chinese characters at most, and never cut inside an English word. | None |
| `fork/discord-message-limit` | Ours | On a SoloCrew server (`base_url`), a reply goes out in as few messages as the server's own limit allows, read from its `/.well-known/fluxer` as each long reply goes out. Discord's 2,000 characters when that can't be read. | None |
| `fork/busy-file` | Ours | Says in a file what the bot is at work on, so that what runs OpenAB can wait with a restart, and tell what was cut off where it couldn’t: a line for each message, `<since when, in seconds>prompt <conversation> <message>`, from when it is taken on until its answer is posted, also while it waits for the one before it, and one without IDs for each run of a schedule (`fork/wakes`) while the agent does its work; `ok` at rest, and at the end once OpenAB ends. The file is replaced in one step. | `OPENAB_BUSY_FILE` in its environment, the file's path. None by default |
| `fork/goes-on` | Ours | What OpenAB was cut off from as it last ended, by the file of `fork/busy-file`, the agent is given once more as soon as the bot is connected: in the conversation it had, with a note that it had begun and may have done the last step already, and with what people said there meanwhile. Not what is over a day old, was deleted or called off (`/cancel`, `/reset`, also typed while OpenAB was off), or is from someone who may not talk to the bot any more. An answer that is cut off again, or whose conversation is gone, isn’t begun a third time: the bot says there that it stopped (`My answer stopped halfway.`, `我的回答停在一半。` with `locale = "zh-TW"`), but to another bot, and takes that back with its next answer. The half of an answer that is still in the chat no longer looks as if it were being written. On a server given by `base_url`, an answer that is ready while that can’t be reached, as while it is updated, waits for it instead of being lost. An agent that gave up meanwhile, as Antigravity does after two and a half minutes without a network, goes on once in the same way. Whoever wants none of this takes the file away while OpenAB is off, as SoloCrew does when a bot’s owner stops it. | As `fork/busy-file` |
| `fork/once` | Ours | A message is answered once, however often it comes: a SoloCrew server sends the answer to a decision card again as it can’t be sure that the bot got it, and an edit brings another bot’s message again. One the bot couldn’t answer, as when its agent failed, may come again, but not one that was reset. The last 500 are remembered while OpenAB runs (`crates/openab-core/src/taken.rs`). | None |
| `fork/same-bot-history` | Ours | `thread_history_messages` also counts where the bot answers in a home channel or a DM, not in threads and posts alone, and a new session is told as much as one of SoloCrew’s Claude Code bots: 1,000 characters of a message, 8,000 in all. So a bot that changes from one AI to another still knows what was said last. `earlier.cases.json` is the very file their tests go by (`SoloCrewEarlier.cases.json`), so change both. | Needs `feat/discord-thread-history` |
| `fork/missed` | Ours | `[discord] missed`: what was said to the bot while OpenAB was off, or its Mac slept, is read in the history as it connects anew and handed to the agent (`crates/openab-core/src/missed.rs`): else it is lost, as a SoloCrew server sends a bot nothing from then. By the same limits and in the same order as SoloCrew’s Claude Code bots do it; `missed.cases.json` is the very file their tests go by (`SoloCrewMissed.cases.json`), so change both. | Needs `fork/once`, `fork/goes-on` |
| `fork/thread-race` | Upstream candidate | Bots named in one message all answer in the one thread it can have, also on a Discord-compatible server, which names that error where Discord numbers it, and may refuse the second thread a moment before the first can be read. The one that came second dropped the message there. | None |
| `fork/stdio-tools` | Ours | [Conversation tools](../docs/discord.md#optional-conversation-tools) come from a local MCP server started by OpenAB. The broker supplies the current channel and session. SoloCrew provides link reading through this server. | `[conversation_tools]` |
| `fork/discord-text-only` | Ours | [`--text-only`](../docs/discord.md#attachment-handling) skips incoming Discord messages with files and disables conversation tools. | None |
| `fork/queue` | Ours | When much is said at once, all of it is done, and in order. While `[pool] max_sessions` conversations are at work the next one waits for a place, the first first (`crates/openab-core/src/acp/places.rs`), where it was told that all are in use and its message was gone; one that has its place isn’t suspended to make room before its turn begins. A run of `fork/wakes` doesn’t get in line, and is looked at again. And what is said in one chat reaches the agent in the order it was said (`crates/openab-core/src/in_line.rs`), where Serenity handles messages side by side: each waits ten seconds at most for the one before, people for people and a bot’s for its own. `/reset` calls off all that was said before it, and so does `/cancel` while the agent has none of it. For the order Serenity’s `collector` feature is on. | Needs `fork/wakes`, `fork/missed`, `fork/once`, `fork/owner-bots` |
| `fork/companion` | Ours | The program of `fork/stdio-tools` can have the agent do work of its own, such as what another bot hands to this one, and hears how every turn ends ([how](../docs/discord.md#the-child-beside-openab), `crates/openab-core/src/companion.rs`). What a bot may take on, hand on and post is decided in that program, which is SoloCrew’s and the same for all its bots; OpenAB asks and does. It also has that program started again whenever it ends. `companion.cases.json` is the very file SoloCrew’s tests go by, so change both. | `[conversation_tools] folder`. None by default. Needs `fork/stdio-tools`, `fork/queue`, `fork/wakes`, `fork/busy-file` |

### The changed Serenity

The tag `serenity-0.12.5-3` of this repository is Serenity 0.12.5 and two commits
of ours: the first commit has the files of Serenity's own tag `v0.12.5`, but for
an example of a token in a comment, which GitHub refuses, the second reads an
image's name of any length (`ImageHash` in `src/model/misc.rs`), and the third
passes over what it can't read in a list of messages, channels or threads, where
it gave up the whole list (`readable` in `src/model/utils.rs`). A message passed
over keeps its place in its page, as one of an unknown kind without words, and so
does one that another answers.
`[patch.crates-io]` in the root `Cargo.toml` has every crate here use it.

When an upstream release moves to another Serenity, Cargo passes over the patch
with no more than a warning, and the tests in `discord.rs` (`names_of_images`)
fail. Unless that one does both by itself, put the second and third commit on the
files of its tag, tag that `serenity-<version>-1`, and name it in `Cargo.toml`.
Like a release's, these tags are never moved or reused.
