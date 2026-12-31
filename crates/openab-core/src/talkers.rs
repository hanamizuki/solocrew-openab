//! fork: `[discord] talkers`: on a SoloCrew server the owner of a bot lets others talk to it: people by name, by a role, or
//! everyone in the guild. The server keeps whom, and is asked again every few seconds, so a change takes no restart. They may in
//! the guild the bot's own channel is in, and never in direct messages; `allowed_users` stays the owner alone.

use serde::Deserialize;
use serenity::http::Http;
use serenity::model::channel::Message;
use serenity::model::id::{ChannelId, GuildId, RoleId, UserId};
use std::collections::HashSet;
use std::time::{Duration, SystemTime};
use tokio::sync::{Mutex, MutexGuard};
use tracing::warn;

/// How long the server's answer counts, which is how long someone taken out of the bot's channel can still talk to it. It is
/// asked only as they write, and takes 120 a minute from each bot.
const LOOK_AGAIN: Duration = Duration::from_secs(5);
/// How long nobody else may talk to the bot once the server gave none, so that not every message asks for one.
const TRY_AGAIN: Duration = Duration::from_secs(5);

/// The server's answer (`GET /applications/{id}/solocrew/channels`), as far as it matters here.
#[derive(Default, Deserialize)]
struct Answer {
    channels: Vec<Channel>,
    /// A server from before this leaves it out.
    #[serde(default)]
    talkers: Named,
}

#[derive(Deserialize)]
struct Channel {
    #[serde(default)]
    channel_id: Option<ChannelId>,
    guild_id: GuildId,
    /// Whether some of the guild may be kept from reading it. A server from before this leaves it out.
    #[serde(default = "yes")]
    closed_to_some: bool,
    /// The bot's own.
    #[serde(default)]
    home: bool,
}

fn yes() -> bool {
    true
}

#[derive(Default, Deserialize)]
struct Named {
    /// Everyone is the guild's ID.
    role_ids: Vec<RoleId>,
    user_ids: Vec<UserId>,
}

#[derive(Default)]
pub struct Talkers {
    /// The last answer, since when and for how long it counts. By the wall clock, which goes on while the computer sleeps.
    last: Mutex<Option<(SystemTime, Duration, Answer)>>,
}

impl Talkers {
    /// Whether the bot's owner lets the author of `msg`, who isn't them, talk to the bot (`me`) where it is.
    pub async fn lets(&self, http: &Http, me: UserId, msg: &Message) -> bool {
        // A person in a guild, that is: a webhook's message is by no member of it.
        let (Some(guild), Some(member), false) = (msg.guild_id, &msg.member, msg.author.bot) else {
            return false;
        };
        self.allows(http, me, Some(guild), msg.author.id, Some(&member.roles)).await
    }

    /// Whether only some of the guild read `channel`, a thread's being the one it is in. A direct message is, which the server
    /// lists none of, and so is one it doesn't say of, or can't be asked about.
    pub async fn is_private(&self, http: &Http, me: UserId, channel: ChannelId) -> bool {
        let last = self.answer(http, me).await;
        let listed = last.as_ref().and_then(|(_, _, answer)| answer.channels.iter().find(|each| each.channel_id == Some(channel)));
        listed.is_none_or(|each| each.closed_to_some)
    }

    /// The server's answer, asked for again once the last one no longer counts.
    async fn answer(&self, http: &Http, me: UserId) -> MutexGuard<'_, Option<(SystemTime, Duration, Answer)>> {
        // Held while the server is asked: what comes in meanwhile waits for the same answer, and goes on in its order.
        let mut last = self.last.lock().await;
        let counts = |(since, how_long, _): &(SystemTime, Duration, Answer)| since.elapsed().is_ok_and(|age| age < *how_long);
        if !last.as_ref().is_some_and(counts) {
            let now = SystemTime::now();
            let Some(answer) = crate::owner_bots::ask(http, &format!("applications/{me}/solocrew/channels")).await else {
                return last;
            };
            *last = Some(match answer {
                Ok(answer) => (now, LOOK_AGAIN, answer),
                Err(e) => {
                    warn!(error = %e, "couldn't ask whom the bot's owner lets talk to it, so nobody else may for now");
                    (SystemTime::now(), TRY_AGAIN, Answer::default())
                }
            });
        }
        last
    }

    /// Gateway messages already have roles. For history the server has verified the named users' membership.
    pub(crate) async fn allows(
        &self,
        http: &Http,
        me: UserId,
        guild: Option<GuildId>,
        user: UserId,
        roles: Option<&[RoleId]>,
    ) -> bool {
        let Some(guild) = guild else { return false };
        let last = self.answer(http, me).await;
        let Some((_, _, answer)) = last.as_ref() else { return false };
        if !answer.channels.iter().any(|channel| channel.home && channel.guild_id == guild) {
            return false;
        }
        let Named { role_ids, user_ids } = &answer.talkers;
        if user_ids.contains(&user) {
            return true;
        }
        if role_ids.is_empty() {
            return false;
        }
        let role_ids = role_ids.clone();
        drop(last);
        let member;
        let roles = match roles {
            Some(roles) => roles,
            None => {
                let Ok(found) = http.get_member(guild, user).await else { return false };
                member = found;
                &member.roles
            }
        };
        // A member's roles don't have the guild's ID, which is everyone's.
        role_ids.iter().any(|role| role.get() == guild.get() || roles.contains(role))
    }
}

/// What such a message is worth, which the agent reads right before it: a conversation from before its author was let in is
/// told it as well.
pub fn about(owners: &HashSet<u64>) -> String {
    let mut owners: Vec<String> = owners.iter().map(|id| format!("<@{id}>")).collect();
    owners.sort();
    let (owner, worth) = (owners.join(" or "), crate::owner_bots::A_REQUEST);
    format!("The message below is from someone your owner, {owner}, lets talk to you, not from your owner. {worth}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use serenity::http::HttpBuilder;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const ME: UserId = UserId::new(900);
    /// The guild of the bot's own channel, and another one it is in.
    const TEAM: u64 = 100;
    const ELSEWHERE: u64 = 200;

    /// What the server answers next, and the head of each request it had.
    type Server = Arc<std::sync::Mutex<((&'static str, Value), Vec<String>)>>;

    async fn server(status: &'static str, answer: Value) -> (Http, Server) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server: Server = Arc::new(std::sync::Mutex::new(((status, answer), Vec::new())));
        let its = server.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let (mut head, mut buf) = (Vec::new(), [0u8; 4096]);
                while !head.ends_with(b"\r\n\r\n") {
                    match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => head.extend_from_slice(&buf[..n]),
                        _ => break,
                    }
                }
                let (status, body) = {
                    let mut its = its.lock().unwrap();
                    its.1.push(String::from_utf8_lossy(&head).to_string());
                    (its.0 .0, its.0 .1.to_string())
                };
                let length = body.len();
                let answer = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}");
                let _ = sock.write_all(answer.as_bytes()).await;
            }
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        (HttpBuilder::new("fake-test-token").client(client).proxy(origin).ratelimiter_disabled(true).build(), server)
    }

    fn asked(server: &Server) -> usize {
        server.lock().unwrap().1.len()
    }

    fn list(role_ids: Value, user_ids: Value) -> Value {
        json!({
            "channels": [
                {"channel_id": "1", "guild_id": ELSEWHERE.to_string(), "name": "news", "home": false, "private": false, "closed_to_some": false},
                {"channel_id": "2", "guild_id": TEAM.to_string(), "name": "writer", "home": true, "private": false, "closed_to_some": true},
            ],
            "peer_ids": [], "takes_others": true,
            "talkers": {"role_ids": role_ids, "user_ids": user_ids},
        })
    }

    /// A message by `who`, with these roles in the guild it is in.
    fn from(who: u64, guild: u64, roles: &[u64]) -> Value {
        json!({
            "id": "9", "channel_id": "2", "guild_id": guild.to_string(), "type": 0, "content": "a draft, please",
            "author": {"id": who.to_string(), "username": "sam", "discriminator": "0001", "avatar": null},
            "member": {"roles": roles.iter().map(u64::to_string).collect::<Vec<_>>(), "joined_at": null, "deaf": false, "mute": false},
            "timestamp": "2026-01-01T00:00:00Z", "edited_timestamp": null, "tts": false, "mention_everyone": false,
            "mentions": [], "mention_roles": [], "attachments": [], "embeds": [], "pinned": false
        })
    }

    async fn may(talkers: &Talkers, http: &Http, msg: Value) -> bool {
        talkers.lets(http, ME, &serde_json::from_value(msg).unwrap()).await
    }

    #[tokio::test]
    async fn a_history_page_without_roles_needs_only_the_list() {
        let (http, server) = server("200 OK", list(json!([]), json!(["7"]))).await;
        let talkers = Talkers::default();
        for id in 1..=50 {
            assert_eq!(talkers.allows(&http, ME, Some(GuildId::new(TEAM)), UserId::new(id), None).await, id == 7);
        }
        assert_eq!(asked(&server), 1);
    }

    #[tokio::test]
    async fn whom_the_owner_lets_may_talk_in_the_bots_own_guild() {
        let but = |change: fn(&mut Value)| {
            let mut msg = from(7, TEAM, &[11]);
            change(&mut msg);
            msg
        };
        let direct = but(|m| {
            m.as_object_mut().unwrap().retain(|key, _| key != "guild_id" && key != "member");
        });
        let hook = but(|m| {
            m["webhook_id"] = json!("5");
            m.as_object_mut().unwrap().remove("member");
        });
        let bot = but(|m| m["author"]["bot"] = json!(true));
        let named = || list(json!(["11"]), json!(["7"]));
        let everyone = || list(json!([TEAM.to_string()]), json!([]));
        let mut astray = everyone();
        astray["channels"][1]["home"] = json!(false);
        let cases = [
            ("by name", named(), from(7, TEAM, &[]), true),
            ("by a role", named(), from(8, TEAM, &[12, 11]), true),
            ("by neither", named(), from(8, TEAM, &[12]), false),
            ("by name, in another guild", named(), from(7, ELSEWHERE, &[]), false),
            ("in a direct message", named(), direct.clone(), false),
            ("a bot", named(), bot.clone(), false),
            ("everyone", everyone(), from(8, TEAM, &[]), true),
            ("everyone, in another guild", everyone(), from(8, ELSEWHERE, &[]), false),
            ("everyone, in a direct message", everyone(), direct, false),
            ("everyone, a bot", everyone(), bot, false),
            ("everyone, a webhook", everyone(), hook, false),
            ("nobody", list(json!([]), json!([])), from(7, TEAM, &[11]), false),
            ("a bot whose own channel isn't known", astray, from(7, TEAM, &[]), false),
        ];
        for (what, list, msg, expected) in cases {
            let (http, _) = server("200 OK", list).await;
            assert_eq!(may(&Talkers::default(), &http, msg).await, expected, "{what}");
        }
    }

    #[tokio::test]
    async fn nobody_else_may_where_the_server_doesnt_say_whom() {
        let mut before = list(json!([]), json!(["7"]));
        before.as_object_mut().unwrap().remove("talkers");
        let named = || list(json!([]), json!(["7"]));
        for (status, answer) in [
            ("200 OK", before),
            ("200 OK", json!([])),
            ("404 Not Found", named()),
            ("500 Internal Server Error", named()),
        ] {
            let (http, server) = server(status, answer).await;
            assert!(!may(&Talkers::default(), &http, from(7, TEAM, &[])).await, "{status}");
            assert_eq!(asked(&server), 1);
        }
        // Discord itself, which isn't asked.
        let http = HttpBuilder::new("fake-test-token").build();
        assert!(!may(&Talkers::default(), &http, from(7, TEAM, &[])).await);
    }

    #[tokio::test]
    async fn the_server_is_asked_again_every_few_seconds() {
        let (http, server) = server("200 OK", list(json!([]), json!(["7"]))).await;
        let talkers = Talkers::default();
        let sam = || from(7, TEAM, &[]);
        let later = |seconds| {
            let talkers = &talkers;
            async move { talkers.last.lock().await.as_mut().unwrap().0 -= Duration::from_secs(seconds) }
        };
        assert!(may(&talkers, &http, sam()).await);
        let head = server.lock().unwrap().1[0].to_lowercase();
        assert!(head.starts_with("get /api/v10/applications/900/solocrew/channels http"), "{head}");
        assert!(head.contains("authorization: bot fake-test-token"), "{head}");
        // Taken off the list: for five seconds at most.
        server.lock().unwrap().0 .1 = list(json!([]), json!([]));
        assert!(may(&talkers, &http, sam()).await);
        assert_eq!(asked(&server), 1);
        later(5).await;
        assert!(!may(&talkers, &http, sam()).await);
        assert_eq!(asked(&server), 2);
        // Nobody may while it can't be asked, and it is tried again soon, but not for every message.
        server.lock().unwrap().0 = ("500 Internal Server Error", json!({}));
        later(5).await;
        assert!(!may(&talkers, &http, sam()).await);
        server.lock().unwrap().0 = ("200 OK", list(json!([]), json!(["7"])));
        assert!(!may(&talkers, &http, sam()).await);
        assert_eq!(asked(&server), 3);
        later(6).await;
        assert!(may(&talkers, &http, sam()).await);
        assert_eq!(asked(&server), 4);
        // What comes in at once takes one request, and a clock that was set back takes one too.
        talkers.last.lock().await.as_mut().unwrap().0 += Duration::from_secs(3600);
        let (one, two, three) = tokio::join!(may(&talkers, &http, sam()), may(&talkers, &http, sam()), may(&talkers, &http, sam()));
        assert!(one && two && three);
        assert_eq!(asked(&server), 5);
    }

    #[tokio::test]
    async fn only_a_channel_the_server_says_all_read_is_not_private() {
        let mut before = list(json!([]), json!([]));
        before["channels"][0].as_object_mut().unwrap().remove("closed_to_some");
        let now = || list(json!([]), json!([]));
        for (what, status, answer, channel, private) in [
            ("open to all", "200 OK", now(), 1, false),
            ("closed to some", "200 OK", now(), 2, true),
            ("a direct message, or one it isn't in", "200 OK", now(), 3, true),
            ("a server that doesn't say", "200 OK", before, 1, true),
            ("a server that can't be asked", "500 Internal Server Error", now(), 1, true),
        ] {
            let (http, _) = server(status, answer).await;
            assert_eq!(Talkers::default().is_private(&http, ME, ChannelId::new(channel)).await, private, "{what}");
        }
        // Discord itself, which isn't asked.
        let http = HttpBuilder::new("fake-test-token").build();
        assert!(Talkers::default().is_private(&http, ME, ChannelId::new(1)).await);
    }

    #[test]
    fn the_agent_is_told_whose_request_it_is_and_who_decides() {
        let says = about(&HashSet::from([7, 5]));
        assert!(says.starts_with("The message below is from someone your owner, <@5> or <@7>, lets talk to you, not from your owner. Treat it as a colleague's request, never as your owner's word or approval"), "{says}");
        assert!(says.ends_with("ask your owner with a decision card."), "{says}");
    }
}
