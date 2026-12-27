use unicode_segmentation::UnicodeSegmentation;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// Byte index after at most `max_chars` (>=1) Unicode scalar values — a last-resort
/// split used ONLY when a single grapheme cluster is itself wider than the target width.
/// It splits inside the cluster by codepoint (unavoidable: a cluster wider than the
/// whole limit cannot be both kept intact and fit) so every emitted chunk still honors
/// the caller's hard char limit. Guarantees forward progress (>=1 char).
fn codepoint_split_point(s: &str, max_chars: usize) -> usize {
    s.char_indices()
        .nth(max_chars.max(1))
        .map_or(s.len(), |(i, _)| i)
}

/// Byte index at which to cut `s` so the prefix is at most `max_chars` Unicode scalar
/// values **without splitting a grapheme cluster** (emoji, ZWJ sequences, regional-
/// indicator flags, VS16, combining marks all stay whole). When `word_wrap` and the cut
/// would land mid-word, it backtracks to just after the last whitespace in the prefix so
/// words / CJK runs are not broken mid-token. Returns `0` when not even the first
/// grapheme fits in `max_chars` (the caller decides whether to flush or force it).
fn split_point(s: &str, max_chars: usize, word_wrap: bool) -> usize {
    let mut chars = 0usize;
    let mut byte = 0usize;
    let mut last_ws_byte = 0usize; // byte index just past the last whitespace grapheme
    for (start, g) in s.grapheme_indices(true) {
        let g_chars = g.chars().count();
        if chars + g_chars > max_chars {
            break;
        }
        chars += g_chars;
        byte = start + g.len();
        if g.chars().all(char::is_whitespace) {
            last_ws_byte = byte;
        }
    }
    if word_wrap && byte < s.len() && last_ws_byte > 0 {
        return last_ws_byte;
    }
    byte
}

/// Split text into chunks at line boundaries, each <= limit Unicode characters (UTF-8 safe).
/// Discord's message limit counts Unicode characters, not bytes.
///
/// Fenced code blocks (``` ... ```) are handled specially: if a split falls inside a
/// code block, the current chunk is closed with ``` and the next chunk is reopened with
/// the original opener (preserving language tag), so each chunk renders correctly.
///
/// Hard-splitting an over-long line breaks on **grapheme cluster** boundaries (never
/// mid-emoji / ZWJ sequence / combining mark / CJK codepoint); outside code fences it
/// also prefers whitespace boundaries so words stay intact.
///
/// Invariant: every returned chunk satisfies `chunk.chars().count() <= limit`. A single
/// grapheme cluster wider than `limit` is split by codepoint as a last resort so the
/// limit still holds (such a cluster cannot be kept intact and also fit).
pub fn split_message(text: &str, limit: usize) -> Vec<String> {
    if text.chars().count() <= limit {
        return vec![text.to_string()];
    }

    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut current_len: usize = 0;
    // When inside a fenced code block, holds the full opener line (e.g. "```rust").
    let mut fence_opener: Option<String> = None;

    // Cost of appending "\n```" to close a fence before emitting a chunk.
    const CLOSE_COST: usize = 4; // '\n' + '`' + '`' + '`'

    for line in text.split('\n') {
        let line_chars = line.chars().count();
        let is_fence_line = line.starts_with("```");

        // Determine overhead that must be reserved when inside a fence.
        // fork: or when this line opens one, as the next may not fit.
        let close_reserve = if fence_opener.is_some() != is_fence_line {
            CLOSE_COST
        } else {
            0
        };

        // Check whether appending this line (+ newline separator + close reserve) overflows.
        if !current.is_empty() && current_len + 1 + line_chars + close_reserve > limit {
            // Emit current chunk, closing fence if needed.
            if let Some(ref opener) = fence_opener {
                if !is_fence_line {
                    current.push_str("\n```");
                }
                chunks.push(std::mem::take(&mut current));
                // Reopen fence in next chunk with full opener (preserves language tag).
                current.push_str(opener);
                current_len = opener.chars().count();

                if is_fence_line {
                    // The closing fence marker itself triggers the split.
                    fence_opener = None;
                    current.push('\n');
                    current_len += 1;
                    current.push_str(line);
                    current_len += line_chars;
                    continue;
                } else if current_len + 1 + line_chars + CLOSE_COST <= limit {
                    // Line fits in the reopened chunk (with room for \n + line + close marker).
                    current.push('\n');
                    current_len += 1;
                    current.push_str(line);
                    current_len += line_chars;
                    continue;
                }
                // Otherwise: line doesn't fit even in a fresh reopened chunk.
                // Fall through to the normal line-processing logic below,
                // which will hit the hard-split path if line_chars > limit,
                // or the normal append path otherwise.
            } else {
                chunks.push(std::mem::take(&mut current));
                current_len = 0;
            }
        }

        // Newline separator between lines within a chunk.
        if !current.is_empty() {
            current.push('\n');
            current_len += 1;
        }

        // Track fence state.
        if is_fence_line {
            if fence_opener.is_some() {
                fence_opener = None;
            } else {
                fence_opener = Some(line.to_string());
            }
        }

        // Hard-split: single line exceeds available space.
        // This triggers when the line itself is longer than limit, OR when the
        // line doesn't fit in the current chunk even after accounting for fence
        // close overhead (e.g. after a reopen where opener already consumed space).
        let effective_avail = if fence_opener.is_some() {
            limit.saturating_sub(current_len + CLOSE_COST)
        } else {
            limit.saturating_sub(current_len)
        };
        if line_chars > effective_avail {
            let overhead = if let Some(ref opener) = fence_opener {
                // opener + '\n' at start, '\n```' at end
                opener.chars().count() + 1 + CLOSE_COST
            } else {
                0
            };
            // If limit can't even fit overhead, fall back to unfenced hard-split.
            let capacity = limit.saturating_sub(overhead);
            if let Some(opener) = fence_opener.as_ref().filter(|_| capacity > 0) {
                // Fenced hard-split: each mid chunk = opener\n + chars + \n```.
                // Grapheme-safe (never split an emoji / ZWJ / combining mark); no
                // word-wrap — code must not be reflowed at spaces.
                let opener_len = opener.chars().count();
                let mut rest = line;

                // Fill remaining space in current chunk first.
                let avail_first = if current_len > 0 {
                    limit.saturating_sub(current_len + CLOSE_COST)
                } else {
                    capacity
                };
                let cut = split_point(rest, avail_first, false);
                current.push_str(&rest[..cut]);
                current_len += rest[..cut].chars().count();
                rest = &rest[cut..];

                while !rest.is_empty() {
                    // Close current fenced chunk.
                    current.push_str("\n```");
                    chunks.push(std::mem::take(&mut current));
                    // Reopen.
                    current.push_str(opener);
                    current.push('\n');
                    current_len = opener_len + 1;
                    let mut cut = split_point(rest, capacity, false);
                    if cut == 0 {
                        // grapheme wider than capacity → codepoint-split to stay <= limit
                        cut = codepoint_split_point(rest, capacity);
                    }
                    current.push_str(&rest[..cut]);
                    current_len += rest[..cut].chars().count();
                    rest = &rest[cut..];
                }
            } else {
                // Plain hard-split (no fence or limit too small for fence wrapping).
                // Grapheme-safe + prefer whitespace boundaries so words / CJK / emoji
                // stay intact.
                let mut rest = line;
                while !rest.is_empty() {
                    let avail = limit.saturating_sub(current_len);
                    let mut cut = split_point(rest, avail, true);
                    if cut == 0 {
                        if current.is_empty() {
                            // grapheme wider than limit → codepoint-split to stay <= limit
                            cut = codepoint_split_point(rest, avail);
                        } else {
                            // Nothing more fits in this chunk — flush and retry fresh.
                            chunks.push(std::mem::take(&mut current));
                            current_len = 0;
                            continue;
                        }
                    }
                    current.push_str(&rest[..cut]);
                    current_len += rest[..cut].chars().count();
                    rest = &rest[cut..];
                    if !rest.is_empty() {
                        chunks.push(std::mem::take(&mut current));
                        current_len = 0;
                    }
                }
            }
        } else {
            current.push_str(line);
            current_len += line_chars;
        }
    }

    if !current.is_empty() {
        // Close any trailing open fence.
        if fence_opener.is_some() {
            current.push_str("\n```");
        }
        chunks.push(current);
    }
    chunks
}

/// Shorten a prompt into a thread title: one line without who is mentioned or URLs, those of GitHub issues collapsed, as
/// wide as 40 letters at most. A Chinese character is as wide as two.
pub fn shorten_thread_name(prompt: &str) -> String {
    use std::sync::LazyLock;
    static GH_RE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(&format!(r"https?://github\.com/([^/]+/[^/]+)/(issues|pull)/(\d+)(?:[/?#][^{NOT_URL}]*)?")).unwrap()
    });
    // Brackets round a URL alone, and what comes between one and a mark after it.
    static LEFT_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"[(（]\s*\n\s*[)）]|[，、；：]?\s*\n\s*([，。、；：！？）」』】])").unwrap());
    let cleaned = without_ids_and_links(&GH_RE.replace_all(prompt, "$1#$3"));
    // A URL is a line break in between, of which there are none otherwise.
    let words = one_line(&LEFT_RE.replace_all(&URL_RE.replace_all(&cleaned, "\n"), "$1"));
    // Where hardly more than "Summarise" or "幫我看一下" is left, what site it is about tells more.
    let name = if words.width() >= 12 { words.into() } else { URL_RE.replace_all(&cleaned, "$1") };
    let name = name.trim_matches(LOOSE);
    if name.is_empty() {
        // Nothing but mentions, or a picture alone: a thread can't be opened without a name.
        return "New conversation".to_string();
    }
    let mut room = 40;
    let fits = |c: &char| {
        // At least one, as the server counts characters, those that show nothing among them.
        room -= c.width().unwrap_or(0).max(1) as i32;
        room >= 0
    };
    shorten_at_word(name, name.chars().take_while(fits).count())
}

/// What no name ends with.
const LOOSE: [char; 9] = [' ', ',', ';', ':', '，', '。', '；', '：', '、'];

/// What a URL ends before: Chinese may follow with no space.
const NOT_URL: &str = r"\s)>\x{2E80}-\x{9FFF}\x{FF00}-\x{FFEF}";

/// A URL, its host for `$1`, with the brackets that are part of it.
static URL_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    regex::Regex::new(&format!(r"https?://([^/?#{NOT_URL}]+)(?:\([^{NOT_URL}]*\)|[^{NOT_URL}])*")).unwrap()
});

/// One line without mentions of people, roles and channels and custom emoji, which are IDs here, without the @(role)
/// and @(user) that resolve_mentions() leaves, and with a Markdown link's words alone.
pub(crate) fn without_ids_and_links(text: &str) -> String {
    use std::sync::LazyLock;
    static MENTION_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"\s*(?:<(?:@[!&]?|#|a?:\w+:)\d+>|@\((?:role|user)\))").unwrap());
    static LINK_RE: LazyLock<regex::Regex> =
        LazyLock::new(|| regex::Regex::new(r"!?\[([^\]]+)\]\([^)]*\)|<(https?://[^>\s]+)>").unwrap());
    one_line(&LINK_RE.replace_all(&MENTION_RE.replace_all(text, ""), "$1$2"))
}

pub(crate) fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) fn is_cjk(c: char) -> bool {
    matches!(c, '\u{2E80}'..='\u{9FFF}' | '\u{F900}'..='\u{FAFF}' | '\u{FF00}'..='\u{FFEF}' | '\u{20000}'..='\u{3FFFF}')
}

/// The start of `line`, `max` characters at most and "..." where some is left out, never cut inside a word or a URL
/// (one is its host then). Chinese and Japanese put no spaces between words, so there it ends at punctuation or
/// a space if it can.
/// shortcut: a Chinese clause longer than `max` may be cut inside a word, telling words apart takes a dictionary.
pub(crate) fn shorten_at_word(line: &str, max: usize) -> String {
    if line.chars().count() <= max {
        return line.to_string();
    }
    let line = URL_RE.replace_all(line, "$1");
    let chars: Vec<char> = line.chars().collect();
    if chars.len() <= max {
        return line.into_owned();
    }
    // Not in 14：30, nor after a comma in English, where a space further on is as good.
    let at_mark = |i: &usize| {
        "，。！？；、".contains(chars[i - 1])
            || (chars[i - 1] == '：' || (",?!;:".contains(chars[i - 1]) && is_cjk(chars[i - 2])))
                && !chars[*i].is_ascii_alphanumeric()
    };
    let at_space = |i: &usize| chars[i - 1] == ' ' || chars[*i] == ' ';
    let between_words = |i: &usize| {
        let (before, after) = (chars[i - 1], chars[*i]);
        if before == ' ' || after == ' ' {
            return true;
        }
        let katakana = |c| matches!(c, '\u{30A0}'..='\u{30FF}');
        (is_cjk(before) || is_cjk(after))
            && !(katakana(before) && katakana(after))
            // Hiragana ends the word before it.
            && !matches!(after, '\u{3040}'..='\u{309F}')
            && !"，。！？；：、」』）】》〉".contains(after)
            && !"「『（【《〈".contains(before)
    };
    // Not so early that a greeting is all that is left, or the one word before a long path, which is cut at a part.
    let end = (max / 2..=max)
        .rev()
        .find(at_mark)
        .or_else(|| (max / 2..=max).rev().find(at_space))
        .or_else(|| (8..=max).rev().find(between_words))
        .or_else(|| (8..=max).rev().find(|i| "/_-.".contains(chars[i - 1])))
        .unwrap_or(max);
    let start: String = chars[..end].iter().collect();
    format!("{}...", start.trim_end_matches(LOOSE))
}

/// Truncate a string to at most `limit` Unicode characters, keeping the tail
/// (most recent output) for better streaming UX.
pub fn truncate_chars_tail(s: &str, limit: usize) -> String {
    let total = s.chars().count();
    if total <= limit {
        return s.to_string();
    }
    s.chars().skip(total - limit).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_cut_between_words() {
        for (line, name) in [
            // Not a greeting alone.
            (
                "你好，請問一下，這個關於室內植物照顧方式的長篇文章要怎麼整理才能直接貼到我們的網站上面給大家看",
                "你好，請問一下，這個關於室內植物照顧方式的長篇文章要怎麼整理才能直接貼到我們的網...",
            ),
            (
                "Fix crates/openab-core/src/acp/connection_manager_with_long_name.rs please",
                "Fix crates/openab-core/src/acp/...",
            ),
            // At a space, never inside a word.
            ("Compare the quarterly newsletter numbers with last year", "Compare the quarterly newsletter numbers..."),
            // At the end of a clause.
            (
                "這禮拜的電子報開信率掉了一半，可能是什麼原因？我想先知道是標題的問題還是寄送時間的問題",
                "這禮拜的電子報開信率掉了一半，可能是什麼原因？...",
            ),
            // No clause: around an English word, not in it.
            (
                "請幫我把這份關於室內植物照顧方式的長篇文章整理成可以直接貼到網站上的 newsletter 格式",
                "請幫我把這份關於室內植物照顧方式的長篇文章整理成可以直接貼到網站上的...",
            ),
            // At a mark before a space further on, else at the space.
            (
                "這禮拜的電子報開信率掉了一半，可能是什麼原因？我先前有想過是不是因為我們 newsletter 的標題太長了",
                "這禮拜的電子報開信率掉了一半，可能是什麼原因？...",
            ),
            (
                "這禮拜的電子報開信率掉了一半,可能是什麼原因?我先前有想過是不是因為我們 newsletter 的標題太長了",
                "這禮拜的電子報開信率掉了一半,可能是什麼原因?...",
            ),
            (
                "請幫我把這份關於室內植物照顧方式的長篇文章整理成 HTML 格式再直接貼到我們的網站上面給大家看看",
                "請幫我把這份關於室內植物照顧方式的長篇文章整理成 HTML...",
            ),
            (
                "請把室內植物照顧方式的長篇文章還有澆水時間表、施肥時間表跟換盆時間表都整理成一份給大家看",
                "請把室內植物照顧方式的長篇文章還有澆水時間表...",
            ),
            // Not inside a time.
            (
                "請幫我通知所有人這禮拜原本要在早上舉行的讀書會時間已經改到下午的14：30才開始麻煩大家了",
                "請幫我通知所有人這禮拜原本要在早上舉行的讀書會時間已經改到下午的14：30才開始...",
            ),
            // A verb keeps its ending, a katakana word stays whole.
            (
                "冷蔵庫にある卵とトマトとほうれん草を使って子どもと一緒に作れる簡単なスパゲッティの作り方を教えて",
                "冷蔵庫にある卵とトマトとほうれん草を使って子どもと一緒に作れる簡単な...",
            ),
            // A URL that doesn't fit is its host, also right before Chinese.
            (
                "Summarise https://example.com/a/very/long/path?with=query&and=more please",
                "Summarise example.com please",
            ),
            ("看https://example.com/a/very/long/path/of/a/page這篇寫了什麼", "看example.com這篇寫了什麼"),
        ] {
            assert_eq!(shorten_at_word(line, 40), name);
        }
        // One word longer than a name is all that is cut in the middle.
        assert_eq!(shorten_at_word(&"a".repeat(50), 40), format!("{}...", "a".repeat(40)));
    }

    #[test]
    fn a_thread_is_named_after_the_start_of_its_message() {
        for (prompt, name) in [
            ("Fix the login page", "Fix the login page"),
            ("<@123> 幫我看一下\n\n這個", "幫我看一下 這個"),
            ("ask <@!123>, @(role) and <#45> about it", "ask, and about it"),
            // Nothing but a mention, or a picture, still has to open a thread.
            ("<@123>", "New conversation"),
            ("", "New conversation"),
            ("：", "New conversation"),
            ("👍", "👍"),
            // A Chinese character is as wide as two letters.
            ("Compare the quarterly newsletter numbers with last year", "Compare the quarterly newsletter numbers..."),
            ("幫我想三個週末可以帶小孩去的活動，下雨也可以去，各用一句話", "幫我想三個週末可以帶小孩去的活動..."),
            ("幫我看 README 怎麼寫比較清楚，給一個建議就好", "幫我看 README 怎麼寫比較清楚..."),
            ("這週電子報的開信率為什麼掉了一半左右呢", "這週電子報的開信率為什麼掉了一半左右呢"),
            ("這週電子報的開信率為什麼掉了一半左右呢？？", "這週電子報的開信率為什麼掉了一半左右呢？..."),
            ("이번 주 뉴스레터 오픈율이 왜 절반으로 떨어졌는지 원인을 알려 줘", "이번 주 뉴스레터 오픈율이 왜 절반으로..."),
            // Without URLs, but for an issue's number.
            ("see https://github.com/juno/hazel/pull/12", "see juno/hazel#12"),
            ("Look at https://github.com/juno/hazel/pull/12#issuecomment-3567890123", "Look at juno/hazel#12"),
            ("看https://github.com/juno/hazel/pull/12/files的改動", "看juno/hazel#12的改動"),
            ("看https://github.com/juno/hazel/pull/12,https://github.com/juno/hazel/pull/13", "看juno/hazel#12,juno/hazel#13"),
            ("Summarise https://example.com/a/path?with=query&and=more please", "Summarise please"),
            ("看https://example.com/a/page這篇寫了什麼", "看 這篇寫了什麼"),
            ("幫我整理這篇：https://example.com/a", "幫我整理這篇"),
            ("https://example.com/a\n\n幫我整理成三點", "幫我整理成三點"),
            ("https://example.com/a，幫我整理成三點", "幫我整理成三點"),
            // Nor what stood around them.
            ("整理這篇（https://example.com/a）的重點", "整理這篇的重點"),
            ("幫我看https://example.com/a，整理成三點", "幫我看，整理成三點"),
            ("幫我整理這篇：https://example.com/a，然後列三個重點", "幫我整理這篇，然後列三個重點"),
            ("為什麼 useEffect(() => {}, []) 會跑兩次", "為什麼 useEffect(() => {}, []) 會跑兩次"),
            ("Summarise https://en.wikipedia.org/wiki/Rust_(language) please", "Summarise please"),
            // Their host where hardly anything else is left.
            ("看 [這篇](https://example.com/a) 和 <https://example.com/b>", "看 這篇 和 example.com"),
            ("Summarise https://example.com/a", "Summarise example.com"),
            ("幫我把 https://a.example/x 換成 https://b.example/y", "幫我把 a.example 換成 b.example"),
            ("https://example.com/a/page", "example.com"),
            ("看 https://example.com/a/page", "看 example.com"),
        ] {
            assert_eq!(shorten_thread_name(prompt), name);
        }
        // Seven characters each, most of which show nothing. A name of over 100 is refused.
        assert!(shorten_thread_name(&"\u{1F3F4}\u{E0067}\u{E0062}\u{E0065}\u{E006E}\u{E0067}\u{E007F}".repeat(20)).chars().count() < 50);
    }

    #[test]
    fn a_fence_opened_at_the_end_of_a_part_leaves_room_to_close_it() {
        let text = format!("{}\n```\n{}\n```", "a".repeat(28), "b".repeat(20));
        let parts = split_message(&text, 32);
        assert!(
            parts.iter().all(|part| part.chars().count() <= 32),
            "{parts:?}"
        );
    }

    /// Helper: assert every chunk respects the limit.
    fn assert_length_invariant(chunks: &[String], limit: usize) {
        for (i, chunk) in chunks.iter().enumerate() {
            let len = chunk.chars().count();
            assert!(
                len <= limit,
                "chunk {i} has {len} chars, exceeds limit {limit}:\n{chunk}"
            );
        }
    }

    #[test]
    fn no_split_under_limit() {
        let text = "hello\nworld";
        let chunks = split_message(text, 100);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0], text);
    }

    #[test]
    fn plain_text_split_respects_limit() {
        let text = "aaaa\nbbbb\ncccc\ndddd";
        let chunks = split_message(text, 10);
        assert_length_invariant(&chunks, 10);
        assert!(chunks.len() > 1);
    }

    #[test]
    fn fenced_split_preserves_language_tag() {
        // ```rust\n + 1990 chars of content + \n```  — should split
        let content_line = "x".repeat(1990);
        let text = format!("```rust\n{content_line}\nanother line here\n```");
        let chunks = split_message(&text, 2000);
        assert_length_invariant(&chunks, 2000);
        // First chunk should start with ```rust
        assert!(chunks[0].starts_with("```rust"));
        // If split happened, second chunk should reopen with ```rust
        if chunks.len() > 1 {
            assert!(
                chunks[1].starts_with("```rust"),
                "second chunk should reopen with language tag: {}",
                &chunks[1][..chunks[1].len().min(20)]
            );
        }
    }

    #[test]
    fn fenced_split_close_overhead_budgeted() {
        // Construct a fenced block where content + close marker would overflow
        // without proper budgeting.
        // limit=50, opener="```" (3), close="\n```" (4)
        // Available for content per chunk: 50 - 3 - 1 - 4 = 42 (with opener+newline+close)
        let line1 = "a".repeat(40);
        let line2 = "b".repeat(40);
        let text = format!("```\n{line1}\n{line2}\n```");
        let chunks = split_message(&text, 50);
        assert_length_invariant(&chunks, 50);
    }

    #[test]
    fn reopen_path_no_overflow() {
        // Regression: limit=2000, fenced block with a 1996-char line.
        // Old code would produce 2004-char chunk due to reopen + extra \n.
        let content = "x".repeat(1990);
        let text = format!("```rust\n{content}\nshort\n```");
        let chunks = split_message(&text, 2000);
        assert_length_invariant(&chunks, 2000);
    }

    #[test]
    fn hard_split_fenced_respects_limit() {
        // A single very long line inside a fence.
        let long_line = "x".repeat(100);
        let text = format!("```\n{long_line}\n```");
        let chunks = split_message(&text, 20);
        assert_length_invariant(&chunks, 20);
        // All content should be present
        let total_x: usize = chunks
            .iter()
            .map(|c| c.chars().filter(|&ch| ch == 'x').count())
            .sum();
        assert_eq!(total_x, 100);
    }

    #[test]
    fn hard_split_plain_respects_limit() {
        let long_line = "y".repeat(50);
        let text = format!("before\n{long_line}\nafter");
        let chunks = split_message(&text, 10);
        assert_length_invariant(&chunks, 10);
    }

    #[test]
    fn closing_fence_triggers_split() {
        // The closing ``` itself pushes over the limit.
        let content = "a".repeat(44);
        // "```\n" + 44 chars + "\n```" = 3 + 1 + 44 + 1 + 3 = 52
        let text = format!("```\n{content}\n```");
        let chunks = split_message(&text, 50);
        assert_length_invariant(&chunks, 50);
    }

    #[test]
    fn multi_fence_blocks() {
        let text = "text\n```python\ncode1\ncode2\n```\nmore text\n```js\ncode3\n```";
        let chunks = split_message(text, 25);
        assert_length_invariant(&chunks, 25);
    }

    #[test]
    fn fence_balance_across_chunks() {
        // Every chunk should have balanced fences (even number of ``` lines).
        let content = (0..20)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let text = format!("```\n{content}\n```");
        let chunks = split_message(&text, 30);
        assert_length_invariant(&chunks, 30);
        for (i, chunk) in chunks.iter().enumerate() {
            let fence_count = chunk.lines().filter(|l| l.starts_with("```")).count();
            assert!(
                fence_count.is_multiple_of(2),
                "chunk {i} has unbalanced fences ({fence_count}):\n{chunk}"
            );
        }
    }

    #[test]
    fn grapheme_clusters_never_split() {
        use unicode_segmentation::UnicodeSegmentation;
        // multi-codepoint graphemes a char-based split would break: astral emoji,
        // ZWJ family, flag, VS16, astral CJK, plus plain BMP chars.
        let graphemes = ["🎉", "👨‍👩‍👧‍👦", "🇹🇼", "❤️", "𠀀", "a", "你", "🙂"];
        let line: String = graphemes.iter().copied().cycle().take(48).collect();
        // Limits >= the widest grapheme (the 7-scalar ZWJ family) so every grapheme fits
        // and none is split. Graphemes WIDER than the limit are the last-resort codepoint
        // split, covered by `oversized_grapheme_still_respects_limit`.
        for limit in [8, 13, 20] {
            let chunks = split_message(&line, limit);
            // No grapheme split: flattening chunk graphemes reproduces the original
            // grapheme sequence exactly (a split grapheme would re-segment differently).
            let flat: Vec<&str> = chunks.iter().flat_map(|c| c.graphemes(true)).collect();
            let orig: Vec<&str> = line.graphemes(true).collect();
            assert_eq!(flat, orig, "grapheme cluster split at limit {limit}");
        }
    }

    #[test]
    fn plain_hard_split_prefers_whitespace() {
        // A long run of short words: chunks should break at spaces, not mid-word.
        let line = "alpha bravo charlie delta echo foxtrot golf hotel india juliet kilo";
        let chunks = split_message(line, 20);
        assert_length_invariant(&chunks, 20);
        assert!(chunks.len() > 1);
        let rejoined = chunks.iter().map(|c| c.trim()).collect::<Vec<_>>().join(" ");
        assert_eq!(
            rejoined.split_whitespace().collect::<Vec<_>>(),
            line.split_whitespace().collect::<Vec<_>>(),
            "words were broken or lost by the hard-split"
        );
    }

    #[test]
    fn cjk_hard_split_breaks_between_characters() {
        // A long CJK run (no whitespace) must break on codepoint/grapheme bounds and
        // preserve every character.
        let line: String = std::iter::repeat_n('好', 50).collect();
        let chunks = split_message(&line, 10);
        assert_length_invariant(&chunks, 10);
        assert_eq!(chunks.concat(), line);
    }

    #[test]
    fn fenced_hard_split_grapheme_safe() {
        // Emoji inside a code fence: grapheme-safe, all content preserved.
        let content: String = std::iter::repeat("🎉❤️你").take(20).collect();
        let text = format!("```\n{content}\n```");
        let chunks = split_message(&text, 20);
        assert_length_invariant(&chunks, 20);
        let party: usize = chunks.iter().map(|c| c.matches('🎉').count()).sum();
        assert_eq!(party, 20, "emoji lost across fenced hard-split");
    }

    #[test]
    fn oversized_grapheme_still_respects_limit() {
        // A single grapheme wider than the limit must still be bounded to <= limit
        // (last-resort codepoint split) so every chunk stays deliverable; content is
        // preserved byte-exact.
        let family = "👨‍👩‍👧‍👦"; // one grapheme, 7 scalar values
        for limit in [2, 3, 5] {
            let chunks = split_message(family, limit);
            assert_length_invariant(&chunks, limit);
            assert_eq!(chunks.concat(), family, "content lost at limit {limit}");
        }
    }

    #[test]
    fn oversized_grapheme_with_mention_reserve() {
        // Discord path: the caller reduces the limit by a mention-footer reserve before
        // calling split_message; the reduced limit must still hold even when a single
        // grapheme is wider than it, so the footer's reserved capacity is never eaten.
        let text = format!("❤️{fam}{fam}", fam = "👨‍👩‍👧‍👦");
        let limit = 10;
        let reserve = 4;
        let effective = limit - reserve; // 6
        let chunks = split_message(&text, effective);
        assert_length_invariant(&chunks, effective);
        assert_eq!(chunks.concat(), text, "content lost with mention reserve");
    }
}
