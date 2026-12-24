//! fork: the images an agent's answer names, and the text files (`.md`, `.txt`), which go the same way. An agent has no way
//! of its own to send a file, but can write `![the page](/full/path/page.png)` on a line of its own: the file goes with the
//! answer, and the line is taken out of its text. Within other words, in a quote or in code it is part of those, someone
//! else's or an example. A file goes by what is in it as well as by its name, so that nothing else leaves the machine this
//! way.

use image::ImageFormat::{Gif, Jpeg, Png, WebP};
use pulldown_cmark::{Event, Parser, Tag};
use regex::Regex;
use std::path::Path;
use std::sync::LazyLock;
use tracing::warn;

/// What Discord and a SoloCrew server take: ten files with a message, and 25 MB each from anyone.
const MAX_IMAGES: usize = 10;
const MAX_BYTES: u64 = 25 * 1024 * 1024;

/// A line that is a Markdown image, or a text file written as one, by a full path, in `<>` or not, or as `file://`; a list's mark may stand before it.
/// Agents leave a space or a bracket in a path as it is.
static IMAGE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^ {0,3}(?:(?:[-*+]|\d{1,3}[.)]) +)?!\[[^\]]*\]\(\s*<?(?:file://)?(/[^<>]*\.(?i:png|jpe?g|gif|webp|md|txt))>?(?:\s+"[^"]*")?\s*\)\s*$"#,
    )
    .unwrap()
});

/// A file to send with a message.
#[derive(Debug, Clone, PartialEq)]
pub struct OutboundImage {
    /// The line of the answer that names it.
    pub line: String,
    pub name: String,
    pub mime: &'static str,
    pub bytes: Vec<u8>,
}

/// What an answer says when its files were refused: which those were.
pub fn unsent(images: &[OutboundImage]) -> String {
    let lines: String = images
        .iter()
        .map(|image| format!("\n{}", image.line))
        .collect();
    format!("⚠️ The files of this answer couldn't be sent:{lines}")
}

/// Takes the lines that name images out of `text`, each image once however often it is named. A line whose image can't go
/// stays as it is written, with why in the log.
pub async fn take(text: &str) -> (String, Vec<OutboundImage>) {
    let mut images = Vec::new();
    let mut taken = Vec::new();
    let mut left = String::with_capacity(text.len());
    let code: Vec<_> = Parser::new(text)
        .into_offset_iter()
        .filter(|(event, _)| matches!(event, Event::Start(Tag::CodeBlock(_))))
        .map(|(_, range)| range)
        .collect();
    let mut end = 0;
    let mut after_taken = false;
    for line in text.split_inclusive('\n') {
        let start = end;
        end += line.len();
        // Of the blank lines around one that is taken out, one is enough.
        let is_gap = std::mem::take(&mut after_taken) && line.trim().is_empty();
        if is_gap && (left.is_empty() || left.ends_with("\n\n")) {
            continue;
        }
        let in_code = code.iter().any(|code| code.start < end && start < code.end);
        let named = IMAGE.captures(line).filter(|_| !in_code);
        let Some(mut path) = named.map(|found| found[1].to_string()) else {
            left.push_str(line);
            continue;
        };
        if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
            path = path.replace("%20", " ");
        }
        if taken.contains(&path) {
            after_taken = true;
            continue;
        }
        if images.len() == MAX_IMAGES {
            left.push_str(line);
            continue;
        }
        match read(Path::new(&path), line).await {
            Ok(image) => {
                images.push(image);
                taken.push(path);
                after_taken = true;
            }
            Err(error) => {
                warn!(path, %error, "an image the answer names can't be sent with it");
                left.push_str(line);
            }
        }
    }
    if !images.is_empty() {
        left.truncate(left.trim_end().len());
    }
    (left, images)
}

async fn read(path: &Path, line: &str) -> anyhow::Result<OutboundImage> {
    let file = tokio::fs::metadata(path).await?;
    anyhow::ensure!(file.is_file(), "it is no file");
    anyhow::ensure!(file.len() <= MAX_BYTES, "it is over 25 MB");
    let bytes = tokio::fs::read(path).await?;
    let mime = mime_of(path, &bytes)?;
    let name = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    Ok(OutboundImage {
        line: line.trim().to_string(),
        name,
        mime,
        bytes,
    })
}

fn mime_of(path: &Path, bytes: &[u8]) -> anyhow::Result<&'static str> {
    let is = |kind: &str| {
        path.extension()
            .is_some_and(|its| its.eq_ignore_ascii_case(kind))
    };
    if is("md") || is("txt") {
        let is_text =
            std::str::from_utf8(bytes).is_ok_and(|text| !text.is_empty() && !text.contains('\0'));
        anyhow::ensure!(is_text, "it is no text");
        return Ok(if is("md") {
            "text/markdown"
        } else {
            "text/plain"
        });
    }
    let format = image::guess_format(bytes)?;
    anyhow::ensure!(
        matches!(format, Png | Jpeg | Gif | WebP),
        "it is a {format:?}"
    );
    // Its head says how large it is, which something that only starts like one doesn't.
    image::ImageReader::with_format(std::io::Cursor::new(bytes), format).into_dimensions()?;
    Ok(format.to_mime_type())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn png() -> Vec<u8> {
        let mut bytes = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(2, 1)
            .write_to(&mut bytes, Png)
            .unwrap();
        bytes.into_inner()
    }

    fn folder(files: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for name in files {
            std::fs::write(dir.path().join(name), png()).unwrap();
        }
        dir
    }

    /// `text` with `$` for the folder: what is left of it, and the names of the images that go.
    async fn taken(dir: &tempfile::TempDir, text: &str) -> (String, Vec<String>) {
        let at = dir.path().to_str().unwrap();
        let (left, images) = take(&text.replace('$', at)).await;
        assert!(images
            .iter()
            .all(|each| each.bytes == png() && each.mime == "image/png"));
        let names = images.into_iter().map(|each| each.name).collect();
        (left.replace(at, "$"), names)
    }

    #[tokio::test]
    async fn takes_them_out_of_the_text_however_they_are_written() {
        let dir = folder(&["home.png", "home ios.PNG", "home (2).png", "頁 1.png"]);
        for (text, left, names) in [
            ("Done.\n\n![home]($/home.png)\n", "Done.", vec!["home.png"]),
            (
                "![](<$/home ios.PNG>)\n![a](file://$/home%20ios.PNG)",
                "",
                vec!["home ios.PNG"],
            ),
            (
                "- ![a]($/home (2).png)\n  ![b]($/頁 1.png \"b\")\r\nBoth.",
                "Both.",
                vec!["home (2).png", "頁 1.png"],
            ),
            (
                "```one``` line\n![home]($/home.png)",
                "```one``` line",
                vec!["home.png"],
            ),
            (
                "```\ncode\n```\n1. ![home]($/home.png)",
                "```\ncode\n```",
                vec!["home.png"],
            ),
            ("> Home?\n![home]($/home.png)", "> Home?", vec!["home.png"]),
            (
                "Both:\n\n![a]($/home.png)\n\n![b]($/頁 1.png)\n\nFine?",
                "Both:\n\nFine?",
                vec!["home.png", "頁 1.png"],
            ),
            (
                "![a]($/home.png)\n\nFine?\n\n\nTell me.",
                "Fine?\n\n\nTell me.",
                vec!["home.png"],
            ),
        ] {
            let names: Vec<String> = names.into_iter().map(String::from).collect();
            assert_eq!(taken(&dir, text).await, (left.to_string(), names), "{text}");
        }
    }

    #[tokio::test]
    async fn leaves_what_is_part_of_something_else() {
        let dir = folder(&["home.png"]);
        for text in [
            "> ![home]($/home.png)",
            "See ![home]($/home.png)",
            "\u{1f44d} ![home]($/home.png)",
            "`![home]($/home.png)`",
            "    ![home]($/home.png)",
            "\\![home]($/home.png)",
            "[![home]($/home.png)](https://example.com)",
            "[home]($/home.png)",
            "```\n![home]($/home.png)\n```",
            "~~~md\n```\n![home]($/home.png)\n~~~",
            "````md\n```\n![home]($/home.png)\n```\n![home]($/home.png)\n````",
            "1. ```md\n   ![home]($/home.png)\n   ```",
            "![home](https://example.com/home.png)",
            "![home](home.png)",
        ] {
            assert_eq!(
                taken(&dir, text).await,
                (text.to_string(), vec![]),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn leaves_what_is_no_image() {
        let dir = folder(&[]);
        std::fs::write(dir.path().join("key.png"), "a secret").unwrap();
        std::fs::write(dir.path().join("start.png"), b"\x89PNG\r\n\x1a\na secret").unwrap();
        std::fs::create_dir(dir.path().join("folder.png")).unwrap();
        for name in ["key.png", "start.png", "folder.png", "none.png"] {
            let text = format!("![a]($/{name})");
            assert_eq!(taken(&dir, &text).await, (text.clone(), vec![]), "{name}");
        }
    }

    #[tokio::test]
    async fn takes_text_files_as_well() {
        let dir = folder(&["home.png"]);
        let text = "# 會議紀錄\r\n\n- 甲\n";
        for name in ["last event.md", "NOTES.TXT"] {
            std::fs::write(dir.path().join(name), text).unwrap();
        }
        let at = dir.path().to_str().unwrap();
        let answer =
            "Which?\n\n![last event.md]($/last event.md)\n![a]($/home.png)\n![](<$/NOTES.TXT>)";
        let (left, files) = take(&answer.replace('$', at)).await;
        assert_eq!(left, "Which?");
        let sent: Vec<_> = files
            .iter()
            .map(|file| (file.name.as_str(), file.mime))
            .collect();
        assert_eq!(
            sent,
            [
                ("last event.md", "text/markdown"),
                ("home.png", "image/png"),
                ("NOTES.TXT", "text/plain")
            ]
        );
        assert!(files[0].bytes == text.as_bytes() && files[2].bytes == text.as_bytes());
    }

    #[tokio::test]
    async fn leaves_what_is_no_text() {
        let dir = folder(&["image.md"]);
        std::fs::write(dir.path().join("empty.md"), "").unwrap();
        std::fs::write(dir.path().join("data.txt"), b"a\0b").unwrap();
        std::fs::write(dir.path().join("notes.rtf"), "text").unwrap();
        std::fs::write(dir.path().join("notes.md"), "text").unwrap();
        for text in [
            "![a]($/image.md)",
            "![a]($/empty.md)",
            "![a]($/data.txt)",
            "![a]($/notes.rtf)",
            "[notes.md]($/notes.md)",
            "- [a]($/notes.md)",
        ] {
            assert_eq!(
                taken(&dir, text).await,
                (text.to_string(), vec![]),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn takes_each_once_and_ten_at_most() {
        let names: Vec<String> = (0..11).map(|n| format!("{n}.png")).collect();
        let dir = folder(&names.iter().map(String::as_str).collect::<Vec<_>>());
        let all: String = names
            .iter()
            .map(|name| format!("![a]($/{name})\n"))
            .collect();
        let (left, went) = taken(&dir, &format!("{all}Again:\n![0]($/0.png)")).await;
        assert_eq!(left, "![a]($/10.png)\nAgain:");
        assert_eq!(went, names[..10]);
    }
}
