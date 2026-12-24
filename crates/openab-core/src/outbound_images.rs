//! fork: the images an agent's answer names. An agent has no way of its own to send a file, but can write
//! `![the page](/full/path/page.png)` on a line of its own: the file goes with the answer, and the line is taken out of its
//! text. Within other words, in a quote or in code it is part of those, someone else's or an example. A file goes by what is
//! in it as well as by its name, so that nothing but an image leaves the machine this way.

use image::ImageFormat::{Gif, Jpeg, Png, WebP};
use regex::Regex;
use std::path::Path;
use std::sync::LazyLock;
use tracing::warn;

/// What Discord and a SoloCrew server take: ten files with a message, and 25 MB each from anyone.
const MAX_IMAGES: usize = 10;
const MAX_BYTES: u64 = 25 * 1024 * 1024;

/// A line that is a Markdown image by a full path, in `<>` or not, or as `file://`; a list's mark may stand before it.
/// Agents leave a space or a bracket in a path as it is.
static IMAGE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^ {0,3}(?:[-*+] +)?!\[[^\]]*\]\(\s*<?(?:file://)?(/[^<>]*\.(?i:png|jpe?g|gif|webp))>?(?:\s+"[^"]*")?\s*\)\s*$"#,
    )
    .unwrap()
});

/// A file to send with a message.
#[derive(Debug, Clone, PartialEq)]
pub struct OutboundImage {
    pub name: String,
    pub mime: &'static str,
    pub bytes: Vec<u8>,
}

/// Takes the lines that name images out of `text`, each image once however often it is named. A line whose image can't go
/// stays as it is written, with why in the log.
pub async fn take(text: &str) -> (String, Vec<OutboundImage>) {
    let mut images = Vec::new();
    let mut taken = Vec::new();
    let mut left = String::with_capacity(text.len());
    let mut fence = None;
    for line in text.split_inclusive('\n') {
        let start = line.trim();
        let mark = ["```", "~~~"].into_iter().find(|mark| {
            // One that closes on the same line opens nothing.
            start.starts_with(mark) && (fence.is_some() || !start[mark.len()..].contains(mark))
        });
        let in_code = fence.is_some() || mark.is_some();
        match (fence, mark) {
            (None, _) => fence = mark,
            (Some(open), Some(mark)) if open == mark => fence = None,
            _ => {}
        }
        let named = IMAGE.captures(line).filter(|_| !in_code);
        let Some(mut path) = named.map(|found| found[1].to_string()) else {
            left.push_str(line);
            continue;
        };
        if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
            path = path.replace("%20", " ");
        }
        if taken.contains(&path) {
            continue;
        }
        if images.len() == MAX_IMAGES {
            left.push_str(line);
            continue;
        }
        match read(Path::new(&path)).await {
            Ok(image) => {
                images.push(image);
                taken.push(path);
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

async fn read(path: &Path) -> anyhow::Result<OutboundImage> {
    let file = tokio::fs::metadata(path).await?;
    anyhow::ensure!(file.is_file(), "it is no file");
    anyhow::ensure!(file.len() <= MAX_BYTES, "it is over 25 MB");
    let bytes = tokio::fs::read(path).await?;
    let format = image::guess_format(&bytes)?;
    anyhow::ensure!(
        matches!(format, Png | Jpeg | Gif | WebP),
        "it is a {format:?}"
    );
    // Its head says how large it is, which something that only starts like one doesn't.
    image::ImageReader::with_format(std::io::Cursor::new(&bytes), format).into_dimensions()?;
    let name = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    Ok(OutboundImage {
        name,
        mime: format.to_mime_type(),
        bytes,
    })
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
