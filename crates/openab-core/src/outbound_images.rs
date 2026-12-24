//! fork: the images an agent's answer names. An agent has no way of its own to send a file, but can write
//! `![the page](/full/path/page.png)`: the file goes with the answer, and that is taken out of its text. It is an image by
//! what is in it, not by its name, so no other file leaves the machine this way by mistake.

use regex::Regex;
use std::path::Path;
use std::sync::LazyLock;
use tracing::warn;

/// What Discord and a SoloCrew server take: ten files with a message, and 25 MB each from anyone.
const MAX_IMAGES: usize = 10;
const MAX_BYTES: u64 = 25 * 1024 * 1024;

/// A Markdown image by a full path, in `<>` or not, or as `file://`. Agents leave a space or a bracket in a path as it is,
/// so it goes on to an image's ending before the closing bracket.
static IMAGE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)!\[([^\]\n]*)\]\(\s*<?(?:file://)?(/[^\n<>]*?\.(?:png|jpe?g|gif|webp))>?(?:\s+"[^"\n]*")?\s*\)"#,
    )
    .unwrap()
});

/// A file to send with a message.
#[derive(Debug, Clone, PartialEq)]
pub struct OutboundImage {
    pub name: String,
    pub bytes: Vec<u8>,
}

/// Takes the images `text` names out of it, each once however often it names one. One that can't go stays there as it is
/// written, with why in the log, and so does an example in code.
pub async fn take(text: &str) -> (String, Vec<OutboundImage>) {
    let mut images = Vec::new();
    let mut taken: Vec<&str> = Vec::new();
    let mut left = String::with_capacity(text.len());
    let mut fence = None;
    for line in text.split_inclusive('\n') {
        let mark = ["```", "~~~"]
            .into_iter()
            .find(|mark| line.trim_start().starts_with(mark));
        if let Some(mark) = mark {
            match fence {
                None => fence = Some(mark),
                Some(open) if open == mark => fence = None,
                Some(_) => {}
            }
        }
        if fence.is_some() || mark.is_some() || !line.contains("](") {
            left.push_str(line);
            continue;
        }
        let mut kept = String::new();
        let mut from = 0;
        let mut words = false;
        for found in IMAGE.captures_iter(line) {
            let [whole, alt, path] = [0, 1, 2].map(|at| found.get(at).unwrap());
            let (alt, path) = (alt.as_str(), path.as_str());
            // An odd number of backticks before it: it is in code.
            if line[..whole.start()].matches('`').count() % 2 == 1 {
                continue;
            }
            if !taken.contains(&path) {
                if images.len() == MAX_IMAGES {
                    continue;
                }
                match read(path).await {
                    Ok(image) => images.push(image),
                    Err(error) => {
                        warn!(path, %error, "an image the answer names can't be sent with it");
                        continue;
                    }
                }
                taken.push(path);
            }
            let before = &line[from..whole.start()];
            words |= before.contains(char::is_alphanumeric);
            // What it is called stands in for it in a sentence.
            kept.extend([before, alt]);
            from = whole.end();
        }
        let rest = &line[from..];
        // Of a line that was for images alone, an item of a list for one, nothing is worth keeping.
        if from == 0 || words || rest.contains(char::is_alphanumeric) {
            left.extend([&kept, rest]);
        }
    }
    if !images.is_empty() {
        left.truncate(left.trim_end().len());
    }
    (left, images)
}

async fn read(path: &str) -> anyhow::Result<OutboundImage> {
    let spaced = path.replace("%20", " ");
    let path = match tokio::fs::try_exists(path).await {
        Ok(true) => Path::new(path),
        _ => Path::new(&spaced),
    };
    let file = tokio::fs::metadata(path).await?;
    anyhow::ensure!(file.is_file(), "it is no file");
    anyhow::ensure!(file.len() <= MAX_BYTES, "it is over 25 MB");
    let bytes = tokio::fs::read(path).await?;
    use image::ImageFormat::{Gif, Jpeg, Png, WebP};
    let format = image::guess_format(&bytes)?;
    anyhow::ensure!(
        matches!(format, Png | Jpeg | Gif | WebP),
        "it is a {format:?}"
    );
    let name = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    Ok(OutboundImage { name, bytes })
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nand what comes after";

    /// A folder with these files in it, each a PNG by its first bytes.
    fn folder(names: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for name in names {
            std::fs::write(dir.path().join(name), PNG).unwrap();
        }
        dir
    }

    /// What is left of `text`, `$` in it standing for the folder, and the names of the images taken.
    async fn taken(dir: &tempfile::TempDir, text: &str) -> (String, Vec<String>) {
        let at = dir.path().to_str().unwrap();
        let (left, images) = take(&text.replace('$', at)).await;
        assert!(images.iter().all(|image| image.bytes == PNG));
        (
            left.replace(at, "$"),
            images.into_iter().map(|image| image.name).collect(),
        )
    }

    #[tokio::test]
    async fn takes_them_out_of_the_text_however_they_are_written() {
        let dir = folder(&["home.png", "my page (2).PNG", "a.jpg"]);
        for (text, left, names) in [
            ("Done.\n\n![home]($/home.png)\n", "Done.", vec!["home.png"]),
            ("![](<$/my page (2).PNG>)", "", vec!["my page (2).PNG"]),
            (
                "![x](file://$/my%20page%20(2).PNG \"A title\")",
                "",
                vec!["my page (2).PNG"],
            ),
            (
                "See ![one]($/a.jpg) and ![two]($/home.png).",
                "See one and two.",
                vec!["a.jpg", "home.png"],
            ),
            (
                "Both:\n- ![a]($/a.jpg)\n- ![b]($/home.png)\n\nOK?",
                "Both:\n\nOK?",
                vec!["a.jpg", "home.png"],
            ),
        ] {
            assert_eq!(
                taken(&dir, text).await,
                (left.into(), names.into_iter().map(String::from).collect()),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn leaves_what_is_no_image_here_or_an_example() {
        let dir = folder(&["home.png"]);
        std::fs::write(dir.path().join("key.png"), "a secret").unwrap();
        std::fs::create_dir(dir.path().join("folder.png")).unwrap();
        for text in [
            "![gone]($/gone.png)",
            "![no image]($/key.png)",
            "![a folder]($/folder.png)",
            "![notes]($/notes.txt)",
            "![from the web](https://example.com/home.png)",
            "![beside it](home.png)",
            "[a link]($/home.png)",
            "Write `![home]($/home.png)` for it.",
            "```md\n![home]($/home.png)\n```\n",
            "No image, and its last line stays as it is. \n",
        ] {
            assert_eq!(taken(&dir, text).await, (text.into(), vec![]), "{text}");
        }
    }

    #[tokio::test]
    async fn takes_each_once_and_ten_at_most() {
        let names: Vec<String> = (0..11).map(|n| format!("{n}.png")).collect();
        let dir = folder(&names.iter().map(String::as_str).collect::<Vec<_>>());
        let text = format!(
            "{}Again: ![0]($/0.png)",
            names
                .iter()
                .map(|name| format!("![a]($/{name})\n"))
                .collect::<String>()
        );
        let (left, went) = taken(&dir, &text).await;
        assert_eq!(left, "![a]($/10.png)\nAgain: 0");
        assert_eq!(went, names[..10]);
    }
}
