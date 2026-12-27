//! Line-oriented Markdown rendering for plain-text IM channels.

pub fn markdown_to_plain(input: &str) -> String {
    render_plain(input, false)
}

pub(crate) fn markdown_to_qq_plain(input: &str) -> String {
    render_plain(input, true)
}

fn render_plain(input: &str, qq: bool) -> String {
    let mut out = String::with_capacity(input.len());
    let mut fence = 0;
    let mut lines = input.split_inclusive('\n');
    let mut pairs = false;
    while let Some(raw) = lines.next() {
        let line = raw.trim_end_matches(['\r', '\n']);
        let trimmed = line.trim();
        let ticks = trimmed.bytes().take_while(|&b| b == b'`').count();
        if fence != 0 {
            if ticks >= fence && ticks == trimmed.len() {
                fence = 0;
            } else {
                out.push_str(raw);
            }
            continue;
        }
        if ticks >= 3 {
            pairs = false;
            let body = &trimmed[ticks..];
            if let Some(code) = body.strip_suffix(&trimmed[..ticks]) {
                out.push_str(code);
                out.push_str(&raw[line.len()..]);
            } else {
                fence = ticks;
            }
            continue;
        }

        let ending = &raw[line.len()..];
        let protected;
        let line = if qq && line.contains('.') {
            protected = prevent_qq_autolink(line);
            protected.as_str()
        } else {
            line
        };
        let trimmed = line.trim();
        let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
        let cells = pair(trimmed);
        pairs &= cells.is_some();
        if let Some((key, value)) = cells
            && (pairs || starts_pair_table(lines.clone()))
        {
            if !pairs {
                pairs = true;
                lines.next(); // Skip the separator along with the header.
                continue;
            }
            out.push_str("• ");
            inline(key, &mut out);
            out.push('：');
            inline(value, &mut out);
        } else if (1..=6).contains(&hashes) && trimmed[hashes..].starts_with(char::is_whitespace) {
            out.push('【');
            inline(trimmed[hashes..].trim(), &mut out);
            out.push('】');
        } else if trimmed == "---" {
            out.push_str("───");
        } else if let Some(item) = trimmed
            .strip_prefix("- ")
            .or_else(|| trimmed.strip_prefix("* "))
        {
            out.push_str(&line[..line.len() - line.trim_start().len()]);
            out.push_str("• ");
            inline(item, &mut out);
        } else if trimmed.starts_with('|') && trimmed.ends_with('|') && trimmed.len() >= 2 {
            let cells = trimmed[1..trimmed.len() - 1].split('|').map(str::trim);
            if cells.clone().all(is_rule) {
                continue;
            }
            for (i, cell) in cells.enumerate() {
                if i > 0 {
                    out.push_str(" | ");
                }
                inline(cell, &mut out);
            }
        } else {
            inline(line, &mut out);
        }
        out.push_str(ending);
    }
    out
}

fn pair(line: &str) -> Option<(&str, &str)> {
    let line = line.strip_prefix('|').unwrap_or(line);
    let line = line.strip_suffix('|').unwrap_or(line);
    let (key, value) = line.split_once('|')?;
    (!value.contains('|')).then(|| (key.trim(), value.trim()))
}

fn is_rule(cell: &str) -> bool {
    let rule = cell.trim_matches(':');
    !rule.is_empty() && rule.bytes().all(|b| b == b'-')
}

fn starts_pair_table<'a>(mut lines: impl Iterator<Item = &'a str>) -> bool {
    matches!(lines.next().and_then(|s| pair(s.trim())), Some((a, b)) if is_rule(a) && is_rule(b))
        && lines.next().is_some_and(|s| pair(s.trim()).is_some())
}

fn prevent_qq_autolink(line: &str) -> String {
    const EXTENSIONS: &[&str] = &[
        "md", "rs", "py", "sh", "go", "ts", "js", "json", "toml", "yaml", "yml", "io", "ai",
    ];
    let mut out = String::with_capacity(line.len());
    let mut in_url = false;
    for (i, ch) in line.char_indices() {
        out.push(ch);
        if ch.is_whitespace() || matches!(ch, '<' | '>' | '"' | '`' | '|' | '，' | '。') {
            in_url = false;
        } else if ch == ':' && line[i..].starts_with("://") {
            in_url = true;
        } else if ch == '.' && !in_url {
            let suffix = &line[i + 1..];
            let end = suffix
                .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .unwrap_or(suffix.len());
            if EXTENSIONS
                .iter()
                .any(|ext| ext.eq_ignore_ascii_case(&suffix[..end]))
            {
                out.push('\u{200b}');
            }
        }
    }
    out
}

fn link(input: &str) -> Option<(&str, &str, &str)> {
    let input = input.strip_prefix('[')?;
    let end = input.find(['[', ']'])?;
    let label = &input[..end];
    let rest = input[end..].strip_prefix("](")?;
    let mut depth = 0;
    for (i, c) in rest.char_indices() {
        match c {
            '(' => depth += 1,
            ')' if depth == 0 => return Some((label, &rest[..i], &rest[i + 1..])),
            ')' => depth -= 1,
            _ => {}
        }
    }
    None
}

fn inline(mut text: &str, out: &mut String) {
    let source = text;
    while !text.is_empty() {
        if let Some((code, rest)) = text.strip_prefix('`').and_then(|s| s.split_once('`')) {
            out.push_str(code);
            text = rest;
        } else if let Some((label, url, rest)) = link(text) {
            if label == url || label.is_empty() {
                out.push_str(url);
            } else {
                inline(label, out);
                out.push_str(" (");
                out.push_str(url);
                out.push(')');
            }
            text = rest;
        } else if let Some((body, rest)) =
            ["***", "**", "__", "~~", "*"].iter().find_map(|marker| {
                let after = text.strip_prefix(marker)?;
                let previous = source[..source.len() - text.len()].chars().next_back();
                if (*marker == "__" && previous.is_some_and(char::is_alphanumeric))
                    || (marker.starts_with('*') && previous == Some('/'))
                {
                    return None;
                }
                let (body, rest) = after.split_once(marker)?;
                if (*marker == "__" && rest.starts_with(char::is_alphanumeric))
                    || (marker.starts_with('*') && body.ends_with('/'))
                {
                    return None;
                }
                (!body.is_empty() && body.trim() == body).then_some((body, rest))
            })
        {
            inline(body, out);
            text = rest;
        } else {
            let ch = text.chars().next().unwrap();
            out.push(ch);
            text = &text[ch.len_utf8()..];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn randomized_markdown_is_bounded_and_fenced_text_stays_literal() {
        let mut cases = crate::test_inputs::Cases(0x0f1a_cabb);
        for _ in 0..1500 {
            let s = cases.text(&[
                "***",
                "__",
                "~~",
                "\x60",
                "\x60\x60\x60",
                "||",
                "|---|",
                "[",
                "](",
                ")",
                "https://",
                "file.rs",
                "src/*.rs",
                "* ",
                "# ",
            ]);
            for render in [markdown_to_plain, markdown_to_qq_plain] {
                let result = render(&s);
                assert!(result.len() <= s.len() * 8, "{s:?}");
                let body = format!("sample {s}\n").replace("\n", "\n> ");
                assert_eq!(
                    render(&format!("\x60\x60\x60\n{body}\n\x60\x60\x60")),
                    format!("{body}\n")
                );
            }
        }
    }

    #[test]
    fn headings_and_inline_markup() {
        assert_eq!(
            markdown_to_plain("# **标题**\n###### End\n#tag\n__bold__ *italic* ~~gone~~ `a*b*`"),
            "【标题】\n【End】\n#tag\nbold italic gone a*b*"
        );
        assert_eq!(
            markdown_to_plain("[**site**](https://a/b(c)) [url](url)"),
            "site (https://a/b(c)) url"
        );
    }

    #[test]
    fn lists_rules_and_tables() {
        assert_eq!(
            markdown_to_plain("- a\n  * b\n---\n| A | B |\n|:---|---:|\n| 1 | **2** |"),
            "• a\n  • b\n───\n• 1：2"
        );
    }

    #[test]
    fn pair_tables_end_before_normal_text() {
        assert_eq!(
            markdown_to_plain(
                "Key | Value\n---|---\n**名称** | app\n版本 | `0.3.2`\nDone\n| A | B |"
            ),
            "• 名称：app\n• 版本：0.3.2\nDone\nA | B"
        );
    }

    #[test]
    fn wider_tables_keep_headers() {
        assert_eq!(
            markdown_to_plain("| A | B | C |\n|---|---|---|\n| 1 | 2 | **3** |"),
            "A | B | C\n1 | 2 | 3"
        );
    }

    #[test]
    fn qq_protects_filenames_only_outside_fences() {
        assert_eq!(
            markdown_to_qq_plain("`README.md`、main.rs file.json file.jsx\n```\nREADME.md\n```"),
            "README.\u{200b}md、main.\u{200b}rs file.\u{200b}json file.jsx\nREADME.md\n"
        );
        assert_eq!(markdown_to_plain("README.md"), "README.md");
    }

    #[test]
    fn qq_preserves_urls() {
        assert_eq!(
            markdown_to_qq_plain(
                "https://example.com/README.md [docs](http://example.io/a.py) test.sh"
            ),
            "https://example.com/README.md docs (http://example.io/a.py) test.\u{200b}sh"
        );
        assert_eq!(
            markdown_to_qq_plain("|URL|File|\n|---|---|\n|https://example.io/a.md|a.md|"),
            "• https://example.io/a.md：a.\u{200b}md"
        );
    }

    #[test]
    fn one_line_fences_identifiers_and_globs_are_preserved() {
        assert_eq!(
            markdown_to_plain("usage:\n\x60\x60\x60ls -la\x60\x60\x60\n**after** \x60x\x60"),
            "usage:\nls -la\nafter x"
        );
        for literal in ["snake__case__name", "src/*.rs,tests/*.rs"] {
            assert_eq!(markdown_to_plain(literal), literal);
        }
    }

    #[test]
    fn fenced_body_is_verbatim() {
        assert_eq!(
            markdown_to_plain("```rust\n# keep\r\n  * **literal**  \n|---|\n```\n**after**"),
            "# keep\r\n  * **literal**  \n|---|\nafter"
        );
    }
}
