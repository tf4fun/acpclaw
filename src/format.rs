//! Line-oriented Markdown rendering for plain-text IM channels.

pub fn markdown_to_plain(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut fence = 0;
    for raw in input.split_inclusive('\n') {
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
            fence = ticks;
            continue;
        }

        let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
        if (1..=6).contains(&hashes) && trimmed[hashes..].starts_with(char::is_whitespace) {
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
            if cells.clone().all(|cell| {
                let rule = cell.trim_matches(':');
                !rule.is_empty() && rule.bytes().all(|b| b == b'-')
            }) {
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
        out.push_str(&raw[line.len()..]);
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
                let (body, rest) = after.split_once(marker)?;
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
            "• a\n  • b\n───\nA | B\n1 | 2"
        );
    }

    #[test]
    fn fenced_body_is_verbatim() {
        assert_eq!(
            markdown_to_plain("```rust\n# keep\r\n  * **literal**  \n|---|\n```\n**after**"),
            "# keep\r\n  * **literal**  \n|---|\nafter"
        );
    }
}
