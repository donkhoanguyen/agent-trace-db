//! Cut a recorded input between its messages without changing a byte.

/// Joining the pieces always gives back the original text.
///
/// `[A, B]` becomes `[A`, `, B` and `]`. Each cut falls right after a message,
/// so the same message usually gives the same piece in the next request.
/// Text that is not a list, or an empty list, stays in one piece.
pub fn split(body: &str) -> Vec<&str> {
    pieces(body).unwrap_or_else(|| vec![body])
}

fn is_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

fn pieces(body: &str) -> Option<Vec<&str>> {
    let bytes = body.as_bytes();
    let open = bytes.iter().position(|b| !is_space(*b))?;
    let first = open + 1 + bytes[open + 1..].iter().position(|b| !is_space(*b))?;
    if bytes[open] != b'[' || bytes[first] == b']' {
        return None;
    }
    let (mut out, mut start, mut end) = (Vec::new(), 0, first);
    let (mut depth, mut quoted, mut at) = (0usize, false, first);
    while at < bytes.len() {
        let byte = bytes[at];
        if quoted {
            match byte {
                b'\\' => at += 1,
                b'"' => quoted = false,
                _ => {}
            }
            end = at + 1;
        } else {
            match byte {
                b',' | b']' if depth == 0 => {
                    out.push(body.get(start..end)?);
                    start = end;
                    if byte == b']' {
                        out.push(body.get(start..)?);
                        return bytes[at + 1..].iter().all(|b| is_space(*b)).then_some(out);
                    }
                }
                _ if is_space(byte) => {}
                _ => {
                    match byte {
                        b'"' => quoted = true,
                        b'[' | b'{' => depth += 1,
                        b']' | b'}' => depth = depth.checked_sub(1)?,
                        _ => {}
                    }
                    end = at + 1;
                }
            }
        }
        at += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::split;
    use crate::functions::has_token;

    #[test]
    fn cuts_after_each_message() {
        assert_eq!(split("[A, B]"), ["[A", ", B", "]"]);
        assert_eq!(
            split(" [ {\"a\": [1, 2]} ,\n\"x,]\\\"\" ] \n"),
            [" [ {\"a\": [1, 2]}", " ,\n\"x,]\\\"\"", " ] \n"]
        );
        assert_eq!(split("[\"café, 東\", 2]"), ["[\"café, 東\"", ", 2", "]"]);
    }

    #[test]
    fn keeps_other_text_whole() {
        for text in [
            "",
            " ",
            "[",
            "[ ]",
            "[]",
            "text",
            "{\"a\": 1}",
            "[1, 2",
            "[1] x",
            "[1}, 2]",
            "[\"a\\",
        ] {
            assert_eq!(split(text), [text]);
        }
    }

    #[test]
    fn a_longer_request_reuses_every_earlier_message() {
        let (short, long) = (split("[1, {\"b\": 2}]"), split("[1, {\"b\": 2}, 3]"));
        assert_eq!(short[..2], long[..2]);
    }

    /// Random punctuation, including broken lists, must survive a round trip.
    #[test]
    fn joining_restores_any_text() {
        let parts = [
            "[", "]", "{", "}", ",", "\"", "\\", " ", "\n", "é", "1", "東",
        ];
        let mut seed = 7u64;
        for length in 0..20_000 {
            let mut text = String::from(if length % 3 == 0 { "" } else { "[" });
            for _ in 0..length % 23 {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                text.push_str(parts[(seed >> 33) as usize % parts.len()]);
            }
            assert_eq!(split(&text).concat(), text);
        }
    }

    /// Searches look at one piece at a time. That is only right if no word crosses a cut.
    #[test]
    fn a_word_never_crosses_a_cut() {
        let parts = [
            "[", "]", "{", "}", ",", "\"", "\\", " ", "\n", "é", "1", "ab", "a", "b", "東",
        ];
        let mut seed = 11u64;
        let mut cuts = 0;
        for length in 0..50_000 {
            let mut text = String::from("[");
            for _ in 0..length % 17 {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                text.push_str(parts[(seed >> 33) as usize % parts.len()]);
            }
            if length % 2 == 0 {
                text.push(']');
            }
            // Random delimiters often make a malformed list. Also test valid lists
            // with the same random text quoted as one message.
            if length % 3 == 0 {
                text = format!(
                    r#"[ "a" , {}, "b", 1 ]"#,
                    serde_json::to_string(&text).unwrap()
                );
            }
            let pieces = split(&text);
            cuts += pieces.len() - 1;
            for piece in &pieces[1..] {
                let first = piece.bytes().next();
                assert!(first.is_none_or(|b| b" \t\r\n,]".contains(&b)), "{text}");
            }
            for word in ["a", "b", "ab", "1", "1a"] {
                let find = memchr::memmem::Finder::new(word);
                let has = |text: &str| has_token(text.as_bytes(), &find, word.len());
                assert_eq!(
                    has(&text),
                    pieces.iter().any(|p| has(p)),
                    "{word} in {text}"
                );
            }
        }
        assert!(cuts > 10_000);
    }
}
