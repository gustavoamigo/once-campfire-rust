//! SQLite's placeholders in PostgreSQL's spelling.

/// Rewrites `?` as `$1`, `$2`, ... in order, and `?N` as `$N`, outside string literals, quoted
/// identifiers and comments. A bare `?` after a `?N` takes the next number after the largest one
/// seen so far, as SQLite numbers it.
pub(crate) fn translate(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut chars = sql.char_indices().peekable();
    let mut highest = 0usize;
    while let Some((_, c)) = chars.next() {
        match c {
            '\'' | '"' => {
                out.push(c);
                for (_, d) in chars.by_ref() {
                    out.push(d);
                    if d == c {
                        break;
                    }
                }
            }
            '-' if chars.peek().is_some_and(|&(_, d)| d == '-') => {
                out.push(c);
                for (_, d) in chars.by_ref() {
                    out.push(d);
                    if d == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek().is_some_and(|&(_, d)| d == '*') => {
                out.push(c);
                let mut previous = ' ';
                for (_, d) in chars.by_ref() {
                    out.push(d);
                    if previous == '*' && d == '/' {
                        break;
                    }
                    previous = d;
                }
            }
            '?' => {
                let mut digits = String::new();
                while let Some(&(_, d)) = chars.peek() {
                    if !d.is_ascii_digit() {
                        break;
                    }
                    digits.push(d);
                    chars.next();
                }
                let n = if digits.is_empty() { highest + 1 } else { digits.parse().unwrap_or(0) };
                highest = highest.max(n);
                out.push('$');
                out.push_str(&n.to_string());
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::translate;

    #[test]
    fn placeholders_are_numbered() {
        assert_eq!(translate("SELECT ? , ?"), "SELECT $1 , $2");
        assert_eq!(translate("WHERE a = ?2 OR b = ?1 OR c = ?"), "WHERE a = $2 OR b = $1 OR c = $3");
    }

    #[test]
    fn quoted_text_and_comments_are_kept() {
        assert_eq!(
            translate(
                r#"SELECT '?', "a?b", ? -- what?
 /* ? */ ?"#
            ),
            "SELECT '?', \"a?b\", $1 -- what?\n /* ? */ $2"
        );
        assert_eq!(translate("SELECT 'it''s ?', ?"), "SELECT 'it''s ?', $1");
    }
}
