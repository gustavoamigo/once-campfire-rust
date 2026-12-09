//! SQLite's placeholders in PostgreSQL's spelling.

/// Rewrites `?` as `$1`, `$2`, ... in order, and `?N` as `$N`, outside string literals, quoted
/// identifiers and comments. A bare `?` after a `?N` takes the next number after the largest one
/// seen so far, as SQLite numbers it.
pub(crate) fn translate(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut chars = sql.chars().peekable();
    let mut highest = 0usize;
    while let Some(c) = chars.next() {
        if copy_opaque(c, &mut chars, &mut out) {
            continue;
        }
        if c != '?' {
            out.push(c);
            continue;
        }
        let mut digits = String::new();
        while let Some(&d) = chars.peek() {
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
    out
}

/// The statements of a batch, split at each `;` outside string literals, quoted identifiers and
/// comments, empty ones left out. ByteCaskDB's server takes one statement per query, where
/// PostgreSQL takes several.
pub(crate) fn split_statements(sql: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if copy_opaque(c, &mut chars, &mut current) {
            continue;
        }
        if c == ';' {
            statements.push(std::mem::take(&mut current));
        } else {
            current.push(c);
        }
    }
    statements.push(current);
    statements.into_iter().filter(|s| !s.trim().is_empty()).collect()
}

/// When `c` opens a string literal, a quoted identifier or a comment, copies it whole into `out`
/// (taking the rest from `chars`) and answers true; else copies nothing.
fn copy_opaque(c: char, chars: &mut std::iter::Peekable<std::str::Chars<'_>>, out: &mut String) -> bool {
    let end_of = |previous: char, d: char| match c {
        '\'' | '"' => d == c,
        '-' => d == '\n',
        _ => previous == '*' && d == '/',
    };
    let opens = match c {
        '\'' | '"' => true,
        '-' => chars.peek() == Some(&'-'),
        '/' => chars.peek() == Some(&'*'),
        _ => false,
    };
    if !opens {
        return false;
    }
    out.push(c);
    // A block comment's opening `*` can't also close it.
    let mut previous = ' ';
    if c == '/' {
        out.extend(chars.next());
    }
    for d in chars.by_ref() {
        out.push(d);
        if end_of(previous, d) {
            break;
        }
        previous = d;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{split_statements, translate};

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

    #[test]
    fn batches_split_at_semicolons_outside_literals_and_comments() {
        assert_eq!(
            split_statements("CREATE TABLE a (x text DEFAULT ';'); -- one; two\nINSERT INTO \"b;c\" VALUES (1);/* ; */ ;"),
            vec!["CREATE TABLE a (x text DEFAULT ';')", " -- one; two\nINSERT INTO \"b;c\" VALUES (1)", "/* ; */ "]
        );
        assert_eq!(split_statements("SELECT 1"), vec!["SELECT 1"]);
    }
}
