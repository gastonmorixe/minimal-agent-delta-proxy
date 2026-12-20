//! JSONC: JSON with `//` and `/* */` comments and trailing commas.

use std::path::Path;

use serde_json::Value;

/// Remove comments and trailing commas from JSONC text.
///
/// Strings are copied as is, so `//` in a URL and `\"` stay. A comment
/// becomes whitespace and its newlines stay, so serde error lines match the
/// file.
pub fn strip_jsonc(src: &str) -> String {
    let b: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    let mut in_str = false;
    while i < b.len() {
        let c = b[i];
        if in_str {
            out.push(c);
            if c == '\\' && i + 1 < b.len() {
                out.push(b[i + 1]);
                i += 2;
                continue;
            }
            if c == '"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        match c {
            '"' => {
                in_str = true;
                out.push(c);
                i += 1;
            }
            '/' if b.get(i + 1) == Some(&'/') => {
                while i < b.len() && b[i] != '\n' {
                    i += 1;
                }
            }
            '/' if b.get(i + 1) == Some(&'*') => {
                i += 2;
                while i < b.len() && !(b[i] == '*' && b.get(i + 1) == Some(&'/')) {
                    if b[i] == '\n' {
                        out.push('\n');
                    }
                    i += 1;
                }
                i = (i + 2).min(b.len());
                out.push(' ');
            }
            '}' | ']' => {
                let trimmed_len = out.trim_end().len();
                if out[..trimmed_len].ends_with(',') {
                    out.replace_range(trimmed_len - 1..trimmed_len, " ");
                }
                out.push(c);
                i += 1;
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
    out
}

/// Parse JSONC text. The error names the file and gives the serde error.
pub fn parse_jsonc(path: &Path, text: &str) -> Result<Value, String> {
    serde_json::from_str(&strip_jsonc(text))
        .map_err(|e| format!("invalid JSONC in {}: {e}", path.display()))
}

/// Read and parse a JSONC file.
pub fn read_jsonc(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    parse_jsonc(path, &text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn p(text: &str) -> Value {
        parse_jsonc(Path::new("t.jsonc"), text).unwrap()
    }

    #[test]
    fn test_jsonc_comments() {
        let v = p("// head\n{\n  \"a\": 1, // line\n  /* block\n spans */ \"b\": 2\n}\n");
        assert_eq!(v, json!({"a": 1, "b": 2}));
    }

    #[test]
    fn test_jsonc_trailing_commas() {
        let v = p("{\"a\": [1, 2, ], \"b\": {\"c\": 3,},}");
        assert_eq!(v, json!({"a": [1, 2], "b": {"c": 3}}));
        // A trailing comma before a comment.
        let v = p("{\"keys\": [\n  {\"k\": 1}, // one\n  // { \"k\": 2 },\n]}");
        assert_eq!(v, json!({"keys": [{"k": 1}]}));
    }

    #[test]
    fn test_jsonc_slashes_in_string() {
        let v = p("{\"u\": \"https://x//y\", /* c */ \"w\": \"a/*b*/c\"} // end");
        assert_eq!(v["u"], "https://x//y");
        assert_eq!(v["w"], "a/*b*/c");
    }

    #[test]
    fn test_jsonc_escaped_quotes() {
        let v = p(r#"{"s": "say \"hi\" // not a comment", "t": "end\\"} // c"#);
        assert_eq!(v["s"], "say \"hi\" // not a comment");
        assert_eq!(v["t"], "end\\");
    }

    #[test]
    fn test_jsonc_invalid_names_file() {
        let err = parse_jsonc(Path::new("/x/config.jsonc"), "{\"a\": }").unwrap_err();
        assert!(err.contains("/x/config.jsonc"), "{err}");
        assert!(err.contains("invalid JSONC"), "{err}");
    }
}
