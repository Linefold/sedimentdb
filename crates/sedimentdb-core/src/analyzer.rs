//! The `standard` analyzer: words are maximal runs of `char::is_alphanumeric`, lowercased. No stemming, stop words or
//! Unicode normalization, so results are predictable in every language.

/// Every word of `text`, in order, lowercased.
pub fn words(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut word = String::new();
    for c in text.chars() {
        if c.is_alphanumeric() { word.push(c); } else if !word.is_empty() { out.push(lower(&word)); word.clear(); }
    }
    if !word.is_empty() { out.push(lower(&word)); }
    out
}

fn lower(w: &str) -> String { if w.is_ascii() { w.to_ascii_lowercase() } else { w.chars().flat_map(char::to_lowercase).collect() } }

#[cfg(test)]
mod tests {
    #[test]
    fn splits_on_anything_not_alphanumeric() {
        assert_eq!(super::words("Fix login-bug #42"), ["fix", "login", "bug", "42"]);
        assert_eq!(super::words("Ünïcode Straße"), ["ünïcode", "straße"]);
        assert_eq!(super::words("don't"), ["don", "t"]);
    }
}
