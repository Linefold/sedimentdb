//! The `standard` analyzer: words are maximal runs of `char::is_alphanumeric`, lowercased. No stemming, stop words or
//! Unicode normalization, so results are predictable in every language.

/// Every word of `text`, in order, lowercased.
pub fn words(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    each_word(text, |w| out.push(w.to_string()));
    out
}

/// `words` without allocating per word: `f` sees each word in a reused buffer.
pub fn each_word(text: &str, mut f: impl FnMut(&str)) {
    let (mut word, mut lower) = (String::new(), String::new());
    let mut emit = |word: &mut String| {
        if word.is_ascii() { word.make_ascii_lowercase(); f(word); } else { lower.clear(); lower.extend(word.chars().flat_map(char::to_lowercase)); f(&lower); }
        word.clear();
    };
    for c in text.chars() {
        if c.is_alphanumeric() { word.push(c); } else if !word.is_empty() { emit(&mut word); }
    }
    if !word.is_empty() { emit(&mut word); }
}

#[cfg(test)]
mod tests {
    #[test]
    fn splits_on_anything_not_alphanumeric() {
        assert_eq!(super::words("Fix login-bug #42"), ["fix", "login", "bug", "42"]);
        assert_eq!(super::words("Ünïcode Straße"), ["ünïcode", "straße"]);
        assert_eq!(super::words("don't"), ["don", "t"]);
    }
}
