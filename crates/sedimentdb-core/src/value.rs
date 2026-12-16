//! Canonical values: every indexed non-text value becomes a type-prefixed ASCII string whose byte order is the value
//! order, so one ordered map serves equality, ranges and sorting for every type. Text values are analyzed instead.

use crate::catalog::{Field, FieldType};

/// Longest canonical non-text value; longer ones are refused so index entries stay small.
pub const MAX_INDEXED_VALUE_BYTES: usize = 4096;

/// The canonical string of one JSON scalar for a field, or None when the scalar does not fit the field's type.
pub fn canonical(field: &Field, v: &serde_json::Value) -> Option<String> {
    use serde_json::Value as J;
    let out = match field.ty {
        FieldType::Keyword | FieldType::Text => format!("s:{}", v.as_str()?),
        FieldType::Boolean => if v.as_bool()? { "b:1".into() } else { "b:0".into() },
        FieldType::I64 => format!("i:{:016x}", (integer(v)?.try_into().ok().map(|n: i64| (n as u64) ^ (1 << 63)))?),
        FieldType::U64 => format!("u:{:016x}", u64::try_from(integer(v)?).ok()?),
        FieldType::F64 => {
            let f = match v { J::Number(n) => n.as_f64()?, _ => return None };
            if !f.is_finite() { return None; }
            format!("f:{:016x}", f64_order_bits(f))
        }
        FieldType::Datetime => {
            let ms: i64 = match field.format.as_deref() {
                Some("iso8601") => iso8601_ms(v.as_str()?)?,
                Some("unix-seconds") => i64::try_from(integer(v)?).ok()?.checked_mul(1000)?,
                _ => i64::try_from(integer(v)?).ok()?,
            };
            format!("i:{:016x}", (ms as u64) ^ (1 << 63))
        }
    };
    (field.ty == FieldType::Text || out.len() <= MAX_INDEXED_VALUE_BYTES).then_some(out)
}

/// An integer as a JSON safe integer or as decimal text `0|-?[1-9]\d*`.
fn integer(v: &serde_json::Value) -> Option<i128> {
    match v {
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() { return (i.unsigned_abs() <= (1 << 53) - 1).then_some(i as i128); }
            if let Some(u) = n.as_u64() { return (u <= (1 << 53) - 1).then_some(u as i128); }
            let f = n.as_f64()?;
            (f.fract() == 0.0 && f.abs() <= 9007199254740991.0).then_some(f as i128)
        }
        serde_json::Value::String(s) => {
            let digits = s.strip_prefix('-').unwrap_or(s);
            let ok = s == "0" || (!digits.is_empty() && !digits.starts_with('0') && digits.bytes().all(|b| b.is_ascii_digit()));
            if !ok || digits.len() > 20 { return None; }
            s.parse::<i128>().ok()
        }
        _ => None,
    }
}

/// IEEE bits mapped so that unsigned order = numeric order; -0 counts as 0.
pub fn f64_order_bits(f: f64) -> u64 {
    let b = (if f == 0.0 { 0.0 } else { f }).to_bits();
    if b >> 63 == 0 { b ^ (1 << 63) } else { !b }
}

/// `YYYY-MM-DDTHH:MM:SS(.fff)?(Z|±HH:MM)` → UTC milliseconds; the calendar date must exist, offset ≤ 14:00.
pub fn iso8601_ms(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    let num = |r: std::ops::Range<usize>| -> Option<i64> {
        let t = b.get(r)?; if !t.iter().all(u8::is_ascii_digit) { return None; } std::str::from_utf8(t).ok()?.parse().ok()
    };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' { return None; }
    let (y, mo, d, h, mi, se) = (num(0..4)?, num(5..7)?, num(8..10)?, num(11..13)?, num(14..16)?, num(17..19)?);
    let mut i = 19;
    let mut ms = 0;
    if b.get(i) == Some(&b'.') {
        let start = i + 1; let mut end = start;
        while end < b.len() && b[end].is_ascii_digit() { end += 1; }
        if end == start || end - start > 3 { return None; }
        let frac = std::str::from_utf8(&b[start..end]).ok()?;
        ms = format!("{frac:0<3}").parse().ok()?;
        i = end;
    }
    let offset_min = match b.get(i)? {
        b'Z' if i + 1 == b.len() => 0,
        c @ (b'+' | b'-') if i + 6 == b.len() && b[i + 3] == b':' => {
            let (oh, om) = (num(i + 1..i + 3)?, num(i + 4..i + 6)?);
            if oh > 14 || om > 59 || (oh == 14 && om != 0) { return None; }
            (if *c == b'-' { -1 } else { 1 }) * (oh * 60 + om)
        }
        _ => return None,
    };
    if !(1..=12).contains(&mo) || d < 1 || d > days_in_month(y, mo) || h > 23 || mi > 59 || se > 59 { return None; }
    let days = days_from_civil(y, mo, d);
    Some(((days * 24 + h) * 60 + mi) * 60_000 + se * 1000 + ms - offset_min * 60_000)
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m { 2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29, 2 => 28, 4 | 6 | 9 | 11 => 30, _ => 31 }
}

/// Days since 1970-01-01 (Howard Hinnant's algorithm).
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Cardinality, Field};
    fn f(ty: FieldType, format: Option<&str>) -> Field {
        Field { id: 1, name: "f".into(), ty, cardinality: Cardinality::Many, range: false, sort: false, standard_analyzer: false, format: format.map(Into::into), spec: Default::default() }
    }
    #[test]
    fn canonical_strings_sort_like_their_values() {
        let j = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
        assert_eq!(canonical(&f(FieldType::I64, None), &j("5")).unwrap(), "i:8000000000000005");
        assert_eq!(canonical(&f(FieldType::I64, None), &j("-1")).unwrap(), "i:7fffffffffffffff");
        assert_eq!(canonical(&f(FieldType::F64, None), &j("1.5")).unwrap(), "f:bff8000000000000");
        assert_eq!(canonical(&f(FieldType::F64, None), &j("-1.5")).unwrap(), "f:4007ffffffffffff");
        assert_eq!(canonical(&f(FieldType::Datetime, Some("unix-milliseconds")), &j("1700000000000")).unwrap(), "i:8000018bcfe56800");
        assert_eq!(iso8601_ms("2023-11-14T22:13:20Z"), Some(1700000000000));
        assert_eq!(iso8601_ms("2023-11-15T03:43:20+05:30"), Some(1700000000000));
        assert_eq!(iso8601_ms("2023-02-29T00:00:00Z"), None);
        assert!(canonical(&f(FieldType::I64, None), &j("\"01\"")).is_none());
    }
}
