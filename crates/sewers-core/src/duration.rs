//! Durations in DAG files: whole seconds (`90`), or a string of amounts with
//! units, `d`, `h`, `m` and `s` (`"30s"`, `"5m"`, `"1h30m"`). Stored and
//! printed as seconds.

use serde::{Deserialize, Deserializer};

/// The schema of a duration, for [`crate::schema`].
pub(crate) struct Schema;

impl schemars::JsonSchema for Schema {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Duration".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "Whole seconds (`90`), or amounts with units `d`, `h`, `m`, `s` (`\"5m\"`, `\"1h30m\"`).",
            "anyOf": [
                { "type": "integer", "minimum": 0 },
                { "type": "string", "pattern": "^([0-9]+[dhms])+$" },
            ],
        })
    }
}

/// Seconds in `text`, e.g. `"1h30m"` (5400).
pub fn parse(text: &str) -> Result<u64, String> {
    let bad = || {
        format!(
            "invalid duration `{text}`: use seconds (`90`) or amounts with units d, h, m, s (`1h30m`)"
        )
    };
    if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        return text.parse().map_err(|_| bad());
    }
    let mut total: u64 = 0;
    let mut amount = String::new();
    for c in text.chars() {
        if c.is_ascii_digit() {
            amount.push(c);
            continue;
        }
        let unit = match c {
            'd' => 86_400,
            'h' => 3_600,
            'm' => 60,
            's' => 1,
            _ => return Err(bad()),
        };
        let n: u64 = amount.parse().map_err(|_| bad())?;
        total = n
            .checked_mul(unit)
            .and_then(|n| total.checked_add(n))
            .ok_or_else(bad)?;
        amount.clear();
    }
    if !amount.is_empty() || text.is_empty() {
        return Err(bad());
    }
    Ok(total)
}

/// For `#[serde(deserialize_with)]` on an `Option<u64>` of seconds.
pub(crate) fn opt<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Secs(u64),
        Text(String),
    }
    match Option::<Raw>::deserialize(d)? {
        None => Ok(None),
        Some(Raw::Secs(s)) => Ok(Some(s)),
        Some(Raw::Text(t)) => parse(&t).map(Some).map_err(serde::de::Error::custom),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn units_add_up() {
        for (text, secs) in [
            ("0s", 0),
            ("30s", 30),
            ("5m", 300),
            ("1h30m", 5400),
            ("2d", 172_800),
            ("1d2h3m4s", 93_784),
            ("90", 90),
        ] {
            assert_eq!(parse(text), Ok(secs), "{text}");
        }
    }

    #[test]
    fn nonsense_is_refused() {
        for text in ["", "m", "5x", "1.5h", "-5m", "5 m", "h5", "5m3"] {
            let err = parse(text).unwrap_err();
            assert!(err.contains(text) || text.is_empty(), "{text}: {err}");
        }
    }
}
