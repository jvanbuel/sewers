//! Run parameters: values a run is given (`sewers run --param days=30`, the
//! API, the UI), declared in the DAG's `params` with an optional default and
//! the values allowed. A run records them all, defaults filled in, and its
//! tasks see each as `SEWERS_PARAM_<NAME>`.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};

/// A parameter a run can be given.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "Param")]
pub struct ParamSpec {
    /// The value of runs that aren't given one. Scheduled runs always get
    /// it, so a scheduled DAG needs one for every param.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "opt_value"
    )]
    #[schemars(with = "Option<ValueSchema>")]
    pub default: Option<String>,
    /// Shown where a run is triggered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The only values a run may be given (any value when empty).
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "values"
    )]
    #[schemars(with = "Vec<ValueSchema>")]
    pub allowed: Vec<String>,
}

/// Why a run can't have the params it was given.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParamError {
    #[error("unknown param `{0}`")]
    Unknown(String),
    #[error("param `{0}` has no default: give it a value")]
    Missing(String),
    #[error("param `{name}` can't be `{value}` (allowed: {})", allowed.join(", "))]
    NotAllowed {
        name: String,
        value: String,
        allowed: Vec<String>,
    },
}

/// The environment variable a task sees param `name` in.
pub fn env_var(name: &str) -> String {
    format!("SEWERS_PARAM_{}", name.to_ascii_uppercase())
}

/// Whether `name` is a valid param name: a lowercase letter, then
/// lowercase letters, digits and `_`.
pub fn is_valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Why `spec` is not a valid declaration of param `name`, if it isn't.
pub(crate) fn check(name: &str, spec: &ParamSpec, scheduled: bool) -> Result<(), String> {
    if !is_valid_name(name) {
        return Err("use lowercase letters, digits and `_`, starting with a letter".into());
    }
    match &spec.default {
        Some(d) if !spec.allowed.is_empty() && !spec.allowed.contains(d) => Err(format!(
            "its default `{d}` is not allowed (allowed: {})",
            spec.allowed.join(", ")
        )),
        None if scheduled => {
            Err("needs a default: scheduled runs have no one to give it a value".into())
        }
        _ => Ok(()),
    }
}

/// Every param of `declared`: `given` values (checked), and the defaults of
/// the rest.
pub fn resolve(
    declared: &BTreeMap<String, ParamSpec>,
    given: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, ParamError> {
    if let Some(name) = given.keys().find(|k| !declared.contains_key(*k)) {
        return Err(ParamError::Unknown(name.clone()));
    }
    declared
        .iter()
        .map(|(name, spec)| {
            let value = match (given.get(name), &spec.default) {
                (Some(v), _) => v.clone(),
                (None, Some(d)) => return Ok((name.clone(), d.clone())),
                (None, None) => return Err(ParamError::Missing(name.clone())),
            };
            if !spec.allowed.is_empty() && !spec.allowed.contains(&value) {
                return Err(ParamError::NotAllowed {
                    name: name.clone(),
                    value,
                    allowed: spec.allowed.clone(),
                });
            }
            Ok((name.clone(), value))
        })
        .collect()
}

/// The defaults of `declared`, for runs nobody gives values to.
pub fn defaults(declared: &BTreeMap<String, ParamSpec>) -> BTreeMap<String, String> {
    declared
        .iter()
        .filter_map(|(name, spec)| Some((name.clone(), spec.default.clone()?)))
        .collect()
}

/// A value in a DAG file: a string, number or boolean, kept as text.
#[derive(Deserialize)]
#[serde(untagged)]
enum Value {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

impl From<Value> for String {
    fn from(v: Value) -> Self {
        match v {
            Value::Str(s) => s,
            Value::Int(n) => n.to_string(),
            Value::Float(n) => n.to_string(),
            Value::Bool(b) => b.to_string(),
        }
    }
}

fn opt_value<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<Value>::deserialize(d)?.map(String::from))
}

fn values<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    Ok(Vec::<Value>::deserialize(d)?
        .into_iter()
        .map(String::from)
        .collect())
}

/// The schema of a param value.
struct ValueSchema;

impl schemars::JsonSchema for ValueSchema {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ParamValue".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "A string, number or boolean; tasks see it as text.",
            "anyOf": [
                { "type": "string" },
                { "type": "number" },
                { "type": "boolean" },
            ],
        })
    }
}
