//! The DAG schema read into the few shapes the SDKs need: records,
//! string enums, unions and aliases, with names for everything.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

/// A type, as far as the SDKs care.
#[derive(Debug, Clone, PartialEq)]
pub enum Ty {
    Str,
    Int,
    Float,
    Bool,
    Null,
    Any,
    /// One string.
    Lit(String),
    List(Box<Ty>),
    /// An object with string keys.
    Map(Box<Ty>),
    /// A declared type.
    Ref(String),
    Union(Vec<Ty>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub name: String,
    pub ty: Ty,
    pub required: bool,
    pub doc: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Decl {
    /// An object with known keys; `open` if it takes others too.
    Record {
        name: String,
        doc: Option<String>,
        fields: Vec<Field>,
        open: bool,
    },
    /// One of some strings.
    Enum {
        name: String,
        doc: Option<String>,
        values: Vec<(String, Option<String>)>,
    },
    Alias {
        name: String,
        doc: Option<String>,
        ty: Ty,
    },
}

impl Decl {
    pub fn name(&self) -> &str {
        match self {
            Decl::Record { name, .. } | Decl::Enum { name, .. } | Decl::Alias { name, .. } => name,
        }
    }
}

/// A runner a task can name in `run.type`.
#[derive(Debug, Clone, PartialEq)]
pub struct Runner {
    /// `type:`, e.g. `k8s`.
    pub kind: String,
    /// Its record, e.g. `K8sRun`.
    pub decl: String,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Model {
    /// Every type, each after the ones it uses.
    pub decls: Vec<Decl>,
    pub runners: Vec<Runner>,
}

impl Model {
    pub fn decl(&self, name: &str) -> Option<&Decl> {
        self.decls.iter().find(|d| d.name() == name)
    }
}

/// Reads a DAG schema (see `sewers_core::schema`).
pub fn read(schema: &Value) -> Result<Model, String> {
    let mut r = Reader {
        defs: schema
            .get("$defs")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default(),
        decls: BTreeMap::new(),
        order: Vec::new(),
    };
    // Runners first, named after their kind rather than their position.
    let mut runners = Vec::new();
    let variants = r
        .defs
        .get("Run")
        .and_then(|run| run.get("oneOf"))
        .and_then(Value::as_array)
        .cloned()
        .ok_or("no `$defs.Run.oneOf` in the schema")?;
    let mut run_types = Vec::new();
    for v in &variants {
        let kind = v["properties"]["type"]["const"]
            .as_str()
            .ok_or_else(|| format!("a runner without a `type` const: {v}"))?
            .to_owned();
        let decl = format!("{}Run", pascal(&kind));
        r.record(&decl, v)?;
        run_types.push(Ty::Ref(decl.clone()));
        runners.push(Runner { kind, decl });
    }
    let run_doc = doc(&r.defs["Run"]);
    r.declare(Decl::Alias {
        name: "Run".into(),
        doc: run_doc,
        ty: Ty::Union(run_types),
    })?;
    let root_name = schema["title"].as_str().unwrap_or("Dag").to_owned();
    r.record(&root_name, schema)?;
    Ok(Model {
        decls: r.order.into_iter().map(|n| r.decls[&n].clone()).collect(),
        runners,
    })
}

struct Reader {
    defs: Map<String, Value>,
    decls: BTreeMap<String, Decl>,
    /// Names in dependency order.
    order: Vec<String>,
}

impl Reader {
    fn declare(&mut self, decl: Decl) -> Result<(), String> {
        let name = decl.name().to_owned();
        match self.decls.get(&name) {
            Some(existing) if *existing == decl => Ok(()),
            Some(_) => Err(format!("two different types named `{name}`")),
            None => {
                self.decls.insert(name.clone(), decl);
                self.order.push(name);
                Ok(())
            }
        }
    }

    /// Declares the object `s` as a record named `name`.
    fn record(&mut self, name: &str, s: &Value) -> Result<(), String> {
        if self.decls.contains_key(name) {
            return Ok(());
        }
        let required: Vec<&str> = s["required"]
            .as_array()
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let mut fields = Vec::new();
        if let Some(props) = s["properties"].as_object() {
            // Required fields first, then the schema's (alphabetical) order.
            let mut names: Vec<&String> = props.keys().collect();
            names.sort_by_key(|n| {
                (
                    !required.contains(&n.as_str()),
                    required.iter().position(|r| r == n),
                )
            });
            for field in names {
                let fs = &props[field];
                let hint = format!("{name}{}", pascal(&singular_if_list(field, fs)));
                let ty = self.ty(fs, &hint)?;
                fields.push(Field {
                    name: field.clone(),
                    ty,
                    required: required.contains(&field.as_str()),
                    doc: doc(fs).or_else(|| self.ref_doc(fs)),
                });
            }
        }
        let open = !matches!(s.get("additionalProperties"), Some(Value::Bool(false)));
        self.declare(Decl::Record {
            name: name.to_owned(),
            doc: doc(s),
            fields,
            open,
        })
    }

    /// The description of the definition `s` refers to, if any.
    fn ref_doc(&self, s: &Value) -> Option<String> {
        let target = s["$ref"].as_str()?.strip_prefix("#/$defs/")?;
        doc(self.defs.get(target)?)
    }

    /// The type of `s`, declaring any named types it needs (inline ones
    /// named `hint` unless they have a `title`).
    fn ty(&mut self, s: &Value, hint: &str) -> Result<Ty, String> {
        if let Some(r) = s.get("$ref").and_then(Value::as_str) {
            let name = r
                .strip_prefix("#/$defs/")
                .ok_or_else(|| format!("unsupported $ref `{r}`"))?
                .to_owned();
            self.def(&name)?;
            return Ok(Ty::Ref(name));
        }
        if let Some(c) = s.get("const") {
            return c
                .as_str()
                .map(|c| Ty::Lit(c.to_owned()))
                .ok_or_else(|| format!("unsupported const {c}"));
        }
        let nullable = matches!(&s["type"], Value::Array(ts) if ts.contains(&"null".into()));
        let with_null = |t: Ty| match (nullable, t) {
            (false, t) => t,
            (true, Ty::Union(mut ts)) => {
                ts.push(Ty::Null);
                Ty::Union(ts)
            }
            (true, t) => Ty::Union(vec![t, Ty::Null]),
        };
        if let Some(values) = s.get("enum").and_then(Value::as_array) {
            let lits = values
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(|v| Ty::Lit(v.to_owned()))
                        .ok_or_else(|| format!("unsupported enum value {v}"))
                })
                .collect::<Result<_, _>>()?;
            return Ok(with_null(Ty::Union(lits)));
        }
        for key in ["oneOf", "anyOf"] {
            if let Some(variants) = s.get(key).and_then(Value::as_array) {
                let mut tys = Vec::new();
                for (i, v) in variants.iter().enumerate() {
                    let name = title(v).unwrap_or_else(|| format!("{hint}{}", i + 1));
                    tys.push(self.ty(v, &name)?);
                }
                return Ok(match tys.as_slice() {
                    [t] => t.clone(),
                    _ => Ty::Union(tys),
                });
            }
        }
        let types: Vec<&str> = match &s["type"] {
            Value::String(t) => vec![t.as_str()],
            Value::Array(ts) => ts.iter().filter_map(Value::as_str).collect(),
            _ => return Ok(Ty::Any),
        };
        let mut tys = Vec::new();
        for t in types {
            tys.push(match t {
                "string" => Ty::Str,
                "integer" => Ty::Int,
                "number" => Ty::Float,
                "boolean" => Ty::Bool,
                "null" => Ty::Null,
                "array" => Ty::List(Box::new(match s.get("items") {
                    Some(items) => self.ty(items, hint)?,
                    None => Ty::Any,
                })),
                "object" => {
                    let has_props = s["properties"].as_object().is_some_and(|p| !p.is_empty());
                    match (has_props, s.get("additionalProperties")) {
                        (true, _) | (false, Some(Value::Bool(false))) => {
                            let name = title(s).unwrap_or_else(|| hint.to_owned());
                            self.record(&name, s)?;
                            Ty::Ref(name)
                        }
                        (false, Some(extra @ Value::Object(_))) => {
                            Ty::Map(Box::new(self.ty(extra, hint)?))
                        }
                        (false, _) => Ty::Map(Box::new(Ty::Any)),
                    }
                }
                other => return Err(format!("unsupported type `{other}`")),
            });
        }
        Ok(match tys.len() {
            1 => tys.pop().expect("one"),
            _ => Ty::Union(tys),
        })
    }

    /// Declares the definition `name`.
    fn def(&mut self, name: &str) -> Result<(), String> {
        if self.decls.contains_key(name) {
            return Ok(());
        }
        let s = self
            .defs
            .get(name)
            .cloned()
            .ok_or_else(|| format!("no definition `{name}`"))?;
        let variants = s
            .get("oneOf")
            .or_else(|| s.get("anyOf"))
            .and_then(Value::as_array);
        // A string enum with a description per value.
        if let Some(vs) = variants
            && vs
                .iter()
                .all(|v| v.get("const").is_some_and(Value::is_string))
        {
            return self.declare(Decl::Enum {
                name: name.to_owned(),
                doc: doc(&s),
                values: vs
                    .iter()
                    .map(|v| (v["const"].as_str().expect("checked").to_owned(), doc(v)))
                    .collect(),
            });
        }
        if s["type"] == "object" && s.get("properties").is_some() {
            return self.record(name, &s);
        }
        let ty = self.ty(&s, name)?;
        self.declare(Decl::Alias {
            name: name.to_owned(),
            doc: doc(&s),
            ty,
        })
    }
}

fn doc(s: &Value) -> Option<String> {
    s.get("description")
        .and_then(Value::as_str)
        .map(|d| d.trim().to_owned())
}

fn title(s: &Value) -> Option<String> {
    s.get("title").and_then(Value::as_str).map(str::to_owned)
}

/// A list field's items are named in the singular (`preopens` -> `Preopen`).
fn singular_if_list(field: &str, s: &Value) -> String {
    let is_list = s["type"] == "array"
        || s["type"]
            .as_array()
            .is_some_and(|ts| ts.contains(&"array".into()));
    match field.strip_suffix('s') {
        Some(one) if is_list && !one.is_empty() => one.to_owned(),
        _ => field.to_owned(),
    }
}

/// `k8s` -> `K8s`, `object-store` -> `ObjectStore`, `node_selector` ->
/// `NodeSelector`.
pub fn pascal(s: &str) -> String {
    s.split(|c: char| !c.is_ascii_alphanumeric())
        .map(|w| {
            let mut c = w.chars();
            c.next()
                .map(|f| f.to_ascii_uppercase().to_string() + c.as_str())
                .unwrap_or_default()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standard_schema;

    fn model() -> Model {
        read(&standard_schema()).unwrap()
    }

    fn fields(m: &Model, name: &str) -> Vec<Field> {
        match m.decl(name) {
            Some(Decl::Record { fields, .. }) => fields.clone(),
            other => panic!("{name}: {other:?}"),
        }
    }

    #[test]
    fn runners_are_records_named_after_their_type() {
        let m = model();
        let kinds: Vec<&str> = m.runners.iter().map(|r| r.kind.as_str()).collect();
        assert_eq!(kinds, ["docker", "empty", "k8s", "process", "wasm"]);
        let k8s = fields(&m, "K8sRun");
        assert_eq!(k8s[0].name, "type");
        assert_eq!(k8s[0].ty, Ty::Lit("k8s".into()));
        assert_eq!((k8s[1].name.as_str(), k8s[1].required), ("image", true));
        let resources = k8s.iter().find(|f| f.name == "resources").unwrap();
        assert_eq!(
            resources.ty,
            Ty::Union(vec![Ty::Ref("K8sRunResources".into()), Ty::Null])
        );
        let policy = k8s.iter().find(|f| f.name == "image_pull_policy").unwrap();
        assert!(matches!(&policy.ty, Ty::Union(v) if v.contains(&Ty::Lit("Never".into()))));
        let preopens = fields(&m, "WasmRun")
            .into_iter()
            .find(|f| f.name == "preopens")
            .unwrap();
        assert_eq!(
            preopens.ty,
            Ty::List(Box::new(Ty::Ref("WasmRunPreopen".into())))
        );
    }

    #[test]
    fn every_type_comes_after_the_ones_it_uses() {
        let m = model();
        let pos = |n: &str| m.decls.iter().position(|d| d.name() == n).unwrap();
        assert!(pos("Run") > pos("K8sRun"));
        assert!(pos("Task") > pos("Run"));
        assert!(pos("Task") > pos("TriggerRule"));
        assert_eq!(pos("Dag"), m.decls.len() - 1);
        assert!(pos("Partitions") > pos("DailyPartitions"));
        assert!(pos("DailyPartitions") > pos("Daily"));
    }

    #[test]
    fn enums_keep_their_descriptions() {
        match model().decl("TriggerRule") {
            Some(Decl::Enum { values, .. }) => {
                assert_eq!(values[0].0, "all_success");
                assert!(values[0].1.as_deref().unwrap().contains("default"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn schedules_are_a_string_or_assets() {
        match model().decl("Schedule") {
            Some(Decl::Alias { ty, .. }) => assert_eq!(
                *ty,
                Ty::Union(vec![Ty::Str, Ty::Ref("AssetSchedule".into())])
            ),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn runners_without_a_schema_take_anything() {
        let schema = sewers_core::schema::dag_schema_for([("greet".to_owned(), None)]);
        let m = read(&schema).unwrap();
        match m.decl("GreetRun") {
            Some(Decl::Record { open, fields, .. }) => {
                assert!(open);
                assert_eq!(fields.len(), 1);
            }
            other => panic!("{other:?}"),
        }
    }
}
