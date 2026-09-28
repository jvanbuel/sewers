//! Python (3.11+): `TypedDict`s and `Literal`s, so type checkers check DAGs
//! written as plain dicts, and a function per runner with keyword
//! arguments. No dependencies.

use std::fmt::Write;

use serde_json::Value;

use crate::model::{Decl, Field, Model, Ty, read};

/// The Python types for DAGs following `schema`.
pub fn python(schema: &Value) -> String {
    let model = read(schema).unwrap_or_else(|e| panic!("unsupported schema: {e}"));
    let mut out = format!(
        "# {}\n\"\"\"The types of a sewers DAG, and a function per runner that builds a\ntask's ``run`` block.\"\"\"\n\nfrom __future__ import annotations\n\nfrom datetime import timedelta\nfrom typing import Any, Literal, NotRequired, TypeAlias, TypedDict, cast\n",
        crate::HEADER
    );
    let mut names: Vec<String> = Vec::new();
    for d in &model.decls {
        names.push(d.name().to_owned());
        if crate::WITH_OPTIONS.contains(&d.name()) {
            names.push(format!("{}Options", d.name()));
        }
    }
    names.extend(model.runners.iter().map(|r| ident(&r.kind)));
    out.push_str("\n__all__ = [\n");
    for n in &names {
        writeln!(out, "    {},", string(n)).unwrap();
    }
    out.push_str("]\n");
    for decl in &model.decls {
        out.push_str("\n\n");
        decl_py(&mut out, decl);
        if let Decl::Record { name, fields, .. } = decl
            && crate::WITH_OPTIONS.contains(&name.as_str())
        {
            out.push_str("\n\n");
            decl_py(
                &mut out,
                &Decl::Record {
                    name: format!("{name}Options"),
                    doc: Some(format!("The optional fields of a ``{name}``.")),
                    fields: fields.iter().filter(|f| !f.required).cloned().collect(),
                    open: false,
                },
            );
        }
    }
    runners_py(&mut out, &model);
    out
}

fn decl_py(out: &mut String, decl: &Decl) {
    match decl {
        Decl::Record {
            name,
            doc,
            open: true,
            ..
        } => {
            writeln!(out, "{name}: TypeAlias = dict[str, Any]").unwrap();
            docstring(out, "", doc.as_deref().or(Some("Any settings.")));
        }
        Decl::Record {
            name,
            doc,
            fields,
            open: false,
        } => {
            if fields.iter().any(|f| !is_ident(&f.name)) {
                // Keys that aren't identifiers need the functional syntax.
                writeln!(out, "{name} = TypedDict(\n    {},\n    {{", string(name)).unwrap();
                for f in fields {
                    writeln!(out, "        {}: {},", string(&f.name), field_ty(f)).unwrap();
                }
                out.push_str("    },\n)\n");
                docstring(out, "", doc.as_deref());
                return;
            }
            writeln!(out, "class {name}(TypedDict):").unwrap();
            docstring(out, "    ", doc.as_deref());
            if doc.is_some() && !fields.is_empty() {
                out.push('\n');
            }
            for f in fields {
                if let Some(d) = &f.doc {
                    for line in d.lines() {
                        writeln!(out, "    #: {line}").unwrap();
                    }
                }
                writeln!(out, "    {}: {}", f.name, field_ty(f)).unwrap();
            }
            if doc.is_none() && fields.is_empty() {
                out.push_str("    pass\n");
            }
        }
        Decl::Enum { name, doc, values } => {
            let lits: Vec<String> = values.iter().map(|(v, _)| string(v)).collect();
            let line = format!("{name}: TypeAlias = Literal[{}]", lits.join(", "));
            if line.len() <= LINE {
                writeln!(out, "{line}").unwrap();
            } else {
                writeln!(out, "{name}: TypeAlias = Literal[").unwrap();
                for l in &lits {
                    writeln!(out, "    {l},").unwrap();
                }
                out.push_str("]\n");
            }
            let mut text = doc.clone().unwrap_or_default();
            text.push('\n');
            for (v, d) in values {
                write!(text, "\n- ``{v}``").unwrap();
                if let Some(d) = d {
                    write!(text, ": {}", d.replace('\n', " ")).unwrap();
                }
            }
            docstring(out, "", Some(text.trim()));
        }
        // Durations may be timedeltas, which the builder turns into seconds.
        Decl::Alias { name, doc, .. } if name == "Duration" => {
            writeln!(out, "{name}: TypeAlias = int | str | timedelta").unwrap();
            docstring(out, "", doc.as_deref());
        }
        Decl::Alias { name, doc, ty } => {
            writeln!(out, "{name}: TypeAlias = {}", ty_py(ty)).unwrap();
            docstring(out, "", doc.as_deref());
        }
    }
}

/// Lines longer than this are wrapped (Black's default).
const LINE: usize = 88;

fn field_ty(f: &Field) -> String {
    if f.required {
        ty_py(&f.ty)
    } else {
        format!("NotRequired[{}]", ty_py(&f.ty))
    }
}

fn runners_py(out: &mut String, model: &Model) {
    out.push_str(
        "\n\ndef _run(kind: str, settings: dict[str, Any]) -> dict[str, Any]:\n    run: dict[str, Any] = {\"type\": kind}\n    run.update((k, v) for k, v in settings.items() if v is not None)\n    return run\n",
    );
    for r in &model.runners {
        let Some(Decl::Record {
            doc, fields, open, ..
        }) = model.decl(&r.decl)
        else {
            continue;
        };
        let name = ident(&r.kind);
        let mut text = format!("Builds a task's ``run`` block with ``type: {}``.", r.kind);
        if let Some(d) = doc {
            text = format!("{d}\n\n{text}");
        }
        out.push_str("\n\n");
        if *open {
            writeln!(out, "def {name}(**settings: Any) -> {}:", r.decl).unwrap();
            docstring(out, "    ", Some(&text));
            writeln!(out, "    return _run({}, settings)", string(&r.kind)).unwrap();
            continue;
        }
        let settings: Vec<&Field> = fields.iter().filter(|f| f.name != "type").collect();
        if settings.is_empty() {
            writeln!(out, "def {name}() -> {}:", r.decl).unwrap();
        } else {
            // Required settings first, by position or name; the rest by name.
            writeln!(out, "def {name}(").unwrap();
            for f in settings.iter().filter(|f| f.required) {
                writeln!(out, "    {}: {},", ident(&f.name), ty_py(&f.ty)).unwrap();
            }
            let optional: Vec<&&Field> = settings.iter().filter(|f| !f.required).collect();
            if !optional.is_empty() {
                out.push_str("    *,\n");
            }
            for f in optional {
                writeln!(out, "    {}: {} = None,", ident(&f.name), nullable(&f.ty)).unwrap();
            }
            writeln!(out, ") -> {}:", r.decl).unwrap();
        }
        let mut args = String::new();
        for f in &settings {
            if let Some(d) = &f.doc {
                write!(
                    args,
                    "\n    {}: {}",
                    ident(&f.name),
                    d.replace('\n', "\n        ")
                )
                .unwrap();
            }
        }
        if !args.is_empty() {
            text = format!("{text}\n\nArgs:{args}");
        }
        docstring(out, "    ", Some(&text));
        if settings.is_empty() {
            writeln!(
                out,
                "    return cast({}, _run({}, {{}}))",
                r.decl,
                string(&r.kind)
            )
            .unwrap();
            continue;
        }
        writeln!(out, "    settings = {{").unwrap();
        for f in &settings {
            writeln!(out, "        {}: {},", string(&f.name), ident(&f.name)).unwrap();
        }
        out.push_str("    }\n");
        writeln!(
            out,
            "    return cast({}, _run({}, settings))",
            r.decl,
            string(&r.kind)
        )
        .unwrap();
    }
}

/// `ty`, or `None` too.
fn nullable(ty: &Ty) -> String {
    match ty {
        Ty::Union(ts) if ts.contains(&Ty::Null) => ty_py(ty),
        _ => format!("{} | None", ty_py(ty)),
    }
}

fn ty_py(ty: &Ty) -> String {
    match ty {
        Ty::Str => "str".into(),
        Ty::Int => "int".into(),
        Ty::Float => "float".into(),
        Ty::Bool => "bool".into(),
        Ty::Null => "None".into(),
        Ty::Any => "Any".into(),
        Ty::Lit(s) => format!("Literal[{}]", string(s)),
        Ty::List(t) => format!("list[{}]", ty_py(t)),
        Ty::Map(t) => format!("dict[str, {}]", ty_py(t)),
        Ty::Ref(n) => n.clone(),
        Ty::Union(ts) => {
            // Literals together: `Literal["a", "b"] | None`.
            let lits: Vec<String> = ts
                .iter()
                .filter_map(|t| match t {
                    Ty::Lit(s) => Some(string(s)),
                    _ => None,
                })
                .collect();
            let mut parts = Vec::new();
            if !lits.is_empty() {
                parts.push(format!("Literal[{}]", lits.join(", ")));
            }
            parts.extend(ts.iter().filter(|t| !matches!(t, Ty::Lit(_))).map(ty_py));
            parts.join(" | ")
        }
    }
}

fn docstring(out: &mut String, indent: &str, doc: Option<&str>) {
    let Some(doc) = doc else { return };
    let doc = doc.replace('\\', "\\\\").replace("\"\"\"", "\\\"\\\"\\\"");
    if !doc.contains('\n') {
        writeln!(out, "{indent}\"\"\"{doc}\"\"\"").unwrap();
        return;
    }
    write!(out, "{indent}\"\"\"").unwrap();
    for (i, line) in doc.lines().enumerate() {
        if i > 0 && !line.is_empty() {
            out.push_str(indent);
        }
        out.push_str(line);
        out.push('\n');
    }
    writeln!(out, "{indent}\"\"\"").unwrap();
}

fn string(s: &str) -> String {
    serde_json::to_string(s).expect("a string")
}

fn is_ident(name: &str) -> bool {
    name.chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !KEYWORDS.contains(&name)
}

/// A usable Python name for `name`: `object-store` -> `object_store`,
/// `from` -> `from_`.
fn ident(name: &str) -> String {
    let mut s: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    if s.starts_with(|c: char| c.is_ascii_digit()) {
        s.insert(0, '_');
    }
    if KEYWORDS.contains(&s.as_str()) {
        s.push('_');
    }
    s
}

const KEYWORDS: &[&str] = &[
    "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class", "continue",
    "def", "del", "elif", "else", "except", "finally", "for", "from", "global", "if", "import",
    "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return", "try", "while",
    "with", "yield",
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standard_schema;

    #[test]
    fn records_are_typed_dicts() {
        let py = python(&standard_schema());
        assert!(py.contains("class Task(TypedDict):\n"), "{py}");
        assert!(py.contains("    id: str\n"));
        assert!(py.contains("    retries: NotRequired[int | None]\n"));
        assert!(py.contains("    run: Run\n"));
        assert!(
            py.contains("Run: TypeAlias = DockerRun | EmptyRun | K8sRun | ProcessRun | WasmRun\n")
        );
        assert!(py.contains("TriggerRule: TypeAlias = Literal[\n    \"all_success\",\n"));
        // Durations can be timedeltas.
        assert!(
            py.contains("Duration: TypeAlias = int | str | timedelta\n"),
            "{py}"
        );
        assert!(
            py.contains("    timeout: NotRequired[Duration | None]\n"),
            "{py}"
        );
        assert!(py.contains("    type: Literal[\"k8s\"]\n"));
    }

    #[test]
    fn dags_and_tasks_have_their_optional_fields_as_options() {
        let py = python(&standard_schema());
        let options = py
            .split("class TaskOptions(TypedDict):\n")
            .nth(1)
            .expect(&py);
        let options = options.split("\n\n\n").next().unwrap();
        assert!(
            options.contains("    retries: NotRequired[int | None]\n"),
            "{options}"
        );
        assert!(!options.contains("    id:"), "{options}");
        assert!(!options.contains("    run:"), "{options}");
        assert!(py.contains("class DagOptions(TypedDict):\n"));
    }

    #[test]
    fn each_runner_has_a_function_with_keyword_arguments() {
        let py = python(&standard_schema());
        // Required settings come first, and may be given by position.
        assert!(
            py.contains("def k8s(\n    image: str,\n    *,\n    args:"),
            "{py}"
        );
        assert!(
            py.contains("def process(\n    command: list[str],\n    *,\n"),
            "{py}"
        );
        assert!(py.contains("    namespace: str | None = None,\n"));
        assert!(py.contains("    image_pull_policy: Literal[\"Always\", \"IfNotPresent\", \"Never\"] | None = None,\n"));
        assert!(py.contains("def empty() -> EmptyRun:\n"));
    }

    #[test]
    fn names_are_made_safe() {
        assert_eq!(ident("object-store"), "object_store");
        assert_eq!(ident("from"), "from_");
        assert!(!is_ident("from"));
        let schema = sewers_core::schema::dag_schema_for([
            ("greet".to_owned(), None),
            (
                "copy".to_owned(),
                Some(serde_json::json!({
                    "type": "object",
                    "properties": { "from": { "type": "string" } },
                    "required": ["from"],
                    "additionalProperties": false,
                })),
            ),
        ]);
        let py = python(&schema);
        assert!(
            py.contains("def greet(**settings: Any) -> GreetRun:\n"),
            "{py}"
        );
        assert!(py.contains("GreetRun: TypeAlias = dict[str, Any]\n"));
        assert!(
            py.contains("CopyRun = TypedDict(\n    \"CopyRun\",\n"),
            "{py}"
        );
        assert!(
            py.contains("    from_: str,\n    *,\n")
                || py.contains("    from_: str,\n) -> CopyRun"),
            "{py}"
        );
        assert!(py.contains("        \"from\": from_,\n"), "{py}");
    }
}
