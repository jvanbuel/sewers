//! TypeScript: interfaces, literal unions, and a function per runner.
//! Only erasable syntax, so Node can run it by stripping the types.

use std::fmt::Write;

use serde_json::Value;

use crate::model::{Decl, Field, Model, Ty, read};

/// The TypeScript types for DAGs following `schema`.
pub fn typescript(schema: &Value) -> String {
    let model = read(schema).unwrap_or_else(|e| panic!("unsupported schema: {e}"));
    let mut out = format!("// {}\n", crate::HEADER);
    for decl in &model.decls {
        out.push('\n');
        decl_ts(&mut out, decl);
        if let Decl::Record { name, fields, .. } = decl
            && crate::WITH_OPTIONS.contains(&name.as_str())
        {
            let required: Vec<String> = fields
                .iter()
                .filter(|f| f.required)
                .map(|f| string(&f.name))
                .collect();
            writeln!(
                out,
                "\n/** The optional fields of a `{name}`. */\nexport type {name}Options = Omit<{name}, {}>;",
                required.join(" | ")
            )
            .unwrap();
        }
    }
    runners_ts(&mut out, &model);
    out
}

fn decl_ts(out: &mut String, decl: &Decl) {
    match decl {
        Decl::Record {
            name,
            doc,
            fields,
            open,
        } => {
            comment(out, "", doc.as_deref());
            writeln!(out, "export interface {name} {{").unwrap();
            for f in fields {
                field_ts(out, f);
            }
            if *open {
                out.push_str("  [setting: string]: unknown;\n");
            }
            out.push_str("}\n");
        }
        Decl::Enum { name, doc, values } => {
            comment(out, "", doc.as_deref());
            writeln!(out, "export type {name} =").unwrap();
            for (i, (v, d)) in values.iter().enumerate() {
                comment(out, "  ", d.as_deref());
                let end = if i + 1 == values.len() { ";" } else { "" };
                writeln!(out, "  | {}{end}", string(v)).unwrap();
            }
        }
        Decl::Alias { name, doc, ty } => {
            comment(out, "", doc.as_deref());
            writeln!(out, "export type {name} = {};", ty_ts(ty)).unwrap();
        }
    }
}

fn field_ts(out: &mut String, f: &Field) {
    comment(out, "  ", f.doc.as_deref());
    let optional = if f.required { "" } else { "?" };
    writeln!(out, "  {}{optional}: {};", key(&f.name), ty_ts(&f.ty)).unwrap();
}

fn runners_ts(out: &mut String, model: &Model) {
    for r in &model.runners {
        let Some(Decl::Record { doc, fields, .. }) = model.decl(&r.decl) else {
            continue;
        };
        out.push('\n');
        let mut text = format!("Builds a task's `run` block with `type: {}`.", r.kind);
        if let Some(d) = doc {
            text = format!("{d}\n\n{text}");
        }
        comment(out, "", Some(&text));
        // Settings may be left out if none is required.
        let default = if fields.iter().any(|f| f.required && f.name != "type") {
            ""
        } else {
            " = {}"
        };
        writeln!(
            out,
            "export function {}(settings: Omit<{}, \"type\">{default}): {} {{\n  return {{ type: {}, ...settings }};\n}}",
            camel(&r.kind),
            r.decl,
            r.decl,
            string(&r.kind),
        )
        .unwrap();
    }
}

fn ty_ts(ty: &Ty) -> String {
    match ty {
        Ty::Str => "string".into(),
        Ty::Int | Ty::Float => "number".into(),
        Ty::Bool => "boolean".into(),
        Ty::Null => "null".into(),
        Ty::Any => "unknown".into(),
        Ty::Lit(s) => string(s),
        Ty::List(t) => match **t {
            Ty::Union(_) => format!("Array<{}>", ty_ts(t)),
            _ => format!("{}[]", ty_ts(t)),
        },
        Ty::Map(t) => format!("Record<string, {}>", ty_ts(t)),
        Ty::Ref(n) => n.clone(),
        Ty::Union(ts) => ts.iter().map(ty_ts).collect::<Vec<_>>().join(" | "),
    }
}

fn comment(out: &mut String, indent: &str, doc: Option<&str>) {
    let Some(doc) = doc else { return };
    let doc = doc.replace("*/", "*\\/");
    let lines: Vec<&str> = doc.lines().collect();
    if let [line] = lines.as_slice() {
        writeln!(out, "{indent}/** {line} */").unwrap();
        return;
    }
    writeln!(out, "{indent}/**").unwrap();
    for line in lines {
        if line.is_empty() {
            writeln!(out, "{indent} *").unwrap();
        } else {
            writeln!(out, "{indent} * {line}").unwrap();
        }
    }
    writeln!(out, "{indent} */").unwrap();
}

fn string(s: &str) -> String {
    serde_json::to_string(s).expect("a string")
}

/// A property name, quoted unless it is an identifier.
fn key(name: &str) -> String {
    let ident = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if ident { name.to_owned() } else { string(name) }
}

/// `object-store` -> `objectStore`.
fn camel(kind: &str) -> String {
    let p = crate::model::pascal(kind);
    let mut c = p.chars();
    let name = c
        .next()
        .map(|f| f.to_ascii_lowercase().to_string() + c.as_str())
        .unwrap_or_default();
    if RESERVED.contains(&name.as_str()) || name.starts_with(|c: char| c.is_ascii_digit()) {
        format!("{name}_")
    } else {
        name
    }
}

const RESERVED: &[&str] = &[
    "break",
    "case",
    "catch",
    "class",
    "const",
    "continue",
    "debugger",
    "default",
    "delete",
    "do",
    "else",
    "enum",
    "export",
    "extends",
    "false",
    "finally",
    "for",
    "function",
    "if",
    "import",
    "in",
    "instanceof",
    "new",
    "null",
    "return",
    "super",
    "switch",
    "this",
    "throw",
    "true",
    "try",
    "typeof",
    "var",
    "void",
    "while",
    "with",
    "yield",
    "let",
    "static",
    "implements",
    "interface",
    "package",
    "private",
    "protected",
    "public",
    "await",
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standard_schema;

    #[test]
    fn records_are_interfaces_with_optional_fields() {
        let ts = typescript(&standard_schema());
        assert!(ts.contains("export interface Task {\n"), "{ts}");
        assert!(ts.contains("  id: string;\n"));
        assert!(ts.contains("  retries?: number | null;\n"));
        assert!(ts.contains("  run: Run;\n"));
        assert!(ts.contains("  env?: Record<string, string>;\n"));
        assert!(
            ts.contains("export type Run = DockerRun | EmptyRun | K8sRun | ProcessRun | WasmRun;")
        );
        assert!(ts.contains("  | \"all_success\"\n"));
        assert!(ts.contains("export type Schedule = string | AssetSchedule;"));
        // The optional fields, for builders.
        assert!(
            ts.contains("export type TaskOptions = Omit<Task, \"id\" | \"run\">;"),
            "{ts}"
        );
        assert!(ts.contains("export type DagOptions = Omit<Dag, \"name\" | \"tasks\">;"));
    }

    #[test]
    fn each_runner_has_a_function() {
        let ts = typescript(&standard_schema());
        assert!(ts.contains(
            "export function k8s(settings: Omit<K8sRun, \"type\">): K8sRun {\n  return { type: \"k8s\", ...settings };\n}"
        ), "{ts}");
        // Nothing required: the settings may be left out.
        assert!(
            ts.contains("export function empty(settings: Omit<EmptyRun, \"type\"> = {}): EmptyRun")
        );
    }

    #[test]
    fn names_are_made_safe() {
        assert_eq!(camel("object-store"), "objectStore");
        assert_eq!(camel("delete"), "delete_");
        assert_eq!(key("a-b"), "\"a-b\"");
        assert_eq!(key("a_b"), "a_b");
        let schema = sewers_core::schema::dag_schema_for([("greet".to_owned(), None)]);
        let ts = typescript(&schema);
        assert!(ts.contains("  [setting: string]: unknown;\n"), "{ts}");
    }
}
