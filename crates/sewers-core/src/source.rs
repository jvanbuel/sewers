//! Where a DAG file's text comes from: the file itself (YAML or JSON), or,
//! for a *DAG program*, what the program prints.
//!
//! A DAG written with an SDK is a program that prints the DAG as JSON
//! (`etl.emit()`). sewers runs it whenever it loads the file (`validate`,
//! `run`, `serve`), in the file's directory, with a time limit:
//!
//! | File | Run with |
//! |---|---|
//! | `.py` | `$SEWERS_PYTHON`, else `python3` |
//! | `.ts`, `.mts`, `.js`, `.mjs` | `$SEWERS_NODE`, else `node` |
//!
//! A Python file isn't run as `__main__`: if it defines a DAG with the SDK
//! at module level, sewers prints that one (no `emit()` needed); a
//! JavaScript or TypeScript module exports it (`export default dag(…)`).
//! Otherwise, whatever the program printed is the DAG.
//! | `.yaml`, `.yml`, `.json` | not run: read |
//! | anything else, executable | itself |
//!
//! The program only describes the DAG; its tasks run later, with their
//! runners. What it prints is stored like a YAML file's contents, so runs
//! keep the DAG as it was when they were created.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::dag::DagError;

/// How long a DAG program may take.
pub const PROGRAM_TIMEOUT: Duration = Duration::from_secs(60);

/// The DAG text of the file at `path`: its contents, or what it prints if
/// it is a program.
pub fn read(path: &Path) -> Result<String, DagError> {
    read_with_timeout(path, PROGRAM_TIMEOUT)
}

pub fn read_with_timeout(path: &Path, timeout: Duration) -> Result<String, DagError> {
    match program(path) {
        Some(cmd) => run(path, cmd, timeout),
        None => std::fs::read_to_string(path).map_err(|source| DagError::Io {
            path: path.to_owned(),
            source,
        }),
    }
}

/// The command that runs `path`, if it is a program.
fn program(path: &Path) -> Option<Command> {
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
    let interpreter = |var: &str, default: &str, bootstrap: &[&str]| {
        let mut cmd = Command::new(std::env::var_os(var).unwrap_or_else(|| default.into()));
        cmd.args(bootstrap).arg(path);
        cmd
    };
    match ext {
        "yaml" | "yml" | "json" => None,
        "py" => Some(interpreter(
            "SEWERS_PYTHON",
            "python3",
            &["-c", PYTHON_BOOTSTRAP],
        )),
        "ts" | "mts" | "js" | "mjs" => Some(interpreter(
            "SEWERS_NODE",
            "node",
            &["--input-type=module", "--eval", NODE_BOOTSTRAP],
        )),
        _ if is_executable(path) => Some(Command::new(path)),
        _ => None,
    }
}

/// Runs a Python DAG file (not as `__main__`), then prints the one DAG it
/// defines at module level (a builder marked `__sewers_dag__`, from the
/// SDK), or else what it printed itself. Its own prints go to stderr.
const PYTHON_BOOTSTRAP: &str = r#"
import io, os, runpy, sys
path = sys.argv[1]
sys.argv = [path]
sys.path.insert(0, os.path.dirname(os.path.abspath(path)))
out, sys.stdout = sys.stdout, io.StringIO()
try:
    found = runpy.run_path(path, run_name="__sewers__")
finally:
    printed, sys.stdout = sys.stdout.getvalue(), out
dags = []
for value in found.values():
    if getattr(type(value), "__sewers_dag__", False) and not any(value is d for d in dags):
        dags.append(value)
if len(dags) > 1:
    names = ", ".join(str(getattr(d, "name", "?")) for d in dags)
    sys.exit(f"defines {len(dags)} DAGs ({names}); a file has one")
if dags:
    sys.stderr.write(printed)
    print(dags[0].to_json())
else:
    sys.stdout.write(printed)
"#;

/// Imports a JavaScript or TypeScript DAG module, then prints the one DAG
/// it exports (a builder marked with `Symbol.for("sewers.dag")`, from the
/// SDK), or else what it printed itself. Its own prints go to stderr.
const NODE_BOOTSTRAP: &str = r#"
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
const file = process.argv[process.argv.length - 1];
const write = process.stdout.write.bind(process.stdout);
let printed = "";
process.stdout.write = (chunk, ...rest) => {
  printed += typeof chunk === "string" ? chunk : Buffer.from(chunk).toString();
  const done = rest.find((r) => typeof r === "function");
  if (done) done();
  return true;
};
let mod;
try {
  mod = await import(pathToFileURL(resolve(file)).href);
} finally {
  process.stdout.write = write;
}
const dags = [...new Set(Object.values(mod).filter((v) => v != null && v[Symbol.for("sewers.dag")]))];
if (dags.length > 1) {
  const names = dags.map((d) => d.name ?? "?").join(", ");
  process.stderr.write(`defines ${dags.length} DAGs (${names}); a file has one\n`);
  process.exit(1);
}
if (dags.length === 1) {
  process.stderr.write(printed);
  write(JSON.stringify(dags[0]) + "\n");
} else {
  write(printed);
}
"#;

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn is_executable(_: &Path) -> bool {
    false
}

fn run(path: &Path, mut cmd: Command, timeout: Duration) -> Result<String, DagError> {
    let fail = |reason: String| DagError::Program {
        path: path.to_owned(),
        reason,
    };
    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .map_or_else(|| PathBuf::from("."), Path::to_owned);
    let mut child = cmd
        .current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            let program = cmd.get_program().to_string_lossy().into_owned();
            fail(format!("cannot run `{program}`: {e}"))
        })?;
    // Read both pipes while waiting, so a chatty program can't block on a
    // full one.
    let drain = |mut pipe: Box<dyn Read + Send>| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = pipe.read_to_end(&mut buf);
            buf
        })
    };
    let stdout = drain(Box::new(child.stdout.take().expect("piped")));
    let stderr = drain(Box::new(child.stderr.take().expect("piped")));
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(fail(format!(
                    "did not finish within {} s",
                    timeout.as_secs_f64()
                )));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(5)),
            Err(e) => return Err(fail(e.to_string())),
        }
    };
    let stdout = stdout.join().unwrap_or_default();
    let stderr = String::from_utf8_lossy(&stderr.join().unwrap_or_default()).into_owned();
    if !status.success() {
        return Err(fail(format!("{status}{}", tail(&stderr))));
    }
    let text = String::from_utf8(stdout).map_err(|_| fail("printed invalid UTF-8".into()))?;
    if text.trim().is_empty() {
        return Err(fail(format!(
            "printed no DAG (does it call `emit()`?){}",
            tail(&stderr)
        )));
    }
    Ok(text)
}

/// The end of a program's stderr, for an error message.
fn tail(stderr: &str) -> String {
    let lines: Vec<&str> = stderr.trim_end().lines().collect();
    if lines.is_empty() {
        return String::new();
    }
    let from = lines.len().saturating_sub(20);
    format!(":\n{}", lines[from..].join("\n"))
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    /// Just-written executables can be briefly busy while another test
    /// thread forks.
    fn read_retrying(path: &Path, timeout: Duration) -> Result<String, DagError> {
        loop {
            match read_with_timeout(path, timeout) {
                Err(e) if e.to_string().contains("Text file busy") => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                other => return other,
            }
        }
    }

    #[test]
    fn files_are_read_and_programs_run() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("d.yaml"), "name: d\n").unwrap();
        assert_eq!(read(&dir.path().join("d.yaml")).unwrap(), "name: d\n");
        // A YAML file that happens to be executable is still read.
        let yaml = script(dir.path(), "x.yaml", "exit 1");
        assert!(read(&yaml).unwrap().starts_with("#!/bin/sh"));
        // A program runs in its directory.
        let p = script(
            dir.path(),
            "dag",
            r#"echo "{\"name\": \"$(basename "$PWD")\"}""#,
        );
        let name = dir.path().file_name().unwrap().to_str().unwrap();
        assert_eq!(
            read_retrying(&p, PROGRAM_TIMEOUT).unwrap().trim(),
            format!("{{\"name\": \"{name}\"}}")
        );
    }

    #[test]
    fn a_failing_program_says_why() {
        let dir = tempfile::tempdir().unwrap();
        let p = script(dir.path(), "dag", "echo 'NameError: nme' >&2; exit 3");
        let err = read_retrying(&p, PROGRAM_TIMEOUT).unwrap_err().to_string();
        assert!(err.contains("exit status: 3"), "{err}");
        assert!(err.contains("NameError: nme"), "{err}");
        assert!(err.contains(&p.display().to_string()), "{err}");
        let p = script(dir.path(), "quiet", "true");
        let err = read_retrying(&p, PROGRAM_TIMEOUT).unwrap_err().to_string();
        assert!(err.contains("printed no DAG"), "{err}");
    }

    #[test]
    fn a_program_that_hangs_is_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let p = script(dir.path(), "dag", "sleep 30");
        let start = Instant::now();
        let err = read_retrying(&p, Duration::from_millis(200))
            .unwrap_err()
            .to_string();
        assert!(err.contains("did not finish within 0.2 s"), "{err}");
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn interpreters_are_chosen_by_extension() {
        let dir = tempfile::tempdir().unwrap();
        let py = dir.path().join("etl.py");
        std::fs::write(&py, "print('{\"name\": \"from python\"}')\n").unwrap();
        match read(&py) {
            Ok(text) => assert_eq!(text.trim(), r#"{"name": "from python"}"#),
            // No python3 here: the error names it.
            Err(e) => assert!(e.to_string().contains("python3"), "{e}"),
        }
        let ts = dir.path().join("etl.ts");
        std::fs::write(
            &ts,
            "const n: string = 'from ts';\nconsole.log(JSON.stringify({ name: n }));\n",
        )
        .unwrap();
        match read(&ts) {
            Ok(text) => assert_eq!(text.trim(), r#"{"name":"from ts"}"#),
            Err(e) => assert!(e.to_string().contains("node"), "{e}"),
        }
    }

    /// Stands in for the SDKs' DAG builders: marked, and printable.
    const PY_DAG: &str = "class Dag:\n    __sewers_dag__ = True\n    def __init__(self, name):\n        self.name = name\n    def to_json(self):\n        return '{\"name\": \"%s\"}' % self.name\n";

    const TS_DAG: &str = "class Dag {\n  name: string;\n  constructor(name: string) { this.name = name; }\n  get [Symbol.for(\"sewers.dag\")]() { return true; }\n  toJSON() { return { name: this.name }; }\n}\n";

    /// `Ok(None)` if the interpreter isn't installed.
    fn load(dir: &Path, file: &str, body: &str) -> Result<Option<String>, String> {
        let path = dir.join(file);
        std::fs::write(&path, body).unwrap();
        match read(&path) {
            Ok(text) => Ok(Some(text.trim().to_owned())),
            Err(e) if e.to_string().contains("cannot run") => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    #[test]
    fn a_python_file_needs_no_emit() {
        let dir = tempfile::tempdir().unwrap();
        // Defined at module level; the file's own prints don't get in the way;
        // `if __name__ == "__main__"` blocks don't run.
        let body = format!(
            "{PY_DAG}\nprint('building')\netl = Dag('etl')\nif __name__ == '__main__':\n    raise SystemExit('ran as main')\n"
        );
        let Some(text) = load(dir.path(), "etl.py", &body).unwrap() else {
            return;
        };
        assert_eq!(text, r#"{"name": "etl"}"#);

        // A module next to it can be imported.
        std::fs::write(dir.path().join("shared.py"), format!("{PY_DAG}\n")).unwrap();
        let text = load(
            dir.path(),
            "uses.py",
            "from shared import Dag\nd = Dag('uses')\n",
        )
        .unwrap();
        assert_eq!(text.as_deref(), Some(r#"{"name": "uses"}"#));

        // One DAG a file.
        let err = load(
            dir.path(),
            "two.py",
            &format!("{PY_DAG}\na = Dag('a')\nb = Dag('b')\nalso_a = a\n"),
        )
        .unwrap_err();
        assert!(err.contains("2 DAGs") && err.contains("a, b"), "{err}");
    }

    #[test]
    fn a_typescript_module_exports_its_dag() {
        let dir = tempfile::tempdir().unwrap();
        let body = format!("{TS_DAG}\nconsole.log('building');\nexport default new Dag('etl');\n");
        let Some(text) = load(dir.path(), "etl.ts", &body).unwrap() else {
            return;
        };
        assert_eq!(text, r#"{"name":"etl"}"#);
        let named = format!("{TS_DAG}\nexport const etl = new Dag('named');\n");
        assert_eq!(
            load(dir.path(), "named.ts", &named).unwrap().as_deref(),
            Some(r#"{"name":"named"}"#)
        );
        let err = load(
            dir.path(),
            "two.ts",
            &format!("{TS_DAG}\nexport const a = new Dag('a');\nexport const b = new Dag('b');\n"),
        )
        .unwrap_err();
        assert!(err.contains("2 DAGs") && err.contains("a, b"), "{err}");
    }
}
