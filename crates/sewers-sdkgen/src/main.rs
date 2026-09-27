//! `sewers-sdkgen`: regenerates the SDKs' committed files (`sdk/`) from the
//! schema of the runners that come with sewers. `--check` fails if they
//! are out of date. `--schema FILE python|typescript` prints the types for
//! another schema (e.g. `sewers schema` with your plugins).

use std::path::Path;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    match args.as_slice() {
        [] | ["--check"] => {
            let check = !args.is_empty();
            let mut stale = false;
            for out in sewers_sdkgen::outputs(&sewers_sdkgen::standard_schema()) {
                let path = root.join(&out.path);
                let current = std::fs::read_to_string(&path).unwrap_or_default();
                if current == out.contents {
                    continue;
                }
                if check {
                    eprintln!("out of date: {}", out.path);
                    stale = true;
                    continue;
                }
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir).expect("create the directory");
                }
                std::fs::write(&path, &out.contents).expect("write the file");
                println!("wrote {}", out.path);
            }
            if stale {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        ["--schema", file, lang @ ("python" | "typescript")] => {
            let schema: serde_json::Value = match std::fs::read_to_string(file)
                .map_err(|e| e.to_string())
                .and_then(|s| serde_json::from_str(&s).map_err(|e| e.to_string()))
            {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: {file}: {e}");
                    return ExitCode::FAILURE;
                }
            };
            print!(
                "{}",
                match *lang {
                    "python" => sewers_sdkgen::python(&schema),
                    _ => sewers_sdkgen::typescript(&schema),
                }
            );
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!("usage: sewers-sdkgen [--check] | --schema FILE python|typescript");
            ExitCode::FAILURE
        }
    }
}
