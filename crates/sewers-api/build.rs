//! With feature `ui`, stages the built web UI (`web/build`) into OUT_DIR
//! for embedding, or a placeholder page when it hasn't been built: cargo
//! never runs npm.

use std::path::{Path, PathBuf};
use std::{env, fs};

fn main() {
    println!("cargo:rerun-if-changed=../../web/build");
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_UI");
    if env::var_os("CARGO_FEATURE_UI").is_none() {
        return;
    }
    let out = PathBuf::from(env::var("OUT_DIR").unwrap()).join("ui");
    let _ = fs::remove_dir_all(&out);
    fs::create_dir_all(&out).unwrap();
    let web = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap()).join("../../web/build");
    if web.join("index.html").is_file() {
        copy_dir(&web, &out);
    } else {
        println!(
            "cargo:warning=web/build is missing: embedding a placeholder UI \
             (run `npm ci && npm run build` in web/, then rebuild)"
        );
        fs::write(out.join("index.html"), PLACEHOLDER).unwrap();
    }
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

const PLACEHOLDER: &str = r#"<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>sewers</title></head>
<body style="font-family: system-ui, sans-serif; max-width: 40rem; margin: 10vh auto; padding: 0 1rem">
<h1>sewers</h1>
<p>This build doesn't include the web UI. Build it with
<code>npm ci &amp;&amp; npm run build</code> in <code>web/</code> and rebuild sewers.</p>
<p>The API and its interactive docs are at <a href="/api/v1/docs">/api/v1/docs</a>.</p>
</body>
</html>
"#;
