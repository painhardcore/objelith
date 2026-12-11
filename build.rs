use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::{env, fs};

fn main() {
    let dist = Path::new(env!("CARGO_MANIFEST_DIR")).join("console/dist");
    println!("cargo:rerun-if-changed={}", dist.display());
    let mut files = Vec::new();
    if dist.is_dir() {
        walk(&dist, &mut files);
        files.sort();
    } else {
        println!("cargo:warning=console/dist is missing, so this binary serves no web console: run `bun install && bun run build` in console/ first");
    }
    let mut out = String::from("&[\n");
    for path in files.iter().filter(|p| !matches!(p.extension().and_then(|e| e.to_str()), Some("br" | "gz"))) {
        let name = path.strip_prefix(&dist).expect("walked under dist").to_str().expect("console file names are UTF-8").replace('\\', "/");
        let variant = |ext: &str| {
            let p = PathBuf::from(format!("{}.{ext}", path.display()));
            if p.is_file() { format!("Some(include_bytes!({p:?}))") } else { "None".to_owned() }
        };
        writeln!(out, "    Asset {{ name: {name:?}, raw: include_bytes!({path:?}), br: {}, gz: {} }},", variant("br"), variant("gz")).expect("writing to a String");
    }
    out.push(']');
    fs::write(Path::new(&env::var("OUT_DIR").expect("cargo sets OUT_DIR")).join("console_assets.rs"), out).expect("writing console_assets.rs");
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("reading console/dist") {
        let path = entry.expect("reading console/dist").path();
        if path.is_dir() {
            walk(&path, out);
        } else {
            out.push(path);
        }
    }
}
