use std::{env, fs};

fn main() {
    if env::var_os("CARGO_FEATURE_GRAAL").is_none() {
        return;
    }
    let project = "../../../project.clj";
    println!("cargo:rerun-if-changed={project}");
    let source = fs::read_to_string(project)
        .expect("build the graal feature from the Datalevin source tree");
    let version = source
        .lines()
        .find_map(|line| line.trim().strip_prefix("(def version \""))
        .and_then(|v| v.strip_suffix("\")"))
        .filter(|v| !v.is_empty())
        .expect("expected (def version \"...\") in project.clj");
    println!("cargo:rustc-env=DATALEVIN_ENGINE_VERSION={version}");
}
