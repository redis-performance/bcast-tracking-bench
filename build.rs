use std::{env, fs, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=Cargo.lock");
    let rustc = Command::new(env::var_os("RUSTC").unwrap())
        .arg("--version")
        .output()
        .unwrap();
    println!(
        "cargo:rustc-env=BUILD_RUSTC={}",
        String::from_utf8_lossy(&rustc.stdout).trim()
    );
    println!(
        "cargo:rustc-env=BUILD_TARGET={}",
        env::var("TARGET").unwrap()
    );
    let lock = fs::read_to_string("Cargo.lock").unwrap();
    for name in ["fred", "rustls", "tokio-rustls", "aws-lc-rs", "aws-lc-sys"] {
        let package = lock
            .split("[[package]]")
            .find(|p| p.contains(&format!("name = \"{name}\"\n")))
            .unwrap();
        let version = package
            .lines()
            .find_map(|l| l.strip_prefix("version = \""))
            .unwrap()
            .trim_end_matches('"');
        println!(
            "cargo:rustc-env=DEP_{}={version}",
            name.replace('-', "_").to_uppercase()
        );
    }
}
