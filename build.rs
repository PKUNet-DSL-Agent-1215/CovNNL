use std::{env, path::PathBuf, process::Command};

fn run(command: &mut Command) {
    assert!(
        command.status().expect("CMake is required").success(),
        "native ASTRA-sim build failed"
    );
}

fn main() {
    let root = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let integration = root.join("integrations/astra");
    let astra = root.join("third_party/astra-sim/extern/network_backend/analytical");
    assert!(
        astra.join("extern/yaml-cpp/CMakeLists.txt").is_file(),
        "run sh integrations/astra/init.sh"
    );
    let build = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("astra");
    run(Command::new("cmake")
        .arg("-S")
        .arg(&integration)
        .arg("-B")
        .arg(&build)
        .arg("-DCMAKE_BUILD_TYPE=Release"));
    let jobs = env::var("NUM_JOBS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(2)
        .min(8);
    run(Command::new("cmake")
        .arg("--build")
        .arg(&build)
        .args(["--target", "astra_bridge", "--parallel"])
        .arg(jobs.to_string()));
    println!(
        "cargo:rustc-link-search=native={}",
        build.join("lib").display()
    );
    for name in [
        "astra_bridge",
        "Analytical_Congestion_Aware",
        "Analytical_Congestion_Unaware",
        "yaml-cpp",
    ] {
        println!("cargo:rustc-link-lib=static={name}");
    }
    let cpp = if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        "c++"
    } else {
        "stdc++"
    };
    println!("cargo:rustc-link-lib=dylib={cpp}");
    println!("cargo:rerun-if-changed={}", integration.display());
    println!("cargo:rerun-if-changed={}", astra.display());
}
