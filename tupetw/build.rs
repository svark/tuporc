use std::{env, fs, path::PathBuf, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=bpf/trace.bpf.c");
    println!("cargo:rerun-if-env-changed=TUPETW_BPF_OBJECT");
    println!("cargo:rerun-if-env-changed=BPF_CLANG");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("linux") {
        return;
    }
    assert_eq!(
        env::var("CARGO_CFG_TARGET_POINTER_WIDTH").as_deref(),
        Ok("64"),
        "Linux BPF tracing currently supports 64-bit targets"
    );
    let output = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("trace.bpf.o");
    if let Some(object) = env::var_os("TUPETW_BPF_OBJECT") {
        println!(
            "cargo:rerun-if-changed={}",
            PathBuf::from(&object).display()
        );
        fs::copy(object, &output).expect("unable to copy TUPETW_BPF_OBJECT");
        return;
    }
    let endian = env::var("CARGO_CFG_TARGET_ENDIAN").unwrap();
    let target = if endian == "big" { "bpfeb" } else { "bpfel" };
    let clang = env::var_os("BPF_CLANG").unwrap_or_else(|| "clang".into());
    let result = Command::new(clang)
        .args([
            "-target",
            target,
            "-O2",
            "-g",
            "-Wall",
            "-Werror",
            "-c",
            "bpf/trace.bpf.c",
            "-o",
        ])
        .arg(&output)
        .output()
        .expect(
            "Linux tracing needs clang with the BPF target; set BPF_CLANG or TUPETW_BPF_OBJECT",
        );
    assert!(
        result.status.success(),
        "BPF compilation failed:\n{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
