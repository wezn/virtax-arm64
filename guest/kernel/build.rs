use std::path::{Path, PathBuf};
use std::process::Command;

const MODULE: &str = "virtax_guest";
const SOURCES: [&str; 3] = ["Kbuild", "c", "zig"];
const HEADERS: &str = "VIRTAX_KERNEL_HEADERS";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-env-changed={HEADERS}");
    let out = PathBuf::from(std::env::var("OUT_DIR")?).join("module");
    std::fs::create_dir_all(&out)?;
    for source in SOURCES {
        println!("cargo::rerun-if-changed={source}");
        copy(Path::new(source), &out.join(source))?;
    }
    let headers = headers()?;
    for built in [".config", "Module.symvers"] {
        println!("cargo::rerun-if-changed={}", headers.join(built).display());
    }
    let clang = clang_version()?;
    let config = std::fs::read_to_string(headers.join(".config"))?;
    let mut make = Command::new("make");
    make.arg("-C")
        .arg(&headers)
        .arg(format!("M={}", out.display()));
    // An arm64 guest kernel's module, built wherever the build runs: clang
    // takes its target from ARCH. An x86-64 one is built as it always was.
    if config.lines().any(|line| line == "CONFIG_ARM64=y") {
        make.arg("ARCH=arm64");
    }
    let status = make
        .arg(format!("LLVM=-{}", clang.major))
        .args([
            "CONFIG_CC_IS_GCC=",
            "CONFIG_CC_IS_CLANG=y",
            "CONFIG_GCC_VERSION=0",
            "CONFIG_UBSAN_BOUNDS_STRICT=",
            "CONFIG_FTRACE_MCOUNT_USE_CC=",
            "CONFIG_CC_IMPLICIT_FALLTHROUGH=-Wimplicit-fallthrough",
            "CONFIG_WERROR=",
        ])
        .arg(format!("CONFIG_CLANG_VERSION={}", clang.number()))
        .arg("modules")
        .status()?;
    if !status.success() {
        return Err(format!(
            "building {MODULE} against {} failed: {status}",
            headers.display()
        )
        .into());
    }
    let module = out.join(format!("{MODULE}.ko"));
    if !module.exists() {
        return Err(format!("{} was not built", module.display()).into());
    }
    Ok(())
}

fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    if !from.is_dir() {
        return std::fs::copy(from, to).map(drop);
    }
    if to.exists() {
        std::fs::remove_dir_all(to)?;
    }
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        copy(&entry.path(), &to.join(entry.file_name()))?;
    }
    Ok(())
}

fn headers() -> Result<PathBuf, Box<dyn std::error::Error>> {
    if let Some(chosen) = std::env::var_os(HEADERS) {
        return Ok(PathBuf::from(chosen));
    }
    let running = std::fs::read_to_string("/proc/sys/kernel/osrelease")?;
    let modules = Path::new("/lib/modules");
    let own = modules.join(running.trim()).join("build");
    if own.exists() {
        return Ok(own);
    }
    let mut installed: Vec<PathBuf> = std::fs::read_dir(modules)?
        .filter_map(Result::ok)
        .map(|entry| entry.path().join("build"))
        .filter(|build| build.exists())
        .collect();
    installed.sort();
    installed.pop().ok_or_else(|| {
        format!(
            "no kernel headers under {}; set {HEADERS}",
            modules.display()
        )
        .into()
    })
}

struct Clang {
    major: u32,
    minor: u32,
    patch: u32,
}

impl Clang {
    fn number(&self) -> u32 {
        self.major * 10000 + self.minor * 100 + self.patch
    }
}

fn clang_version() -> Result<Clang, Box<dyn std::error::Error>> {
    let output = Command::new("zig").args(["cc", "--version"]).output()?;
    let text = String::from_utf8(output.stdout)?;
    let version = text
        .split_whitespace()
        .skip_while(|word| *word != "version")
        .nth(1)
        .ok_or("zig cc does not say its clang version")?;
    let mut parts = version.split('.').map(str::parse::<u32>);
    match (parts.next(), parts.next(), parts.next()) {
        (Some(Ok(major)), Some(Ok(minor)), Some(Ok(patch))) => Ok(Clang {
            major,
            minor,
            patch,
        }),
        _ => Err(format!("cannot read the clang version {version}").into()),
    }
}
