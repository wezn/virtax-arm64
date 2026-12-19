fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if std::env::var_os("CARGO_FEATURE_GUEST").is_some() {
        // The C library's loader, as the guest's architecture names it.
        let architecture = std::env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
        let loader = match architecture.as_str() {
            "x86_64" => "ld-linux-x86-64.so.2",
            "aarch64" => "ld-linux-aarch64.so.1",
            other => panic!("the guest's init is built for x86_64 or aarch64, not {other:?}"),
        };
        println!("cargo::rustc-link-arg-bins=-Wl,--dynamic-linker=/init/lib/{loader}");
        println!("cargo::rustc-link-arg-bins=-Wl,-rpath,/init/lib:/virtax/init/lib");
        println!("cargo::rustc-link-arg-cdylib=-Wl,-rpath,/init/lib:/virtax/init/lib");
    }
}
