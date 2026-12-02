fn main() {
    println!("cargo:rerun-if-changed=src/engine/scripting/fpconv");
    cc::Build::new()
        .file("src/engine/scripting/fpconv/fpconv_dtoa.c")
        .define("fpconv_dtoa", "pgcache_fpconv_dtoa")
        .compile("pgcache_fpconv");
    println!("cargo:rerun-if-changed=src/long_double.c");
    println!("cargo:rerun-if-changed=src/server/client_eviction/config_number.c");
    cc::Build::new()
        .file("src/long_double.c")
        .file("src/server/client_eviction/config_number.c")
        .flag_if_supported("-std=c11")
        .compile("pgcache_long_double");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        println!("cargo:rustc-link-lib=m");
    }
}
