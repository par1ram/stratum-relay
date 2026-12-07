fn main() -> Result<(), Box<dyn std::error::Error>> {
    let descriptor = protox::compile(["proto/control.proto"], ["proto"])?;
    tonic_prost_build::configure()
        .type_attribute(".", "#[derive(serde::Serialize)]")
        .compile_fds(descriptor)?;
    println!("cargo:rerun-if-changed=proto/control.proto");
    Ok(())
}
