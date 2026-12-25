use cortexkit_windows_program_info::{check_program, module_name, Program};

/// A program without this information builds and runs as before, so nothing else
/// would show that the build script's call got lost.
#[test]
fn windows_shows_the_programs_name_version_and_icon() {
    check_program(
        env!("CARGO_BIN_EXE_ck-striatum").as_ref(),
        &Program {
            file: "ck-striatum",
            description: module_name("striatum"),
            version: env!("CARGO_PKG_VERSION"),
        },
    )
    .unwrap_or_else(|wrong| panic!("{wrong}"));
}
