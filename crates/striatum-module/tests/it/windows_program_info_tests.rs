use std::path::Path;

use cortexkit_windows_program_info::{check_program, module_name, Program};

/// A program without this information builds and runs as before, so nothing else
/// would show that the build script's call got lost.
#[test]
fn windows_shows_the_programs_name_version_and_icon() {
    let binary =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    check_program(
        &binary,
        &Program {
            file: "ck-striatum",
            description: module_name("striatum"),
            version: env!("CARGO_PKG_VERSION"),
        },
    )
    .unwrap_or_else(|wrong| panic!("{wrong}"));
}
