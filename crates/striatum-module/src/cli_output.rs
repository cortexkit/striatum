use std::io;

use crate::ModuleError;

pub(super) fn required(bytes: &[u8]) -> Result<(), ModuleError> {
    cortexkit_cli_output::write_all(bytes).map_err(write_error)
}

pub(super) fn required_line(mut text: String) -> Result<(), ModuleError> {
    text.push('\n');
    required(text.as_bytes())
}

pub(super) fn write_error(error: io::Error) -> ModuleError {
    ModuleError::Message(format!("The output could not be written: {error}"))
}
