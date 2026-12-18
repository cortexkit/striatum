//! Offline diagnostics confined to the runner's `XDG_DATA_HOME` and `XDG_CONFIG_HOME`.

use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use cortexkit_doctor::module::{self, CheckError, FixOutcome, FixRefusal, PreflightError};
use cortexkit_doctor::{
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use striatum_store::{probe_database, DatabaseKind, DatabaseProbe};

use crate::config_overrides::{load_offline_config, OfflineConfigError};
use crate::DEFAULT_MODULE_ID;

#[cfg(test)]
#[path = "doctor_tests.rs"]
mod tests;

// The CortexKit daemon captures routing's stderr in run/logs, outside routing's
// data folder. The manifest's logs/*.log glob only sees logs written there by routing.
const MANIFEST: &str = include_str!("../doctor-manifest.json");

pub(super) fn run(args: &[impl AsRef<OsStr>]) -> ExitCode {
    module::run(
        args,
        |mode| check(&home("XDG_DATA_HOME")?, &home("XDG_CONFIG_HOME")?, mode),
        |_| Err(PreflightError::Failed),
        |_| FixOutcome::refused(FixRefusal::PlanChanged),
        MANIFEST,
    )
}

fn home(variable: &str) -> Result<PathBuf, CheckError> {
    let path = PathBuf::from(std::env::var_os(variable).ok_or(CheckError)?);
    path.is_absolute().then_some(path).ok_or(CheckError)
}

fn check(data_home: &Path, config_home: &Path, mode: Mode) -> Result<Vec<Finding>, CheckError> {
    let mut findings = Vec::new();
    let config = config_home.join("cortexkit/striatum.jsonc");
    if let Some(code) = settings_error(config_home, &config) {
        findings.push(finding(
            "settings.invalid",
            Severity::Error,
            "AI Model Routing can't use a value in its settings file. Run `ck-striatum --check-config` to see which one.",
            vec![
                path_evidence("path", PathCategory::Config, &config)?,
                code_evidence(code),
            ],
        ));
    }
    let data = data_home.join("cortexkit/striatum");
    let mut in_use = Vec::new();
    for (name, kind) in [
        ("store", DatabaseKind::State),
        ("history", DatabaseKind::History),
    ] {
        let path = data.join(format!("{name}.db"));
        let Some(resolved) = regular_file_in(data_home, &path).map_err(|_| CheckError)? else {
            continue;
        };
        let probe = probe_database(&resolved, kind, mode == Mode::Full).map_err(|_| CheckError)?;
        match probe {
            DatabaseProbe::InUse => in_use.push(path_evidence(
                &format!("{name}_path"),
                PathCategory::Data,
                &path,
            )?),
            DatabaseProbe::Offline {
                newer_version,
                integrity_error,
            } => {
                database_findings(&mut findings, name, &path, newer_version, integrity_error)?;
            }
        }
    }
    if !in_use.is_empty() {
        findings.push(finding(
            "store.in_use",
            Severity::Info,
            "AI Model Routing's store is in use, so this check skipped it.",
            in_use,
        ));
    }
    Ok(findings)
}

fn settings_error(home: &Path, path: &Path) -> Option<&'static str> {
    let file = match regular_file_in(home, path) {
        Ok(Some(file)) => file,
        Ok(None) => return None,
        Err(_) => return Some("read_failed"),
    };
    // Share validation with --check-config without printing settings warnings
    // or asking SQLite for the counts shown by the interactive CLI.
    match load_offline_config(&file, DEFAULT_MODULE_ID, |_| {}) {
        Ok(_) => None,
        Err(OfflineConfigError::Read(_)) => Some("read_failed"),
        Err(OfflineConfigError::Routing(_)) => Some("invalid_routing_config"),
        Err(OfflineConfigError::Managed(_)) => Some("invalid_managed_settings"),
    }
}

fn regular_file_in(home: &Path, path: &Path) -> io::Result<Option<PathBuf>> {
    let resolved = match path.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    // Follow links only within the configured home, and never open devices or
    // pipes in a command that should work without waiting on other processes.
    if !resolved.starts_with(home.canonicalize()?) || !resolved.metadata()?.is_file() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(Some(resolved))
}

fn database_findings(
    findings: &mut Vec<Finding>,
    name: &str,
    path: &Path,
    newer_version: Option<(u32, u32)>,
    integrity_error: Option<&str>,
) -> Result<(), CheckError> {
    let file = if name == "store" {
        "store"
    } else {
        "history file"
    };
    if let Some((recorded, supported)) = newer_version {
        findings.push(finding(
            &format!("{name}.newer_than_build"),
            Severity::Error,
            &format!("AI Model Routing's {file} was upgraded by a newer build, so this build can't start on it. Install that build again, or restore AI Model Routing from Backup & Restore in Alfonso Desktop."),
            vec![
                path_evidence("path", PathCategory::Data, path)?,
                count_evidence("store_version", recorded),
                count_evidence("build_version", supported),
            ],
        ));
    }
    if let Some(code) = integrity_error {
        findings.push(finding(
            &format!("{name}.corrupt"),
            Severity::Error,
            &format!("AI Model Routing's {file} failed its integrity check. Restore AI Model Routing from Backup & Restore in Alfonso Desktop."),
            vec![code_evidence(code)],
        ));
    }
    Ok(())
}

fn finding(id: &str, severity: Severity, summary: &str, evidence: Vec<Evidence>) -> Finding {
    Finding::new(
        FindingId::new(id).expect("fixed doctor id"),
        severity,
        summary,
        evidence,
        Fix::none(false),
    )
    .expect("valid doctor finding")
}

fn path_evidence(name: &str, category: PathCategory, path: &Path) -> Result<Evidence, CheckError> {
    Evidence::new(
        name,
        EvidenceValue::Path {
            category,
            path: path.to_string_lossy().into_owned(),
        },
    )
    .map_err(|_| CheckError)
}

fn code_evidence(code: &str) -> Evidence {
    Evidence::new("code", EvidenceValue::Code(code.to_owned())).expect("fixed doctor code")
}

fn count_evidence(name: &str, count: u32) -> Evidence {
    Evidence::new(name, EvidenceValue::Count(count.into())).expect("valid version count")
}
