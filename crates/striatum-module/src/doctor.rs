//! Offline diagnostics confined to the runner's `XDG_DATA_HOME` and `XDG_CONFIG_HOME`.

use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use cortexkit_doctor::module::{self, CheckError, FixOutcome, FixRefusal, PreflightError};
use cortexkit_doctor::store::{NotRead, Store, READ_PRAGMAS};
use cortexkit_doctor::{
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, PathCategory, Severity,
};
use striatum_store::{history_leftovers, probe_database, probe_pair, DatabaseKind, PairProbe};

use crate::config_overrides::{load_offline_config, OfflineConfigError};
use crate::DEFAULT_MODULE_ID;

#[cfg(test)]
#[path = "doctor_tests.rs"]
mod tests;

// Routing logs to stderr, which the CortexKit daemon captures as
// run/logs/striatum.stderr.log. The manifest names that capture file so
// `ck doctor` reads routing's log lines from it.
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
    let mut not_read = Vec::new();
    for (name, kind) in [
        ("store", DatabaseKind::State),
        ("history", DatabaseKind::History),
    ] {
        let path = data.join(format!("{name}.db"));
        let probed = read(data_home, &path, |uri| {
            uri.map(|uri| probe_database(uri, READ_PRAGMAS, kind, mode == Mode::Full))
        })?;
        match probed {
            Ok(None) => {}
            Ok(Some(probe)) => database_findings(
                &mut findings,
                name,
                &path,
                probe.newer_version,
                probe.integrity_error,
            )?,
            Err(reason) => not_read.push((name, reason)),
        }
    }
    if not_read.is_empty() {
        match read_pair(data_home, &data)? {
            Ok(pair) => pair_findings(&mut findings, &data, pair)?,
            Err(reason) => not_read.push(reason),
        }
    }
    not_read_findings(&mut findings, &data, &not_read)?;
    leftover_findings(&mut findings, &data)?;
    Ok(findings)
}

/// Call `probe` with a SQLite URI that reads the database at `path` and changes
/// no file, or with `None` if there is no such file. The inner error says why
/// the database wasn't read, or why what `probe` returned doesn't count.
fn read<T>(
    data_home: &Path,
    path: &Path,
    probe: impl FnOnce(Option<&str>) -> T,
) -> Result<Result<T, NotRead>, CheckError> {
    let find = || regular_file_in(data_home, path).map_err(|_| CheckError);
    if let Some(file) = find()? {
        // The path as it is, not where a link leads: routing keeps its leases in
        // the folder of the link.
        let read = Store::new(path).read(|uri| {
            if log_stalls_a_read_only_open(&file)? {
                return Err(NotRead::LogNeedsWrite);
            }
            Ok(probe(Some(uri)))
        });
        // Without a value, the file was removed just now.
        return Ok(read.and_then(|value| value.unwrap_or(Err(NotRead::InUse))));
    }
    let value = probe(None);
    Ok(match find()? {
        Some(_) => Err(NotRead::InUse),
        None => Ok(value),
    })
}

/// Whether the database's write-ahead log would keep a read-only connection
/// busy for about ten seconds, longer than a check may take, and then make it
/// fail.
///
/// A normal open takes a log without a usable header, or with nothing after it,
/// for an empty one. A read-only one does too, but because it may not write the
/// shared memory, it then compares the salt in the log's header with the one it
/// kept. It kept zeros, so it assumes that somebody has just changed the log, and
/// starts over until it gives up. A header with a wrong checksum doesn't cause
/// this, because SQLite keeps the salt of that one.
fn log_stalls_a_read_only_open(database: &Path) -> io::Result<bool> {
    const HEADER: usize = 32;
    let mut log = database.as_os_str().to_os_string();
    log.push("-wal");
    let mut start = Vec::with_capacity(HEADER + 1);
    match File::open(PathBuf::from(log)) {
        Ok(log) => log.take(HEADER as u64 + 1).read_to_end(&mut start)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if start.len() < HEADER {
        return Ok(false);
    }
    let number = |at: usize| u32::from_be_bytes([0, 1, 2, 3].map(|byte| start[at + byte]));
    let page_size = number(8);
    let taken_for_empty = start.len() == HEADER
        || !matches!(number(0), 0x377f_0682 | 0x377f_0683)
        || !page_size.is_power_of_two()
        || !(512..=65536).contains(&page_size);
    let salt = &start[16..24];
    Ok(taken_for_empty && salt.iter().any(|&byte| byte != 0))
}

/// Look at both files while neither is in use. An error names the file that
/// couldn't be read.
fn read_pair(
    data_home: &Path,
    data: &Path,
) -> Result<Result<PairProbe, (&'static str, NotRead)>, CheckError> {
    let (store, history) = (data.join("store.db"), data.join("history.db"));
    let pair = read(data_home, &store, |store_uri| {
        read(data_home, &history, |history_uri| {
            probe_pair(&store, store_uri, history_uri, READ_PRAGMAS)
        })
    })?;
    Ok(match pair {
        Ok(pair) => pair?.map_err(|reason| ("history", reason)),
        Err(reason) => Err(("store", reason)),
    })
}

/// Say which files weren't read, and why. Finding ids are unique in an answer,
/// so files with the same id share a finding, with the first one's reason.
fn not_read_findings(
    findings: &mut Vec<Finding>,
    data: &Path,
    not_read: &[(&str, NotRead)],
) -> Result<(), CheckError> {
    let mut shared: Vec<(Finding, String, Vec<Evidence>)> = Vec::new();
    for (name, reason) in not_read {
        let told = reason.finding();
        let path = path_evidence(
            &format!("{name}_path"),
            PathCategory::Data,
            &data.join(format!("{name}.db")),
        )?;
        if let Some((.., paths)) = shared
            .iter_mut()
            .find(|(first, ..)| first.id() == told.id())
        {
            paths.push(path);
            continue;
        }
        let ours = format!("AI Model Routing's {}", described(name));
        let summary = told
            .summary()
            .replace("The store", &ours)
            .replace("the store", &ours);
        shared.push((told, summary, vec![path]));
    }
    for (told, summary, paths) in shared {
        findings.push(finding(
            told.id().as_str(),
            told.severity(),
            &summary,
            paths,
        ));
    }
    Ok(())
}

/// What the next start will say about the two files together. Skips a file
/// that already has a finding of its own.
fn pair_findings(
    findings: &mut Vec<Finding>,
    data: &Path,
    pair: PairProbe,
) -> Result<(), CheckError> {
    let (store, history) = (data.join("store.db"), data.join("history.db"));
    let reported = |findings: &[Finding], file: &str| {
        findings
            .iter()
            .any(|finding| finding.id().as_str().starts_with(file))
    };
    match pair {
        PairProbe::Fits => {}
        PairProbe::StoreRefused if !reported(findings, "store.") => findings.push(finding(
            "store.refused",
            Severity::Error,
            "AI Model Routing can't start with its store as it is. Restore AI Model Routing from Backup & Restore in Alfonso Desktop.",
            vec![path_evidence("path", PathCategory::Data, &store)?],
        )),
        PairProbe::HistoryRefused if !reported(findings, "history.") => findings.push(finding(
            "history.unreadable",
            Severity::Error,
            "AI Model Routing can't read its history file, so it can't start. Check that the file and its folder can be read.",
            vec![path_evidence("path", PathCategory::Data, &history)?],
        )),
        PairProbe::HistoryReplaced(code) if !reported(findings, "history.") => findings.push(finding(
            "history.unusable",
            Severity::Info,
            "AI Model Routing can't use its history file. It starts an empty one by itself the next time it starts. Nothing has to be done.",
            vec![
                path_evidence("path", PathCategory::Data, &history)?,
                code_evidence(code),
            ],
        )),
        _ => {}
    }
    Ok(())
}

/// What routing left behind when it couldn't use its history file. This only
/// looks at file names, so it also works while routing runs.
fn leftover_findings(findings: &mut Vec<Finding>, data: &Path) -> Result<(), CheckError> {
    let leftovers = history_leftovers(&data.join("store.db")).map_err(|_| CheckError)?;
    if leftovers.check_due {
        findings.push(finding(
            "history.check_due",
            Severity::Info,
            "AI Model Routing found damage in its history file. It works without the file and repairs this the next time it starts. Nothing has to be done.",
            vec![path_evidence(
                "path",
                PathCategory::Data,
                &data.join("history.db"),
            )?],
        ));
    }
    if let Some(copy) = leftovers.set_aside {
        findings.push(finding(
            "history.set_aside",
            Severity::Info,
            "AI Model Routing couldn't use an old history file, kept it under a new name and started an empty one. Nothing has to be done. You can delete the old file.",
            vec![path_evidence("path", PathCategory::Data, &copy)?],
        ));
    }
    Ok(())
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

/// The file's name in a sentence.
fn described(name: &str) -> &'static str {
    if name == "store" {
        "store"
    } else {
        "history file"
    }
}

fn database_findings(
    findings: &mut Vec<Finding>,
    name: &str,
    path: &Path,
    newer_version: Option<(u32, u32)>,
    integrity_error: Option<&str>,
) -> Result<(), CheckError> {
    let file = described(name);
    if let Some((recorded, supported)) = newer_version {
        findings.push(finding(
            &format!("{name}.newer_than_build"),
            Severity::Error,
            &format!("AI Model Routing's {file} was upgraded by a newer build, so this build can't start on it. Run `ck upgrade` to install the newest release."),
            vec![
                path_evidence("path", PathCategory::Data, path)?,
                count_evidence("store_version", recorded),
                count_evidence("build_version", supported),
            ],
        ));
    }
    if let Some(code) = integrity_error {
        // Routing works without the history file and replaces a damaged one, but
        // the store holds what it needs to work.
        let (severity, summary) = if name == "store" {
            (Severity::Error, "AI Model Routing's store failed its integrity check. Restore AI Model Routing from Backup & Restore in Alfonso Desktop.")
        } else {
            (Severity::Info, "AI Model Routing's history file failed its integrity check. Routing works without it and replaces it by itself. Nothing has to be done.")
        };
        findings.push(finding(
            &format!("{name}.corrupt"),
            severity,
            summary,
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
