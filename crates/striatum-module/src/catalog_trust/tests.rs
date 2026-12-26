use super::*;

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/fixtures/fusiform-catalog-trust-v1/",
            $name,
            ".json"
        ))
        .as_slice()
    };
}
pub(crate) use sample;

pub(crate) const VERIFIED: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
pub(crate) const RECOVERED: &str = "598f601da6e7505aaeba4f0d3e481e32";
pub(crate) const RESTORED: &str = "78bfaccfb6b31ec414b6f5f215c09f49";
pub(crate) const UPGRADED: &str = "173606f05a72c4ea3aa76781a68c4c19";

impl CatalogTrust {
    /// Read trust from `data`, a test's own CortexKit data folder.
    pub(crate) fn in_test_folder(data: &Path) -> Arc<Self> {
        let trust = Self::in_data_folder(data);
        let folder = trust.path.as_ref().unwrap().parent().unwrap();
        std::fs::create_dir_all(folder).unwrap();
        Arc::new(trust)
    }

    /// Write the record, or remove it, and drop the reading calls may reuse.
    pub(crate) fn put(&self, bytes: Option<&[u8]>) {
        let path = self.path.as_ref().unwrap();
        if path.is_dir() {
            std::fs::remove_dir(path).unwrap();
        } else if path.exists() {
            std::fs::remove_file(path).unwrap();
        }
        if let Some(bytes) = bytes {
            std::fs::write(path, bytes).unwrap();
        }
        self.forget();
    }

    pub(crate) fn put_directory(&self) {
        self.put(None);
        std::fs::create_dir(self.path.as_ref().unwrap()).unwrap();
    }

    /// Whether the file was ever read, and whether this thread read it.
    pub(crate) fn read_here(&self) -> (bool, bool) {
        let threads = self.read_on.lock().unwrap();
        (
            !threads.is_empty(),
            threads.contains(&std::thread::current().id()),
        )
    }

    pub(crate) fn forget(&self) {
        self.known().recent = None;
    }
}

#[test]
fn every_refusal_tells_a_person_what_it_means() {
    let mut summaries = Vec::new();
    for refused in [
        Refused::Withdrawn,
        Refused::Unknown,
        Refused::Changed,
        Refused::Pending,
        Refused::Unchecked,
    ] {
        let concern = refused.concern();
        assert_eq!(concern.area, Area::ModelList, "{refused:?}");
        crate::health_report::tests::assert_for_a_person(concern.summary);
        assert!(!summaries.contains(&concern.summary), "{refused:?}");
        summaries.push(concern.summary);
    }
}

/// A verified record with the recorded format and a chosen id.
pub(crate) fn verified(id: &str, since_ms: i64) -> Vec<u8> {
    let mut record: Value = serde_json::from_slice(sample!("verified-file")).unwrap();
    record["id"] = json!(id);
    record["since_ms"] = json!(since_ms);
    serde_json::to_vec(&record).unwrap()
}

const PENDING: &str = "1b6edc0665cce82dbdc4b0525845eec9";

#[test]
fn a_pending_release_means_read_again_even_under_the_loaded_id() {
    let pending = decode(sample!("first-release-pending-file"));
    assert!(matches!(&pending, Trust::Read(record) if record.id == PENDING));
    assert_eq!(pending.permits(Some(PENDING)), CatalogUse::Refresh);
    assert!(status_differs(Some(&pending), &loaded(Some(PENDING))));
    assert!(!status_withdrawn(Some(&pending)));
    let verified = decode(sample!("verified-file"));
    assert!(!status_differs(Some(&verified), &loaded(Some(VERIFIED))));
    assert!(status_differs(Some(&verified), &loaded(None)));
}

fn decode(sample: &[u8]) -> Trust {
    Trust::decode(std::str::from_utf8(sample).unwrap())
}

fn loaded(id: Option<&str>) -> Loaded {
    Loaded(vec![id.map(str::to_owned)])
}

#[test]
fn recorded_files_read_through_the_file_reader() {
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-trust-files");
    let trust = CatalogTrust::in_test_folder(scratch.path());
    for (bytes, id, expected) in [
        (sample!("verified-file"), Some(VERIFIED), Ok(())),
        (sample!("restored-file-before"), Some(VERIFIED), Ok(())),
        (
            sample!("restored-file-before"),
            Some(RECOVERED),
            Err(Refused::Changed),
        ),
        (sample!("restored-file-after"), Some(RESTORED), Ok(())),
        (
            sample!("restored-file-after"),
            Some(VERIFIED),
            Err(Refused::Changed),
        ),
        (sample!("recovered-file"), Some(RECOVERED), Ok(())),
        (
            sample!("recovered-file"),
            Some(VERIFIED),
            Err(Refused::Changed),
        ),
        // Only a record from before any change may stand for data without an id.
        (sample!("recovered-file"), None, Err(Refused::Changed)),
        (sample!("upgraded-file"), None, Ok(())),
        (sample!("upgraded-file"), Some(UPGRADED), Ok(())),
        (
            sample!("upgraded-file"),
            Some(VERIFIED),
            Err(Refused::Changed),
        ),
        (
            sample!("withdrawn-file"),
            Some(VERIFIED),
            Err(Refused::Withdrawn),
        ),
        // Even data served under the withdrawal's own id.
        (
            sample!("withdrawn-file"),
            Some("c7c97470c44bc940714e10b66cbe3f48"),
            Err(Refused::Withdrawn),
        ),
        (
            sample!("first-release-pending-file"),
            None,
            Err(Refused::Pending),
        ),
        // Never current, not even for data served under the same id.
        (
            sample!("first-release-pending-file"),
            Some(PENDING),
            Err(Refused::Pending),
        ),
    ] {
        trust.put(Some(bytes));
        let finding = Finding::Recorded(trust.read().unwrap());
        assert_eq!(
            verdict(&finding, &loaded(id)),
            expected,
            "{id:?} {finding:?}"
        );
    }
    trust.put(Some(sample!("first-release-pending-file")));
    let pending = Finding::Recorded(trust.read().unwrap());
    assert_eq!(verdict(&pending, &Loaded::default()), Ok(()));
    trust.put(None);
    assert_eq!(trust.read(), None);
}

#[test]
fn every_loaded_part_must_belong_to_the_current_catalog() {
    let finding = Finding::Recorded(decode(sample!("verified-file")));
    let part = |id: &str| Some(id.to_owned());
    assert_eq!(
        verdict(&finding, &Loaded(vec![part(VERIFIED), part(VERIFIED)])),
        Ok(())
    );
    assert_eq!(
        verdict(&finding, &Loaded(vec![part(VERIFIED), part(RECOVERED)])),
        Err(Refused::Changed)
    );
    assert_eq!(
        verdict(&finding, &Loaded(vec![part(VERIFIED), None])),
        Err(Refused::Changed)
    );
}

#[test]
fn a_record_that_cannot_be_understood_is_unknown() {
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-trust-unknown");
    let trust = CatalogTrust::in_test_folder(scratch.path());
    let base = String::from_utf8(sample!("verified-file").to_vec()).unwrap();
    let mut large = base.clone();
    large.push_str(&" ".repeat(70 * 1024));
    for text in [
        String::new(),
        "{".into(),
        "[]".into(),
        base.replace("trust/v1", "trust/v2"),
        base.replace("\"verified\"", "\"paused\""),
        base.replace(VERIFIED, ""),
        base.replace(VERIFIED, &VERIFIED.to_uppercase()),
        base.replace("\"since_ms\"", "\"since\""),
        large,
    ] {
        trust.put(Some(text.as_bytes()));
        let finding = Finding::Recorded(trust.read().unwrap());
        assert_eq!(
            verdict(&finding, &loaded(Some(VERIFIED))),
            Err(Refused::Unknown),
            "{text:.80}"
        );
    }
    trust.put_directory();
    assert_eq!(trust.read(), Some(Trust::Unknown));
    // Members this reader doesn't know are additions, not a new format.
    trust.put(Some(
        base.replace("{\"format\"", "{\"added\":1,\"format\"")
            .as_bytes(),
    ));
    assert!(matches!(
        trust.read(),
        Some(Trust::Read(record)) if record.state == State::Verified
    ));
}

#[tokio::test(start_paused = true)]
async fn a_reading_is_reused_for_at_most_one_second() {
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-trust-reuse");
    let trust = CatalogTrust::in_test_folder(scratch.path());
    let credentials = SharedBrocaCredentials::default();
    let path = trust.path.clone().unwrap();
    let refused = |finding: &Finding| verdict(finding, &loaded(Some(VERIFIED))).is_err();
    std::fs::write(&path, sample!("verified-file")).unwrap();
    assert!(!refused(&trust.current(&credentials).await));
    std::fs::write(&path, sample!("withdrawn-file")).unwrap();
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(!refused(&trust.current(&credentials).await));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(refused(&trust.current(&credentials).await));
}

#[test]
fn confirming_a_refresh_reads_the_file_again() {
    let scratch = cortexkit_test_support::ScratchDir::new("catalog-trust-confirm");
    let trust = CatalogTrust::in_test_folder(scratch.path());
    assert_eq!(trust.confirm(None), CatalogUse::Current);
    let path = trust.path.clone().unwrap();
    std::fs::write(&path, sample!("verified-file")).unwrap();
    assert_eq!(trust.confirm(Some(VERIFIED)), CatalogUse::Current);
    std::fs::write(&path, sample!("recovered-file")).unwrap();
    assert_eq!(trust.confirm(Some(VERIFIED)), CatalogUse::Refresh);
    std::fs::write(&path, sample!("withdrawn-file")).unwrap();
    assert_eq!(trust.confirm(Some(VERIFIED)), CatalogUse::Withdrawn);
    std::fs::remove_file(&path).unwrap();
    assert_eq!(trust.confirm(None), CatalogUse::Withdrawn);
}
