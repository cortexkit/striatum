use super::*;
use crate::catalog_trust::{tests::sample, CatalogTrust};

#[tokio::test]
async fn no_estimate_reaches_the_spending_owner_while_the_catalog_is_withdrawn() {
    let (subject, runner) = setup(true, true).await;
    let harness = subject.harness();
    let owner = Provider::register(&harness, running_owner(), vec![Some(allow())]).await;
    let trust = CatalogTrust::in_test_folder(&harness.dir.join("data/cortexkit"));
    harness.credentials().lock().unwrap().catalog_trust = trust.clone();

    trust.put(Some(sample!("withdrawn-file")));
    let (ty, answer) = runner
        .call("route.account_for", &request("withdrawn"))
        .await;
    assert_eq!(ty, FrameType::Error, "{answer}");
    assert_eq!(answer["code"], "catalog_withdrawn", "{answer}");
    assert_eq!(owner.calls.lock().unwrap().len(), 0);
    no_admission(&subject, "withdrawn");

    // The same request asks the owner once the catalog may be used.
    trust.put(Some(sample!("upgraded-file")));
    let (ty, answer) = runner.call("route.account_for", &request("verified")).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert_eq!(owner.calls.lock().unwrap().len(), 1);
}
