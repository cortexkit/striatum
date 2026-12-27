//! Each input of a shared answer keeps contexts apart that differ in it.
//!
//! To see that a test needs a member of the key, run this module with
//! `STRIATUM_SHARED_ANSWERS_WITHOUT=<member>`: the case for that member fails.

use super::*;
use crate::routing_v1::request_cpu_bench as bench;

const PROVIDER: &str = "cpu-provider-0";
const MODEL: &str = "model-0";
const HOUR: i64 = 3_600_000;

struct Fixture {
    fixture: bench::RequestFixture,
    context: ClassContext,
    fact: ModelFact,
    /// The credentials and accounts that serve [`MODEL`]. All are free.
    serving: Vec<(String, String)>,
}

impl Fixture {
    fn new() -> Self {
        let fixture = bench::production_fixture();
        let context = ClassContext::load(
            fixture.store(),
            &fixture.credentials(),
            fixture.operator_config(),
            crate::ACCOUNT_QUOTA.get(),
            bench::FIXTURE_NOW as i64,
        )
        .unwrap();
        let fact = context.fact_for(PROVIDER, MODEL).unwrap().clone();
        let serving: Vec<_> = context
            .class(&fact, false)
            .rows
            .iter()
            .map(|row| (row.id.clone(), context.account_id(row).to_owned()))
            .collect();
        assert_eq!(serving.len(), 4);
        Self {
            fixture,
            context,
            fact,
            serving,
        }
    }

    /// Everything the memo keeps, asked once.
    fn ask(&self, context: &ClassContext) -> String {
        format!(
            "{:?} {:?} {:?}",
            context.admission(PROVIDER, MODEL, false),
            context.shared_mark(&self.fact, false, || context
                .refusal_mark(&self.fact, false)),
            context.account_tiers_without_quota(PROVIDER, MODEL),
        )
    }

    fn recheck(&self, credential: &str, kind: &str, at: i64) -> striatum_store::FenceRecheck {
        let now = self.context.now_ms;
        striatum_store::FenceRecheck {
            evidence: credential.into(),
            kind: kind.into(),
            origin_key: credential.into(),
            provider: PROVIDER.into(),
            account_id: None,
            credential_id: Some(credential.into()),
            console_credit_micros_at_refusal: None,
            model: (kind == "transient_route").then(|| MODEL.into()),
            size_class: None,
            principal: None,
            admission_id: None,
            evidence_at: now - HOUR,
            quota: false,
            classified: true,
            next_recheck_at: at,
            reset_check_at: None,
            last_claimed_at: None,
            claim_owner: None,
            early_billing_probe: false,
            cleared_models: Vec::new(),
        }
    }

    /// Block every serving credential until `at`.
    fn block(&self, context: &mut ClassContext, at: i64) {
        let blocked = self.serving.iter();
        context.replace_rechecks(
            blocked
                .map(|(credential, _)| self.recheck(credential, "credential", at))
                .collect(),
        );
        context.replace_refusals(self.refusals());
    }

    fn refusals(&self) -> Vec<striatum_core::route_state_store::CredentialEntitlementFence> {
        self.serving
            .iter()
            .map(
                |(credential, _)| striatum_core::route_state_store::CredentialEntitlementFence {
                    provider_id: PROVIDER.into(),
                    credential_id: credential.clone(),
                    code: "unentitled".into(),
                    listing_fingerprint: None,
                    observed_at_ms: self.context.now_ms - HOUR,
                    console_credit_micros_at_refusal: None,
                },
            )
            .collect()
    }

    fn fence(&self, account: &str) -> Fence {
        Fence {
            account_id: account.into(),
            pool: None,
            recovery_set: Vec::new(),
            observed_at_ms: self.context.now_ms,
            reset: ResetTime::Missing,
            retry_hint_ms: None,
            source: striatum_core::accounts::ConfirmationSource::BrocaAccountLimit,
        }
    }

    fn route_fence(&self, credential: &str) -> striatum_store::AccountRouteFence {
        striatum_store::AccountRouteFence {
            provider: PROVIDER.into(),
            credential_id: credential.into(),
            model: MODEL.into(),
            until_ms: self.context.now_ms + HOUR,
            decision_id: String::new(),
            recorded_at: self.context.now_ms - HOUR,
        }
    }

    /// Ask a context, change one input of an equal one and ask that. The memo
    /// must give the second its own answer.
    fn case(
        &self,
        member: &str,
        changes_the_answer: bool,
        prepare: impl FnOnce(&mut ClassContext),
        change: impl FnOnce(&mut ClassContext),
    ) {
        let mut first = self.context.clone();
        first.shared_answers = Some(Default::default());
        prepare(&mut first);
        // Asking can note who holds a probe, which a later copy would carry.
        assert!(
            Arc::ptr_eq(first.group().unwrap(), first.clone().group().unwrap()),
            "{member}: equal contexts share"
        );
        let before = self.ask(&first);
        let mut second = first.clone();
        change(&mut second);
        let mut alone = second.clone();
        alone.shared_answers = None;
        let fresh = self.ask(&alone);
        assert_eq!(
            fresh != before,
            changes_the_answer,
            "{member}: {before} became {fresh}"
        );
        assert_eq!(
            self.ask(&second),
            fresh,
            "{member}: another answer was reused"
        );
        if !["priced_per_token", "tier_accounts"].contains(&member) {
            assert_eq!(
                first
                    .group()
                    .unwrap()
                    .inputs
                    .difference(&second.answer_inputs()),
                Some(member)
            );
        }
    }
}

fn none(_: &mut ClassContext) {}

#[test]
fn every_input_keeps_different_contexts_apart() {
    let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
    let fixture = &Fixture::new();
    let now = fixture.context.now_ms;
    assert!(fixture.ask(&fixture.context).starts_with("Ok(())"));

    fixture.case("credentials", true, none, |context| {
        let mut rows = context.credentials.listed_credentials().to_vec();
        for row in &mut rows {
            row.condition = Some(cortexkit_claustrum_client::ListedCredentialCondition {
                reason: "needs_reauth".into(),
                since_ms: 1,
            });
        }
        context.credentials.apply_listing(
            &cortexkit_claustrum_client::ScopedCredentialListing {
                view: "marked".into(),
                credentials: rows,
                ..Default::default()
            },
            bench::FIXTURE_NOW,
        );
    });
    let reserved = |context: &mut ClassContext| {
        let effective =
            json!({"providers": {PROVIDER: {"accounts": {"weekly_reserve_percent": 100}}}});
        context.config =
            Arc::new(crate::config_overrides::compile_unpublished(&effective).unwrap());
    };
    fixture.case("config", true, none, reserved);
    let month_later = |context: &mut ClassContext| context.now_ms += 30 * 24 * HOUR;
    fixture.case("now_ms", true, none, month_later);
    // Readings from an hour ago are too old to use. While the module that reads
    // them runs, the accounts wait for new ones.
    let hour_later = |context: &mut ClassContext| {
        context.now_ms += HOUR;
        let (listing, _) = context.credentials.listing_version().unwrap();
        let listing = listing.to_owned();
        context.credentials.set_watch_confirmed(Some(&listing));
    };
    fixture.case("quota_module_absent", true, hour_later, |context| {
        context.quota_module_absent = true;
    });
    fixture.case(
        "account_ids",
        true,
        |context| {
            let fences = BTreeMap::from([(PROVIDER.into(), vec![fixture.fence("another")])]);
            context.replace_fences(fences);
        },
        |context| {
            for (credential, _) in &fixture.serving {
                let id = Some("another".to_owned());
                context.account_ids.insert(credential.clone(), id);
            }
        },
    );
    fixture.case("rechecks", true, none, |context| {
        let blocked = fixture.serving.iter();
        context.rechecks = blocked
            .map(|(id, _)| fixture.recheck(id, "credential", now + HOUR))
            .collect();
    });
    fixture.case("refusals", true, none, |context| {
        context.refusals = fixture.refusals();
    });
    fixture.case("fences", true, none, |context| {
        let fences = fixture.serving.iter().map(|(_, id)| fixture.fence(id));
        context.fences.insert(PROVIDER.into(), fences.collect());
    });
    fixture.case("eligibility", true, none, |context| {
        let denied = fixture.serving.iter();
        context.eligibility = denied
            .map(|(id, _)| striatum_store::AccountEligibilityFact {
                provider: PROVIDER.into(),
                credential_id: id.clone(),
                model: String::new(),
                listing_fingerprint: None,
                code: "not_authorized".into(),
                observed_at: now,
            })
            .collect();
    });
    let blocked = |context: &mut ClassContext| fixture.block(context, now + HOUR);
    fixture.case("pool_walls", true, blocked, |context| {
        let walls = fixture.serving.iter();
        context.pool_walls = walls.map(|(id, _)| (PROVIDER.into(), id.clone())).collect();
    });
    fixture.case("catalog", true, blocked, |context| {
        // Another row that documents its sign-in keeps this login to that row.
        let mut documented = fixture.fact.clone();
        documented.model_id = "documented".into();
        documented.auth_methods = Some(vec!["oauth".into()]);
        documented.login_methods_documented = true;
        Arc::make_mut(&mut context.catalog).auth = [&documented].into_iter().collect();
    });
    fixture.case("continuation_credential", true, none, |context| {
        context.continuation_credential = Some("missing".into());
    });
    fixture.case("media_route", true, none, |context| {
        context.media_route = true;
    });

    // Probes that are due, and another request that holds them.
    let due = |context: &mut ClassContext| fixture.block(context, now - 1);
    let hold = || {
        let probes = fixture.serving.iter();
        let probes = probes
            .map(|(id, _)| (PROVIDER.into(), id.clone()))
            .collect();
        probe_reservations::Selection::new(&fixture.fixture.credentials(), probes, now).0
    };
    fixture.case("probe_holds", true, due, |context| {
        for (credential, _) in &fixture.serving {
            context.note_probe_reserved(PROVIDER, credential, now + HOUR);
        }
    });
    let mut held = None;
    fixture.case("reservations", true, due, |_| held = Some(hold()));
    let owner = held.as_ref().unwrap().owner.clone();
    fixture.case("probe_owner", true, due, |context| {
        // What the first context noted on asking isn't this request's.
        context.probe_holds().clear();
        context.probe_owner = Some(owner.clone());
    });
    fixture.case("probe_scope", true, due, |context| {
        context.probe_holds().clear();
        context.probe_scope = Weak::new();
    });
    drop(held);

    // Answers don't read these today. They are kept apart all the same, so that
    // a reader added later can't be answered from another context.
    fixture.case("probe_authorizations", false, none, |context| {
        context.probe_authorizations = vec![striatum_store::ProbeAuthorization {
            owner: "other".into(),
            kind: "credential".into(),
            origin_key: fixture.serving[0].0.clone(),
            evidence: String::new(),
            evidence_at: now,
            claimed_at: now,
            claim_generation: 1,
        }];
    });
    fixture.case("size_refusals", false, none, |context| {
        context.size_refusals = vec![striatum_store::AccountSizeRefusal {
            provider: PROVIDER.into(),
            credential_id: fixture.serving[0].0.clone(),
            model: MODEL.into(),
            size_class: 20,
            expires_at: now + HOUR,
            observed_at: now,
        }];
    });
    fixture.case("route_fences", false, none, |context| {
        context.route_fences = vec![fixture.route_fence(&fixture.serving[0].0)];
    });
    // The rows of this fixture name their provider, so neither an alias nor a
    // reading without a provider changes who serves them.
    fixture.case("targets", false, none, |context| {
        let catalog = Arc::make_mut(&mut context.catalog);
        catalog.targets.insert("alias".into(), PROVIDER.into());
    });
    fixture.case("vendorless_quota", false, none, |context| {
        context
            .vendorless_quota
            .insert("source".into(), PROVIDER.into());
    });
}

/// One account waits out a passing refusal while the others are out of quota.
#[test]
fn a_passing_refusal_keeps_contexts_apart() {
    let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
    let fixture = &Fixture::new();
    let free = fixture.serving[0].0.clone();
    fixture.case(
        "transient_route_fences",
        true,
        |context| {
            let fences = fixture.serving[1..].iter();
            let fences = fences.map(|(_, id)| fixture.fence(id)).collect();
            context.replace_fences(BTreeMap::from([(PROVIDER.into(), fences)]));
            let at = context.now_ms + HOUR;
            context.replace_rechecks(vec![fixture.recheck(&free, "transient_route", at)]);
        },
        |context| context.transient_route_fences = vec![fixture.route_fence(&free)],
    );
}

#[test]
fn a_tasks_payment_and_tier_keep_answers_apart() {
    let _clock = crate::InjectedClock::set(bench::FIXTURE_NOW);
    let fixture = &Fixture::new();
    fixture.case("tier_accounts", true, none, |context| {
        let accounts = std::collections::HashMap::from([(
            striatum_core::CapacityId::from_parts(PROVIDER.to_owned(), MODEL.to_owned()),
            Vec::new(),
        )]);
        context.tier_accounts = Some(accounts);
    });
    // Only sign-ins serve this model, and a task priced per token can't use one.
    let mut context = fixture.context.clone();
    context.shared_answers = Some(Default::default());
    let ask = |context: &ClassContext, priced| {
        let mark = context.shared_mark(&fixture.fact, priced, || {
            context.refusal_mark(&fixture.fact, priced)
        });
        format!("{:?} {mark:?}", context.admission(PROVIDER, MODEL, priced))
    };
    let shared = [false, true].map(|priced| ask(&context, priced));
    context.shared_answers = None;
    let fresh = [false, true].map(|priced| ask(&context, priced));
    assert_ne!(fresh[0], fresh[1]);
    assert_eq!(shared, fresh, "priced_per_token");
}
