use super::*;

const SUMMARY: ModelChoice<'static> = ModelChoice {
    provider: "fixture-primary",
    model: "local/family/summary",
    effort: None,
};
const NIGHTLY: ModelChoice<'static> = ModelChoice {
    provider: "fixture-primary",
    model: "local/family/nightly",
    effort: None,
};
const FALLBACK: ModelChoice<'static> = ModelChoice {
    provider: "fixture-secondary",
    model: "local/family/backup",
    effort: None,
};
const PRIMARY_SIGN_IN: &str = "fixture-primary-sign-in";
const SECONDARY_SIGN_IN: &str = "fixture-secondary-sign-in";
const REPLACEMENT_SIGN_IN: &str = "fixture-new-sign-in";

fn entry<'a>(model: ModelChoice<'a>, sign_in: &'a str) -> InventoryEntry<'a> {
    InventoryEntry {
        provider: model.provider,
        model: model.model,
        sign_in,
        supported_efforts: &[],
        context_limit: Some(12_000),
        output_limit: Some(600),
    }
}

fn request<'a>(
    inventory: &'a [InventoryEntry<'a>],
    profile: &'a ApprovedOrders<'a>,
) -> ChooseInput<'a> {
    ChooseInput {
        inventory,
        complete: true,
        chat: None,
        tried: &[],
        consumer: Consumer::Summary,
        profile,
        project: None,
    }
}

#[test]
fn opencode_retries_the_same_opaque_model_at_a_different_explicit_variant() {
    let quick = ModelChoice {
        effort: Some("quick"),
        ..SUMMARY
    };
    let thorough = ModelChoice {
        effort: Some("thorough"),
        ..SUMMARY
    };
    let inventory = [InventoryEntry {
        supported_efforts: &["quick", "thorough"],
        ..entry(SUMMARY, PRIMARY_SIGN_IN)
    }];
    let profile = ApprovedOrders {
        summary: Some(&[SummaryChoice::Model(quick), SummaryChoice::Model(thorough)]),
        ..Default::default()
    };
    let first = choose(request(&inventory, &profile)).unwrap();
    assert_eq!(
        first.identity,
        ChoiceIdentity {
            model: quick,
            sign_in: PRIMARY_SIGN_IN
        }
    );
    assert_eq!(first.source, ChoiceSource::Configured);

    let tried = [first.identity];
    let second = choose(ChooseInput {
        tried: &tried,
        ..request(&inventory, &profile)
    })
    .unwrap();
    assert_eq!(
        second.identity,
        ChoiceIdentity {
            model: thorough,
            sign_in: PRIMARY_SIGN_IN
        }
    );
    assert_eq!(second.context_limit.get(), 12_000);
    assert_eq!(second.output_limit.get(), 600);
    assert_eq!(second.source, ChoiceSource::Configured);
    assert_eq!(
        choose(ChooseInput {
            tried: &[first.identity, second.identity],
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::TriedOut)
    );
}

#[test]
fn pi_summary_uses_only_the_chats_exact_thinking_level_and_binding() {
    let chat = ChoiceIdentity {
        model: ModelChoice {
            effort: Some("medium"),
            ..SUMMARY
        },
        sign_in: PRIMARY_SIGN_IN,
    };
    let profile = ApprovedOrders::default();
    let inventory = [
        InventoryEntry {
            supported_efforts: &["medium", "high"],
            ..entry(SUMMARY, PRIMARY_SIGN_IN)
        },
        entry(FALLBACK, SECONDARY_SIGN_IN),
    ];
    let selected = choose(ChooseInput {
        chat: Some(chat),
        ..request(&inventory, &profile)
    })
    .unwrap();
    assert_eq!(selected.identity, chat);
    assert_eq!(selected.source, ChoiceSource::Chat);
    assert_eq!(
        choose(ChooseInput {
            chat: Some(chat),
            tried: &[chat],
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::TriedOut)
    );

    let different_efforts = [InventoryEntry {
        supported_efforts: &["high"],
        ..inventory[0]
    }];
    assert_eq!(
        choose(ChooseInput {
            chat: Some(chat),
            ..request(&different_efforts, &profile)
        }),
        Err(NoChoice::NotRunnable)
    );
}

#[test]
fn summary_chat_placeholder_preserves_binding_and_effort_at_its_order_position() {
    let chat = ChoiceIdentity {
        model: ModelChoice {
            effort: Some("exact"),
            ..SUMMARY
        },
        sign_in: PRIMARY_SIGN_IN,
    };
    let unsupported = ModelChoice {
        effort: Some("EXACT"),
        ..SUMMARY
    };
    let inventory = [
        InventoryEntry {
            supported_efforts: &["exact"],
            ..entry(SUMMARY, PRIMARY_SIGN_IN)
        },
        entry(FALLBACK, SECONDARY_SIGN_IN),
    ];
    let profile = ApprovedOrders {
        summary: Some(&[
            SummaryChoice::Model(unsupported),
            SummaryChoice::ChatModel,
            SummaryChoice::Model(FALLBACK),
        ]),
        ..Default::default()
    };
    let selection = choose(ChooseInput {
        chat: Some(chat),
        ..request(&inventory, &profile)
    })
    .unwrap();
    assert_eq!(selection.identity, chat);
    assert_eq!(selection.source, ChoiceSource::Configured);
    assert_eq!(
        choose(request(&inventory, &profile))
            .unwrap()
            .identity
            .model,
        FALLBACK
    );
}

#[test]
fn partial_inventory_waits_for_an_earlier_missing_choice_unless_that_identity_was_tried() {
    let inventory = [
        entry(NIGHTLY, PRIMARY_SIGN_IN),
        entry(FALLBACK, SECONDARY_SIGN_IN),
    ];
    let profile = ApprovedOrders {
        summary: Some(&[
            SummaryChoice::Model(SUMMARY),
            SummaryChoice::Model(FALLBACK),
        ]),
        ..Default::default()
    };
    assert_eq!(
        choose(ChooseInput {
            complete: false,
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::Incomplete)
    );
    assert_eq!(
        choose(request(&inventory, &profile))
            .unwrap()
            .identity
            .model,
        FALLBACK
    );

    let tried = [ChoiceIdentity {
        model: SUMMARY,
        sign_in: PRIMARY_SIGN_IN,
    }];
    let selected = choose(ChooseInput {
        complete: false,
        tried: &tried,
        ..request(&inventory, &profile)
    })
    .unwrap();
    assert_eq!(selected.identity.model, FALLBACK);
}

#[test]
fn missing_or_zero_limits_do_not_make_a_configured_choice_runnable() {
    let inventory = [
        InventoryEntry {
            context_limit: None,
            ..entry(SUMMARY, PRIMARY_SIGN_IN)
        },
        InventoryEntry {
            output_limit: Some(0),
            ..entry(NIGHTLY, PRIMARY_SIGN_IN)
        },
        entry(FALLBACK, SECONDARY_SIGN_IN),
    ];
    let order = [
        SummaryChoice::Model(SUMMARY),
        SummaryChoice::Model(NIGHTLY),
        SummaryChoice::Model(FALLBACK),
    ];
    let profile = ApprovedOrders {
        summary: Some(&order),
        ..Default::default()
    };
    assert_eq!(
        choose(request(&inventory, &profile))
            .unwrap()
            .identity
            .model,
        FALLBACK
    );

    let profile = ApprovedOrders {
        summary: Some(&order[..2]),
        ..Default::default()
    };
    let chat = ChoiceIdentity {
        model: FALLBACK,
        sign_in: SECONDARY_SIGN_IN,
    };
    assert_eq!(
        choose(ChooseInput {
            chat: Some(chat),
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::NotRunnable)
    );
}

#[test]
fn project_orders_replace_only_the_same_consumer_and_task_orders_are_complete() {
    let task_order: &[_] = &[NIGHTLY];
    let empty_order: &[_] = &[];
    let inventory = [
        entry(SUMMARY, PRIMARY_SIGN_IN),
        entry(NIGHTLY, PRIMARY_SIGN_IN),
        entry(FALLBACK, SECONDARY_SIGN_IN),
    ];
    let profile = ApprovedOrders {
        summary: Some(&[SummaryChoice::Model(SUMMARY)]),
        dream: Some(&[SUMMARY]),
        nightly_tasks: BTreeMap::from([
            ("keep", task_order),
            ("replace", task_order),
            ("disabled", empty_order),
        ]),
    };
    let project = ApprovedOrders {
        dream: Some(&[FALLBACK]),
        nightly_tasks: BTreeMap::from([("replace", empty_order)]),
        ..Default::default()
    };
    let choose_nightly = |task| {
        choose(ChooseInput {
            consumer: Consumer::Nightly { task },
            project: Some(&project),
            ..request(&inventory, &profile)
        })
        .map(|selection| selection.identity.model)
    };
    assert_eq!(choose_nightly("keep"), Ok(NIGHTLY));
    assert_eq!(choose_nightly("disabled"), Err(NoChoice::CostUnknown));
    assert_eq!(choose_nightly("replace"), Err(NoChoice::CostUnknown));
    assert_eq!(choose_nightly("other"), Ok(FALLBACK));
    assert_eq!(
        choose(ChooseInput {
            project: Some(&project),
            ..request(&inventory, &profile)
        })
        .unwrap()
        .identity
        .model,
        SUMMARY
    );

    let project = ApprovedOrders {
        summary: Some(&[]),
        dream: Some(&[]),
        ..Default::default()
    };
    let chat = ChoiceIdentity {
        model: FALLBACK,
        sign_in: SECONDARY_SIGN_IN,
    };
    assert_eq!(
        choose(ChooseInput {
            chat: Some(chat),
            project: Some(&project),
            ..request(&inventory, &profile)
        })
        .map(|selected| (selected.source, selected.identity)),
        Ok((ChoiceSource::Chat, chat))
    );
    assert_eq!(
        choose(ChooseInput {
            consumer: Consumer::Nightly { task: "other" },
            project: Some(&project),
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::CostUnknown)
    );
}

#[test]
fn exact_model_order_cannot_replace_the_chats_sign_in_even_at_a_different_effort() {
    let chat = ChoiceIdentity {
        model: ModelChoice {
            effort: Some("quick"),
            ..SUMMARY
        },
        sign_in: PRIMARY_SIGN_IN,
    };
    let thorough = ModelChoice {
        effort: Some("thorough"),
        ..SUMMARY
    };
    let inventory = [
        InventoryEntry {
            supported_efforts: &["quick", "thorough"],
            ..entry(SUMMARY, REPLACEMENT_SIGN_IN)
        },
        entry(FALLBACK, SECONDARY_SIGN_IN),
    ];
    let order = [
        SummaryChoice::Model(thorough),
        SummaryChoice::Model(FALLBACK),
    ];
    let profile = ApprovedOrders {
        summary: Some(&order),
        ..Default::default()
    };
    assert_eq!(
        choose(ChooseInput {
            complete: false,
            chat: Some(chat),
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::Incomplete)
    );
    assert_eq!(
        choose(ChooseInput {
            chat: Some(chat),
            ..request(&inventory, &profile)
        })
        .unwrap()
        .identity,
        ChoiceIdentity {
            model: FALLBACK,
            sign_in: SECONDARY_SIGN_IN
        }
    );

    let profile = ApprovedOrders::default();
    assert_eq!(
        choose(ChooseInput {
            chat: Some(chat),
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::NotRunnable)
    );
}

#[test]
fn tried_identity_for_a_previous_sign_in_does_not_exclude_a_named_choice() {
    let inventory = [InventoryEntry {
        supported_efforts: &["explicit"],
        ..entry(SUMMARY, PRIMARY_SIGN_IN)
    }];
    let profile = ApprovedOrders {
        summary: Some(&[SummaryChoice::Model(SUMMARY)]),
        ..Default::default()
    };
    let tried = [ChoiceIdentity {
        model: SUMMARY,
        sign_in: REPLACEMENT_SIGN_IN,
    }];
    let selected = choose(ChooseInput {
        tried: &tried,
        ..request(&inventory, &profile)
    })
    .unwrap();
    assert_eq!(
        selected.identity,
        ChoiceIdentity {
            model: SUMMARY,
            sign_in: PRIMARY_SIGN_IN
        }
    );
}

#[test]
fn ambiguous_inventory_is_rejected_instead_of_guessing_a_sign_in_or_row() {
    let profile = ApprovedOrders::default();
    let chat = ChoiceIdentity {
        model: FALLBACK,
        sign_in: SECONDARY_SIGN_IN,
    };
    for conflicting in [
        entry(NIGHTLY, REPLACEMENT_SIGN_IN),
        entry(SUMMARY, PRIMARY_SIGN_IN),
    ] {
        let inventory = [
            entry(FALLBACK, SECONDARY_SIGN_IN),
            entry(SUMMARY, PRIMARY_SIGN_IN),
            conflicting,
        ];
        assert_eq!(
            choose(ChooseInput {
                chat: Some(chat),
                ..request(&inventory, &profile)
            }),
            Err(NoChoice::NotRunnable)
        );
    }
}

#[test]
fn unconfigured_nightly_has_no_cost_proof_even_with_a_runnable_chat_model() {
    let inventory = [entry(SUMMARY, PRIMARY_SIGN_IN)];
    let chat = ChoiceIdentity {
        model: SUMMARY,
        sign_in: PRIMARY_SIGN_IN,
    };
    let profile = ApprovedOrders::default();
    assert_eq!(
        choose(ChooseInput {
            chat: Some(chat),
            consumer: Consumer::Nightly {
                task: "maintenance"
            },
            ..request(&inventory, &profile)
        }),
        Err(NoChoice::CostUnknown)
    );
}
