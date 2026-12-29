use super::*;

const CONVERSATION: &str = "retained-pin-conversation";

fn seed_pins(rig: &Fixture, generations: &[(u64, i64)]) -> String {
    let generations = generations.to_vec();
    crate::account_writer::execute(
        rig.store(),
        striatum_store::AccountCommandKind::Repair,
        move |tx| {
            let salt = tx.salt(NOW, || "retained-pin-test-salt".into())?;
            let hash = conversation_hash(&salt, BROCA, CONVERSATION);
            for &(generation, created_at) in &generations {
                tx.insert_pin(&AccountPinRow {
                    pin_id: format!("retained-pin-{generation}"),
                    principal: BROCA.into(),
                    conversation_hash: hash.clone(),
                    provider: "anthropic".into(),
                    pin_generation: generation,
                    affinity_model: "claude-opus-5-5".into(),
                    account_id: ACCOUNT_A.into(),
                    credential_id: "oauth:anthropic".into(),
                    pin_mode: "run_frozen".into(),
                    previous_pin_id: None,
                    decision_id: "retained-pin-decision".into(),
                    created_at,
                })?;
            }
            Ok(hash)
        },
    )
    .unwrap()
}

fn assert_generation(rig: &Fixture, reply: &Value, id: &str, generation: i64) {
    assert_eq!(reply["pin"]["generation"], generation);
    let pin = reply["pin"]["id"].as_str().unwrap();
    let stored = rig
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT p.pin_generation, f.pin_generation, a.pin_generation \
                 FROM account_admission a JOIN account_pin p ON p.pin_id=a.pin_id \
                 JOIN account_affinity f ON f.pin_id=p.pin_id \
                 WHERE a.principal=?1 AND a.admission_id=?2 AND p.pin_id=?3",
                rusqlite::params![BROCA, id, pin],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .unwrap();
    assert_eq!(stored, (generation, generation, generation));
}

#[test]
fn retained_pin_sets_next_generation_without_affinity() {
    for reopen in [false, true] {
        let mut rig = fixture("retained-pin-without-affinity");
        // The orphan at generation 6 is old enough for pin retention; the
        // orphan at generation 5 is not. Neither has a current affinity.
        let hash = seed_pins(&rig, &[(6, NOW - 2), (5, NOW - 1)]);
        assert_eq!(
            crate::account_writer::prune_account_pins(rig.store(), NOW - 1, 10).unwrap(),
            1
        );
        assert!(rig
            .store()
            .account_read(|tx| tx.affinity(BROCA, &hash, "anthropic"))
            .unwrap()
            .is_none());
        if reopen {
            rig.reopen();
            crate::account_state::initialize(rig.store()).unwrap();
        }
        let reads = rig.store().trace_admission_group_reads_for_test().unwrap();
        let reply = result(rig.call(
            &rig.ctx(true, NOW),
            ACCOUNT_FOR_OP,
            BROCA,
            admit_params("after-retention", CONVERSATION, "anthropic-auth"),
        ));
        let (ordinary, _) = reads.take();
        assert!(
            ordinary.is_empty(),
            "admission read the group: {ordinary:?}"
        );
        assert_generation(&rig, &reply, "after-retention", 6);
    }
}

#[test]
fn ordinary_fork_skips_a_newer_noncurrent_pin_generation() {
    let rig = fixture("fork-past-noncurrent-pin");
    let ctx = rig.ctx(true, NOW);
    for (id, conversation, account, credential) in [
        ("parent", "pin-parent", ACCOUNT_A, "oauth:anthropic"),
        ("prior", CONVERSATION, ACCOUNT_B, "oauth:anthropic:ysample"),
    ] {
        let mut params = admit_params(id, conversation, "anthropic-auth");
        params["candidates"] = json!({"view_digest":"pin-test","accounts":[{
            "account_id": account, "credential_id": credential
        }]});
        let reply = result(rig.call(&ctx, ACCOUNT_FOR_OP, BROCA, params));
        assert_eq!(reply["account"]["account_id"], account);
        assert_generation(&rig, &reply, id, 1);
    }
    seed_pins(&rig, &[(2, NOW)]);
    let mut params = admit_params("fork", CONVERSATION, "anthropic-auth");
    params["fork_of"] = json!({"admission_id":"parent"});
    let reply = result(rig.call(&ctx, ACCOUNT_FOR_OP, BROCA, params));
    assert_eq!(reply["account"]["account_id"], ACCOUNT_A);
    assert_generation(&rig, &reply, "fork", 3);
}
