use super::*;
use crate::account_writer as writer;
use striatum_core::route_state_store::CredentialRefusal;

impl World {
    pub(super) async fn claims_group(&mut self, nonce: u64) {
        self.claims_group_at_reload(nonce, false).await;
    }

    async fn claims_group_at_reload(&mut self, nonce: u64, reload: bool) {
        for mode in 0..6 {
            let originals = self
                .catalog
                .accounts
                .iter()
                .enumerate()
                .filter(|(_, row)| row.provider == fixture::SUBSCRIPTION_PROVIDER)
                .map(|(index, row)| (index, row.credential_id.clone()))
                .collect::<Vec<_>>();
            for (index, original) in &originals {
                self.catalog.accounts[*index].credential_id =
                    format!("{original}-claim-{nonce}-{mode}-{}", self.sequence);
            }
            self.publish_catalog();
            let id = format!("claimed-admission-{nonce}-{mode}-{}", self.sequence);
            self.ok(Caller::Runner,"route.account_for",json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c","conversation_key":id,"admission_id":id})).await;
            let principal = format!("reserved:{}", fixture::RUNNER_ONE);
            let (p, a) = (principal.clone(), id.clone());
            let admission = self
                .command("claim/read issued admission", move |tx| {
                    tx.admission(&p, &a)
                })
                .unwrap();
            let now = i64::try_from(self.now).unwrap();
            let refusal = CredentialRefusal {
                provider_id: admission.provider.clone(),
                credential_id: admission.credential_id.clone(),
                code: "ENTITLEMENT_ERROR".into(),
            };
            self.adapter("claim/fresh identity with due refusal", |store| {
                let age = if mode == 5 { 3_600_001 } else { 900_001 };
                writer::record_credential_entitlement_fence(store, &refusal, None, now - age)
            });
            if mode != 5 {
                let (p, c) = (admission.provider.clone(), admission.credential_id.clone());
                self.command("claim/classify evidence", move |tx| {
                    tx.classify_credential_quota(&p, &c, true)
                });
            }
            let credential = admission.credential_id.clone();
            let origins = self.command("claim/current due evidence", move |tx| {
                Ok(tx
                    .working_blocks()?
                    .unwrap()
                    .fence_rechecks(now)?
                    .into_iter()
                    .filter(|row| {
                        row.kind == "credential"
                            && row.credential_id.as_deref() == Some(&credential)
                    })
                    .collect::<Vec<_>>())
            });
            assert_eq!(origins.len(), 1);
            let owner = json!(["account_admission", principal, id]).to_string();
            let claimed = origins.clone();
            match mode {
                0 => {
                    let (p, c) = (admission.provider.clone(), admission.credential_id.clone());
                    let result = self.command("claim/credential alias", move |tx| {
                        striatum_store::AccountTx::claim_credential_probe(
                            tx.sql_for_test(),
                            &p,
                            &c,
                            now - 900_000,
                            now,
                        )
                    });
                    assert_eq!(result, striatum_store::CredentialProbeClaim::Claimed);
                }
                1 => assert!(self.command("claim/unowned origin", move |tx| {
                    striatum_store::AccountTx::claim_fence_rechecks(
                        tx.sql_for_test(),
                        &origins,
                        now,
                    )
                })),
                2 => assert!(self.command("claim/admission origin", move |tx| {
                    striatum_store::AccountTx::claim_fence_rechecks_for_admission(
                        tx.sql_for_test(),
                        &origins,
                        now,
                        None,
                    )
                })),
                3..=5 => {
                    let authorized = owner.clone();
                    assert!(self.command("claim/authorized admission", move |tx| {
                        striatum_store::AccountTx::claim_fence_rechecks_for_authorized_admission(
                            tx.sql_for_test(),
                            &origins,
                            now,
                            None,
                            &authorized,
                        )
                    }));
                }
                _ => unreachable!(),
            }
            if reload {
                self.reload();
            }
            match mode {
                1 => assert!(
                    !self.command("claim/not-due unowned origin is refused", move |tx| {
                        striatum_store::AccountTx::claim_fence_rechecks(tx.sql_for_test(), &claimed, now)
                    }),
                    "a plain claim reused its newly renewed quota clock, reload={reload}"
                ),
                2 => assert!(
                    !self.command("claim/not-due admission origin is refused", move |tx| {
                        striatum_store::AccountTx::claim_fence_rechecks_for_admission(
                            tx.sql_for_test(), &claimed, now, None,
                        )
                    }),
                    "an unowned admission claim reused its newly renewed quota clock, reload={reload}"
                ),
                3..=5 => {
                    let authorized = owner.clone();
                    assert!(
                        !self.command("claim/not-due authorized admission is refused", move |tx| {
                            striatum_store::AccountTx::claim_fence_rechecks_for_authorized_admission(
                                tx.sql_for_test(), &claimed, now, None, &authorized,
                            )
                        }),
                        "an unowned authorized claim reused its newly renewed clock, reload={reload}"
                    );
                }
                _ => {}
            }
            if mode == 3 {
                let (o, p) = (owner.clone(), admission.provider.clone());
                self.command("claim/authorized success", move |tx| {
                    tx.heal_authorized_probe(&o, &p, "model-c", now)
                });
                let o = owner.clone();
                self.command("claim/retire spent authorization", move |tx| {
                    tx.retire_probe_authorizations(&o)
                });
            }
            if mode == 2 {
                let served = admission.clone();
                self.command("claim/admission typed success", move |tx| {
                    tx.heal_admission_success(&served, None, None, None, now)
                });
            }
            if mode == 4 {
                let o = owner.clone();
                assert!(self.command("claim/admission owns a proof", move |tx| Ok(tx
                    .probe_authorization_owners()?
                    .contains(&o))));
                self.advance(60_001);
                let o = owner.clone();
                assert!(!self.command("claim/expiry spent proof", move |tx| Ok(tx
                    .probe_authorization_owners()?
                    .contains(&o))));
                self.witness("probe_expiry");
            }
            if mode == 5 {
                self.ok(
                    Caller::Runner,
                    "route.account_observe",
                    json!({
                        "kind":"run_finished", "event_id":format!("{id}/finish"), "admission_id":id
                    }),
                )
                .await;
                let key = owner.clone();
                assert!(
                    !self.command("claim/finish returned authorization", move |tx| Ok(tx
                        .probe_authorization_owners()?
                        .contains(&key)))
                );
            }
            let (p, c) = (admission.provider.clone(), admission.credential_id.clone());
            self.command("claim/clear remaining refusal", move |tx| {
                tx.clear_credential_entitlement_fence(&p, &c)
            });
            if mode < 4 {
                let (p, a) = (principal.clone(), id.clone());
                self.command("claim/release issued admission", move |tx| {
                    tx.mark_admission_released(&p, &a, now)
                });
            }
            for (index, credential) in originals {
                self.catalog.accounts[index].credential_id = credential;
            }
            self.publish_catalog();
        }
    }
}

#[tokio::test]
async fn native_claim_decisions_refuse_a_second_unowned_claim_before_its_deadline() {
    let _clock = crate::InjectedClock::set(START);
    for reload in [false, true] {
        let mut world = World::new(&format!("native-claim-outcomes-reload-{reload}")).await;
        world.claims_group_at_reload(7, reload).await;
        for name in [
            "account_tx::fence_rechecks::claim_fence_rechecks",
            "account_tx::fence_rechecks::claim_fence_rechecks_for_admission",
            "account_tx::fence_rechecks::claim_fence_rechecks_for_authorized_admission",
        ] {
            assert!(
                world
                    .trace
                    .entries()
                    .iter()
                    .filter(|entry| entry.name == name)
                    .count()
                    >= 2,
                "both outcomes must call the real native claim producer: {name}, reload={reload}"
            );
        }
        world.compare("all native claim outcomes checked");
    }
}
