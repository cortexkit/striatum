use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use cortexkit_role_budget::{
    spend_check_action, CatalogAnswer, LastLimits, Limits, OwnerCatalog, SpendCheck,
    SpendCheckAction, Verdict, LIMITS_KNOWN_CAPABILITY,
};
use serde_json::Value;
use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState, SqliteRouteStateStore};
use tokio::sync::watch;

fn enabled(row: &Value) -> bool {
    row["configured_enabled"].as_bool() != Some(false)
}

pub(super) fn provides_limits(row: &Value) -> bool {
    enabled(row)
        && row["capabilities"]["provides"]
            .as_array()
            .is_some_and(|provides| provides.iter().any(|name| name == LIMITS_KNOWN_CAPABILITY))
}

struct Snapshot<'a> {
    providers: BTreeSet<&'a str>,
    complete: Option<bool>,
}

impl<'a> Snapshot<'a> {
    fn new(rows: &'a Value, complete: Option<bool>) -> Self {
        let rows = rows.as_array().into_iter().flatten();
        let providers: BTreeSet<_> = rows
            .clone()
            .filter(|row| provides_limits(row))
            .filter_map(|row| row["module_id"].as_str().filter(|id| !id.is_empty()))
            .collect();
        let unsettled = complete == Some(true)
            && providers.is_empty()
            && rows.filter(|row| enabled(row)).any(|row| {
                row["capabilities"].is_null()
                    && matches!(row["state"].as_str(), Some("starting" | "restarting"))
            });
        Self {
            providers,
            complete: if unsettled { Some(false) } else { complete },
        }
    }
}

fn answer(record: &ModelSpendState) -> Option<CatalogAnswer> {
    record.catalog.map(|catalog| match catalog {
        ModelSpendCatalog::LimitsKnown => CatalogAnswer::LimitsKnown,
        ModelSpendCatalog::CompleteWithoutProvider => CatalogAnswer::CompleteWithoutProvider,
        ModelSpendCatalog::Legacy => CatalogAnswer::Legacy,
    })
}

fn can_use_none(record: &ModelSpendState) -> bool {
    record.limits == ModelSpendLimits::None
        && record.owner_module_id.is_some()
        && !record.multiple_owners
}

fn may_go_on(record: &ModelSpendState, usable_none: bool) -> bool {
    matches!(
        spend_check_action(
            SpendCheck::NoReadableVerdict,
            OwnerCatalog::IncompleteOrUnreachable {
                last: answer(record)
            },
            usable_none.then_some(&Limits::None),
        ),
        SpendCheckAction::GoOn
    )
}

#[derive(Clone, Copy)]
pub(super) struct Question {
    pub(super) generation: u64,
    pub(super) asked_at: u64,
    pub(super) declares_limits: bool,
}

/// A final tightening can wait for its checkpoint attempt, not for indefinite retries.
/// A different, newer fact may satisfy the same wait.
pub(super) struct Save {
    completed: watch::Receiver<u64>,
    event: u64,
}

impl Save {
    pub(super) async fn settled(mut self) {
        let _ = self.completed.wait_for(|done| *done >= self.event).await;
    }
}

#[derive(Default)]
#[allow(
    dead_code,
    reason = "the request path uses the learning result when it opts in"
)]
pub(super) struct Learning {
    /// The binding and owner qualify the limits value for the ordering rule,
    /// which can still reject an older `none`.
    pub(super) source: bool,
    /// An answer can become the tracked owner's first answer and advance the
    /// generation itself. Follow-up questions use this generation, not the stamp's.
    pub(super) accepted_generation: Option<u64>,
    pub(super) superseded: bool,
    pub(super) tightening: bool,
    pub(super) save: Option<Save>,
}

struct Facts {
    wanted: ModelSpendState,
    confirmed: ModelSpendState,
    generation: u64,
    order: u64,
    word: LastLimits,
    usable_none: bool,
    proceed: bool,
    event: u64,
    completed: watch::Sender<u64>,
    writing: bool,
}

impl Facts {
    fn new(confirmed: ModelSpendState) -> Self {
        let usable_none = can_use_none(&confirmed);
        let mut word = LastLimits::default();
        let restored = match confirmed.limits {
            ModelSpendLimits::Unknown => None,
            ModelSpendLimits::None => Some(Limits::None),
            ModelSpendLimits::Set => Some(Limits::Set),
        };
        if restored.is_some() {
            word.observe(0, 0, &allow_without_hold(), restored);
        }
        Self {
            wanted: confirmed.clone(),
            proceed: may_go_on(&confirmed, usable_none),
            confirmed,
            generation: 0,
            order: 0,
            word,
            usable_none,
            event: 0,
            completed: watch::Sender::new(0),
            writing: false,
        }
    }

    fn next_position(&mut self) -> u64 {
        self.order += 1;
        self.order
    }

    fn change_owner(&mut self, module: Option<&str>) {
        if self.wanted.owner_module_id.as_deref() != module {
            self.wanted.owner_module_id = module.map(str::to_owned);
            self.wanted.limits = ModelSpendLimits::Unknown;
            self.word = LastLimits::default();
            self.usable_none = false;
            self.generation += 1;
        }
    }

    fn apply_snapshot(&mut self, snapshot: Snapshot<'_>) {
        let catalog = OwnerCatalog::from_response(
            !snapshot.providers.is_empty(),
            snapshot.complete,
            answer(&self.wanted),
        );
        match catalog {
            OwnerCatalog::Definite(CatalogAnswer::LimitsKnown) => {
                self.wanted.catalog = Some(ModelSpendCatalog::LimitsKnown);
                let only = snapshot.providers.iter().next().copied();
                if snapshot.providers.len() > 1 {
                    self.wanted.multiple_owners = true;
                } else if snapshot.complete == Some(true) {
                    if self.wanted.multiple_owners && self.wanted.owner_module_id.as_deref() == only
                    {
                        // Questions may still be in flight to an excluded owner,
                        // even though the retained owner hasn't changed.
                        self.generation += 1;
                    }
                    self.change_owner(only);
                    self.wanted.multiple_owners = false;
                } else if self.wanted.owner_module_id.is_none() {
                    self.change_owner(only);
                } else if self.wanted.owner_module_id.as_deref() != only {
                    // This proves another owner is installed, not that the old one is gone.
                    self.wanted.multiple_owners = true;
                }
            }
            OwnerCatalog::Definite(CatalogAnswer::CompleteWithoutProvider) => {
                if self.wanted.owner_module_id.is_none()
                    && (self.wanted.multiple_owners
                        || self.wanted.catalog == Some(ModelSpendCatalog::LimitsKnown))
                {
                    // A question can declare limits while no owner is recorded yet.
                    self.generation += 1;
                }
                self.wanted.catalog = Some(ModelSpendCatalog::CompleteWithoutProvider);
                self.change_owner(None);
                self.wanted.multiple_owners = false;
            }
            OwnerCatalog::Definite(CatalogAnswer::Legacy) => {
                self.wanted.catalog = Some(ModelSpendCatalog::Legacy);
            }
            _ => {}
        }
    }

    fn restrict(&mut self) {
        self.usable_none &= can_use_none(&self.wanted);
        self.proceed &= may_go_on(&self.wanted, self.usable_none);
    }

    fn publish_confirmed(&mut self) {
        // Only the entire record the writer confirmed may restore permission.
        debug_assert_eq!(self.wanted, self.confirmed);
        self.usable_none = can_use_none(&self.confirmed);
        self.proceed = may_go_on(&self.confirmed, self.usable_none);
        self.completed.send_replace(self.event);
    }
}

fn allow_without_hold() -> Verdict {
    Verdict::Allow {
        hold_id: None,
        hold_expires_at_ms: None,
    }
}

type Write = dyn Fn(&ModelSpendState) -> bool + Send + Sync;

#[derive(Clone)]
pub(super) struct ModelSpend {
    facts: Arc<Mutex<Facts>>,
    write: Option<Arc<Write>>,
}

impl Default for ModelSpend {
    fn default() -> Self {
        Self::new(ModelSpendState::default(), None)
    }
}

impl ModelSpend {
    pub(super) fn try_generation(&self) -> Option<u64> {
        self.facts.try_lock().ok().map(|facts| facts.generation)
    }

    fn new(confirmed: ModelSpendState, write: Option<Arc<Write>>) -> Self {
        Self {
            facts: Arc::new(Mutex::new(Facts::new(confirmed))),
            write,
        }
    }

    #[cfg(test)]
    pub(super) fn with_checkpoint_for_test(
        confirmed: ModelSpendState,
        write: impl Fn(&ModelSpendState) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self::new(confirmed, Some(Arc::new(write)))
    }

    pub(super) fn restored(record: ModelSpendState, store: Arc<SqliteRouteStateStore>) -> Self {
        // The store records SQLite write failures for its health checks.
        Self::new(
            record,
            Some(Arc::new(move |state| {
                store.put_model_spend_state(state).is_ok()
            })),
        )
    }

    pub(super) fn observe_catalog(&self, rows: &Value, complete: Option<bool>) {
        let snapshot = Snapshot::new(rows, complete);
        let mut facts = self.facts.lock().unwrap();
        facts.apply_snapshot(snapshot);
        self.save(&mut facts);
    }

    pub(super) fn retry_save(&self) {
        self.save(&mut self.facts.lock().unwrap());
    }

    pub(super) fn generation(&self) -> u64 {
        self.facts.lock().unwrap().generation
    }

    pub(super) fn may_go_on(&self) -> bool {
        self.facts.lock().unwrap().proceed
    }

    #[cfg(test)]
    pub(super) fn question(&self, declares_limits: bool) -> Question {
        self.question_for(None, declares_limits).unwrap()
    }

    pub(super) fn question_for(
        &self,
        expected_generation: Option<u64>,
        declares_limits: bool,
    ) -> Option<Question> {
        let mut facts = self.facts.lock().unwrap();
        if expected_generation.is_some_and(|generation| generation != facts.generation) {
            return None;
        }
        Some(Question {
            generation: facts.generation,
            asked_at: facts.next_position(),
            declares_limits,
        })
    }

    pub(super) fn learn(
        &self,
        module: &str,
        question: Question,
        verdict: &Verdict,
        limits: Option<Limits>,
    ) -> Learning {
        let mut facts = self.facts.lock().unwrap();
        let superseded = question.generation != facts.generation;
        let mut result = Learning {
            superseded,
            ..Learning::default()
        };
        let says_none = matches!(verdict, Verdict::Allow { .. }) && limits == Some(Limits::None);
        let tightening_own_word =
            !says_none && facts.wanted.owner_module_id.as_deref() == Some(module);
        // A wait asserts that the owner must check spending even if its
        // catalog entry did not declare support for reporting limits.
        if (question.declares_limits || matches!(verdict, Verdict::Wait { .. }))
            && !matches!(verdict, Verdict::PlacementMismatch)
            && (!superseded || tightening_own_word)
        {
            facts.change_owner(Some(module));
            let answered_at = facts.next_position();
            // Every `set` updates the ordering, even if the stored limit state is unchanged.
            let word = if says_none { Limits::None } else { Limits::Set };
            facts
                .word
                .observe(question.asked_at, answered_at, verdict, Some(word));
            facts.wanted.limits = match facts.word.word() {
                Some(Limits::None) => ModelSpendLimits::None,
                Some(_) => ModelSpendLimits::Set,
                None => ModelSpendLimits::Unknown,
            };
            result.source = true;
            result.tightening = !says_none;
        }
        result.accepted_generation = (!superseded).then_some(facts.generation);
        // Even a readable verdict that cannot update the limit state can retry an unconfirmed save.
        result.save = self.save(&mut facts);
        result
    }

    fn save(&self, facts: &mut Facts) -> Option<Save> {
        facts.restrict();
        facts.event += 1;
        if !facts.writing {
            if self.write.is_none() {
                // In-memory users have no checkpoint to wait for.
                facts.confirmed.clone_from(&facts.wanted);
            }
            if facts.wanted == facts.confirmed {
                facts.publish_confirmed();
                return None;
            }
            facts.writing = true;
            let checkpoint = self.clone();
            crate::shutdown::spawn_blocking(move || checkpoint.write_pending());
        }
        Some(Save {
            completed: facts.completed.subscribe(),
            event: facts.event,
        })
    }

    fn write_pending(&self) {
        let write = self
            .write
            .as_ref()
            .expect("only a durable checkpoint starts a writer");
        loop {
            let (record, event) = {
                let mut facts = self.facts.lock().unwrap();
                if facts.wanted == facts.confirmed {
                    facts.writing = false;
                    facts.publish_confirmed();
                    return;
                }
                (facts.wanted.clone(), facts.event)
            };
            let written = write(&record);
            let mut facts = self.facts.lock().unwrap();
            if written {
                facts.confirmed = record;
            }
            if facts.wanted == facts.confirmed {
                facts.writing = false;
                facts.publish_confirmed();
                return;
            }
            facts.completed.send_replace(event);
            if facts.event == event {
                // Don't loop on a failed write; the next observation can retry it.
                facts.writing = false;
                return;
            }
            // A newer fact arrived during I/O. Compare it to the just-completed
            // write even if its requester no longer exists.
        }
    }
}

#[cfg(test)]
#[path = "model_spend_tests.rs"]
mod tests;
