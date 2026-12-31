use cortexkit_role_routing::errors::SpendingChoice;

use super::{choice_attempt::Echo, choice_digest::Scope, first_wait::PaidTerms, *};
use crate::account_selection::ClassContext;
use crate::broca_credentials::{BrocaCredentials, SharedBrocaCredentials};
use crate::task_profile_refresh::{cache, ProfileSnapshot};

pub(super) struct Request<'a> {
    pub(super) echo: Echo<'a>,
    pub(super) credentials: &'a SharedBrocaCredentials,
    pub(super) generation: Option<u64>,
    pub(super) omitted: bool,
    pub(super) asked_output: Option<f64>,
}

/// A choice checks the paid terms off the writer. Inside the command it only
/// checks that the sources of those terms still prove the same quote.
pub(super) struct Check {
    choice: SpendingChoice,
    original: Key,
    params: Value,
    selection: Option<String>,
    agent: Option<String>,
    project: Option<String>,
    whole_run: bool,
    omitted: bool,
    placement_run: bool,
    asked_output: Option<f64>,
    settings: RequestSettings,
    credentials: SharedBrocaCredentials,
    credential_view: Option<BrocaCredentials>,
    catalog: striatum_store::CatalogPublication,
    profile: Option<Arc<ProfileSnapshot>>,
    transport: transport::Transport,
    owner: Option<transport::ChoiceEndpoint>,
    window: OnceLock<Option<Window>>,
    context_changed: AtomicBool,
    refresh: AtomicBool,
    replay: AtomicBool,
}

struct Window {
    from_ms: i64,
    until_ms: Option<i64>,
}

impl std::fmt::Debug for Check {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ChoiceCommit")
            .finish_non_exhaustive()
    }
}

impl Check {
    pub(super) fn capture(
        choice: &Request<'_>,
        settings: &RequestSettings,
        store: &striatum_store::SqliteRouteStateStore,
        transport: &transport::Transport,
        issuer: Option<&transport::Endpoint>,
        ask: &VerdictRequest,
    ) -> Self {
        Self {
            choice: choice.echo.choice.clone(),
            original: choice.echo.original.clone(),
            params: choice.echo.params.clone(),
            selection: choice.echo.selection.map(str::to_owned),
            agent: ask.agent_id.clone(),
            project: ask.project_id.clone(),
            whole_run: ask.est_covers.is_some(),
            omitted: choice.omitted,
            placement_run: ask.run.is_some(),
            asked_output: choice.asked_output,
            settings: settings.clone(),
            credentials: Arc::clone(choice.credentials),
            credential_view: choice
                .credentials
                .try_lock()
                .ok()
                .map(|view| view.snapshot()),
            catalog: store.catalog_publication(),
            profile: cache().try_snapshot(),
            transport: transport.clone(),
            owner: issuer
                .zip(choice.generation)
                .and_then(|(issuer, generation)| transport.choice_endpoint(issuer, generation)),
            window: OnceLock::new(),
            context_changed: AtomicBool::new(false),
            refresh: AtomicBool::new(false),
            replay: AtomicBool::new(false),
        }
    }

    fn quote(&self, proposal: &Proposal, classes: &ClassContext) -> Option<Window> {
        let captured = self.credential_view.as_ref()?;
        if !captured.same_snapshot(&classes.credentials)
            || !Arc::ptr_eq(self.settings.config(), &classes.config)
        {
            self.context_changed.store(true, Ordering::Relaxed);
            return None;
        }
        let catalog = &classes.credentials.billing_catalog;
        let (mut fact, time_windows, included) = classes.choice_pricing(
            &proposal.route.provider,
            &proposal.route.model,
            proposal.route.method.as_deref(),
            &proposal.credential_id,
        );
        if included
            && !proposal.uses_paid_credits
            && proposal
                .route
                .method
                .as_deref()
                .is_some_and(striatum_core::billing::is_api_metered_auth_method)
        {
            return None;
        }
        let tier = proposal.chosen_tier.as_deref();
        let now = crate::now_ms();
        let credit_step = proposal.credit_step.map(|_| estimate::CreditStep {
            at_ms: now,
            rates: fact.as_ref().and_then(|fact| {
                classes.credentials.paid_extra_rates(
                    fact,
                    proposal.route.method.as_deref()?,
                    tier,
                    proposal.input_tokens,
                    now,
                )
            }),
        });
        if credit_step.is_none()
            && normalized_tier(tier) == "standard"
            && fact.as_ref().is_some_and(estimate::is_explicitly_free)
        {
            return None;
        }
        if let (None, Some(tier), Some(fact)) = (credit_step, tier, &mut fact) {
            estimate::attach_mode_rates(fact, catalog, tier);
        }
        let proposal = Proposal {
            fact: fact.map(Arc::new),
            time_windows,
            credit_step,
            ..proposal.clone()
        };
        let quote = if self.whole_run {
            proposal.whole_run_quote(now)?
        } else {
            if self.profile.is_none() && self.asked_output.is_none() {
                return None;
            }
            proposal
                .step_quote_with_output(now, self.profile.as_deref(), self.asked_output, || {})
                .ok()?
        };
        let terms = PaidTerms::new(
            &proposal,
            quote,
            now,
            Scope {
                agent: self.agent.as_deref(),
                project: self.project.as_deref(),
            },
            false,
        )
        .with_placement_run(self.placement_run);
        if terms
            .choice(
                &self.original,
                &self.params,
                self.selection.as_deref(),
                self.omitted,
            )
            .as_ref()
            != Some(&self.choice)
        {
            return None;
        }
        let from_ms = i64::try_from(now).ok()?;
        let credit_boundary = (|| {
            proposal.credit_step?;
            let credentials = &classes.credentials;
            crate::fusiform_catalog::credit_billing::next_boundary(
                &credentials.credit_billing,
                &credentials.catalog_route_key(proposal.fact.as_ref()?),
                proposal.route.method.as_deref()?,
                from_ms,
            )
        })();
        Some(Window {
            from_ms,
            until_ms: proposal
                .time_windows
                .next_boundary(from_ms)
                .into_iter()
                .chain(credit_boundary)
                .min(),
        })
    }

    pub(super) fn prepare(&self, proposal: &Proposal, classes: Option<&ClassContext>) {
        self.window.get_or_init(|| self.quote(proposal, classes?));
    }

    pub(super) fn check(&self) -> bool {
        let snapshots_match = self.catalog.is_current()
            && crate::config_overrides::config_is_published(
                self.settings.path(),
                self.settings.config(),
            )
            && self.credential_view.as_ref().is_some_and(|expected| {
                self.credentials
                    .try_lock()
                    .is_ok_and(|current| current.same_snapshot(expected))
            })
            && (self.asked_output.is_some()
                || self
                    .profile
                    .as_ref()
                    .zip(cache().try_snapshot())
                    .is_some_and(|(expected, current)| Arc::ptr_eq(expected, &current)))
            && self
                .owner
                .as_ref()
                .is_some_and(|owner| self.transport.choice_endpoint_is_current(owner));
        let published = self.window.get().and_then(Option::as_ref);
        let within_window = published.is_none_or(|window| {
            i64::try_from(crate::now_ms()).is_ok_and(|now| {
                now >= window.from_ms && window.until_ms.is_none_or(|until| now < until)
            })
        });
        let refresh =
            !snapshots_match || !within_window || self.context_changed.load(Ordering::Relaxed);
        self.refresh.store(refresh, Ordering::Relaxed);
        !refresh && published.is_some()
    }

    pub(super) fn should_refresh(&self) -> bool {
        self.refresh.load(Ordering::Relaxed)
    }

    pub(super) fn mark_replay(&self) {
        self.replay.store(true, Ordering::Relaxed);
    }

    pub(super) fn did_replay(&self) -> bool {
        self.replay.load(Ordering::Relaxed)
    }

    pub(super) fn checks_run_price(&self) -> bool {
        self.whole_run
    }
}

impl Pass {
    pub(super) fn choice_commit(&self) -> Option<&Check> {
        match self.phase.as_ref() {
            Phase::Commit { choice, .. } => choice.as_deref(),
            _ => None,
        }
    }

    pub(crate) fn is_choice_commit(&self) -> bool {
        self.choice_commit().is_some()
    }

    pub(crate) fn prepare_choice_commit(&self, classes: Option<&ClassContext>) {
        if let Phase::Commit {
            proposal,
            choice: Some(choice),
            ..
        } = self.phase.as_ref()
        {
            choice.prepare(proposal, classes);
            #[cfg(test)]
            crate::account_selection::admission::run_after_roster_hook(&format!(
                "choice-commit-prepared:{}",
                choice.original.1,
            ));
        }
    }

    pub(crate) fn check_choice_commit(
        &self,
        tx: &mut crate::account_state::AccountCommand<'_>,
    ) -> Result<(), AdmissionError> {
        if let Some(choice) = self.choice_commit() {
            self.check_exclusion(tx)?;
            self.resolve_before_allocation(tx)?;
            #[cfg(test)]
            crate::account_selection::admission::run_after_roster_hook(&format!(
                "choice-commit-checking:{}",
                choice.original.1,
            ));
            let current = choice.check();
            #[cfg(test)]
            crate::account_selection::admission::run_after_roster_hook(&format!(
                "choice-commit-checked:{}",
                choice.original.1,
            ));
            if !current {
                self.note_grant_veto(&AdmissionError::Budget);
                return Err(AdmissionError::Budget);
            }
        }
        Ok(())
    }
}
