//! Inputs to the account allocator: the admission request, the per-account
//! views, conversation affinity, confirmed-exhaustion fences, per-principal
//! refusal exclusions, admission demand, the operator override and policy.
//!
//! Field names follow `docs/designs/account-selection.md` ("Proposed protocol",
//! "New-session rule", "Exhaustion is evidence", "Insula input"). Times are
//! epoch milliseconds on routing's clock unless a name says otherwise.

use serde::{Deserialize, Serialize};

/// Milliseconds since the Unix epoch.
pub type EpochMs = i64;

/// A general subscription window. The legacy names also identify header
/// evidence; other producer periods retain their own weighting horizon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GeneralWindow {
    FiveHour,
    SevenDay,
    /// A producer-reported duration outside the legacy header vocabulary.
    Reported(u32),
}

impl GeneralWindow {
    /// The window's own length, used as the weighting horizon when no future
    /// reset is known (design step 5).
    pub fn window_minutes(self) -> u32 {
        match self {
            GeneralWindow::FiveHour => 300,
            GeneralWindow::SevenDay => 10_080,
            GeneralWindow::Reported(minutes) => minutes,
        }
    }
}

/// The length a pool key uses for a monthly limit. Months differ in length and
/// a producer may state none, so [`is_month_window`] decides whether a reported
/// window is one; this value only names the period.
pub const MONTH_WINDOW_MINUTES: u32 = 30 * 24 * 60;

/// Whether a window of this kind and length covers a month: the producer calls
/// it `monthly`, or it lasts between 28 and 31 days.
pub fn is_month_window(kind: Option<&str>, minutes: Option<u32>) -> bool {
    kind == Some("monthly")
        || minutes.is_some_and(|minutes| (28 * 24 * 60..=31 * 24 * 60).contains(&minutes))
}

/// Family labels retained for exhaustion fences and allocation preferences.
/// Applicable quota windows are derived from the producer's scope ids instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelFamily {
    Fable,
    Mythos,
    Opus,
    /// Any model without one of the recognized family tokens.
    Other,
}

/// A reset time as the producer reported it. `Unparsable` and `Missing` stay
/// distinct so the explanation can say which; both behave as "no reset" for
/// weighting and both migrate rather than hold (design, short hold).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "at_ms")]
pub enum ResetTime {
    At(EpochMs),
    Unparsable,
    Missing,
}

impl ResetTime {
    /// The reset as a reading states it.
    pub fn stated(text: Option<&str>) -> Self {
        match text {
            None => Self::Missing,
            Some(text) => {
                crate::quota_extract::parse_rfc3339_ms(text).map_or(Self::Unparsable, Self::At)
            }
        }
    }

    pub fn at_ms(self) -> Option<EpochMs> {
        match self {
            ResetTime::At(at) => Some(at),
            ResetTime::Unparsable | ResetTime::Missing => None,
        }
    }
}

/// Where a window's value came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationSource {
    /// Normalized from an upstream response's `anthropic-ratelimit-unified-*`
    /// headers and submitted by a runner, directly or through the passive feed.
    Header,
    /// An authoritative usage-endpoint poll (Insula's normal reading).
    Poll,
    /// A header-derived reading carried through Insula rather than polled.
    Insula,
}

/// One general window of an account's reading.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaWindow {
    /// Normalized percent used, 0-100. For header readings this is the
    /// reference's rounded value, so a raw 0.995 reads as 100.
    pub used_percent: f64,
    /// The provider's own percent where the producer reports a different
    /// effective one (see `RateWindow::measured_percent`). Evidence about a
    /// limit reads this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_percent: Option<f64>,
    /// The original raw utilization fraction before normalization, when the
    /// value is header-derived. Only this value can confirm exhaustion; the
    /// allocator itself never confirms from a view (see `evidence`).
    pub raw_utilization: Option<f64>,
    pub resets_at: ResetTime,
    /// Zero for a named monthly window whose duration is not fixed.
    pub window_minutes: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_kind: Option<String>,
    pub source: ObservationSource,
}

impl QuotaWindow {
    pub fn measured(&self) -> f64 {
        self.measured_percent.unwrap_or(self.used_percent)
    }
}

/// One producer-published scoped window (Insula `extraRateWindows[]`). It is
/// keyed by producer scope id plus `window_minutes`, never by title.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScopedWindow {
    pub scope_id: String,
    pub window_minutes: u32,
    /// Percent used. May be non-finite when the producer sent garbage; a
    /// non-finite value is not exhaustion and never joins the weight.
    pub used_percent: f64,
    /// As in [`QuotaWindow::measured_percent`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_percent: Option<f64>,
    pub resets_at: ResetTime,
}

impl ScopedWindow {
    pub fn measured(&self) -> f64 {
        self.measured_percent.unwrap_or(self.used_percent)
    }
}

/// The entry's scoped list. A missing list and an explicitly empty list both
/// pass the scope check, but they stay distinguishable in the explanation
/// (design step 3; Port fidelity, absent scope).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "windows")]
pub enum ScopedList {
    /// The entry carries no scoped metadata at all (for example a header-only
    /// reading).
    Missing,
    /// The entry lists its scoped windows; an empty vector is an explicit `[]`.
    Listed(Vec<ScopedWindow>),
}

/// Insula's `stale` disclosure: a preserved reading served through a transient
/// failure. It is not an entry-level `errorClass` and does not by itself
/// exclude the entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StaleDisclosure {
    pub since_ms: Option<EpochMs>,
    /// Uses the `errorClass` vocabulary; may be absent.
    pub class: Option<String>,
}

/// One account's quota reading as routing holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaReading {
    /// The account's observation point: the Insula entry's `fetchedAt`, or the
    /// time of a newer accepted complete header reading (design step 6). Age,
    /// the age band and pending demand are all measured from it. `None` when
    /// the producer sent no usable timestamp.
    pub observed_at_ms: Option<EpochMs>,
    /// Entry-level `errorClass`: a degraded entry with no usable reading.
    pub error_class: Option<String>,
    pub stale: Option<StaleDisclosure>,
    pub five_hour: Option<QuotaWindow>,
    pub seven_day: Option<QuotaWindow>,
    /// Poll topology, including monthly/session windows. `None` preserves the
    /// two-window contract of older serialized header readings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub general_windows: Option<Vec<QuotaWindow>>,
    pub scoped: ScopedList,
    /// Every aggregate and named pool window of the account's whole reading,
    /// before it was narrowed to the windows one model draws on. Blocks lift
    /// from these. `None` means the reading's general windows are all there is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_windows: Option<Vec<super::pools::PoolWindowReading>>,
    /// Pools the reading names without measuring them. They give no window,
    /// percentage or reset; see `super::unmetered`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmetered_pools: Vec<super::unmetered::UnmeteredPoolReading>,
}

impl QuotaReading {
    fn window_id(window: &QuotaWindow) -> GeneralWindow {
        match (window.window_kind.as_deref(), window.window_minutes) {
            (Some("five_hour"), _) | (None, 300) => GeneralWindow::FiveHour,
            (Some("weekly"), _) | (None, 10_080) => GeneralWindow::SevenDay,
            (_, minutes) => GeneralWindow::Reported(minutes),
        }
    }

    pub fn required_windows(&self) -> Vec<GeneralWindow> {
        self.general_windows.as_ref().map_or_else(
            || vec![GeneralWindow::FiveHour, GeneralWindow::SevenDay],
            |windows| windows.iter().map(Self::window_id).collect(),
        )
    }

    pub fn window(&self, window: GeneralWindow) -> Option<&QuotaWindow> {
        if let Some(windows) = &self.general_windows {
            return windows.iter().find(|w| Self::window_id(w) == window);
        }
        match window {
            GeneralWindow::FiveHour => self.five_hour.as_ref(),
            GeneralWindow::SevenDay => self.seven_day.as_ref(),
            GeneralWindow::Reported(_) => None,
        }
    }
}

/// One vault credential record for an account. An account may have several.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialRecord {
    /// Opaque vault credential id, returned verbatim (for example
    /// `oauth:anthropic:ysample`).
    pub credential_id: String,
    /// True for the provider's default record (`oauth:anthropic`), which wins
    /// the deterministic record binding when the runner does not name one.
    pub default_record: bool,
    pub needs_reauth: bool,
}

/// Which models an account can serve.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "models")]
pub enum ModelReach {
    /// No restriction is known.
    All,
    /// Only these model ids, in the catalog's spelling.
    Only(Vec<String>),
}

impl ModelReach {
    pub fn reaches(&self, model: &str) -> bool {
        match self {
            ModelReach::All => true,
            ModelReach::Only(models) => models.iter().any(|m| m == model),
        }
    }
}

/// An account's view: stable identity joined with its credential records and
/// its quota reading. Capacity is keyed by `(refresh_adapter, account_id)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountView {
    /// Opaque vault account UUID, compared for equality only.
    pub account_id: String,
    pub routing_provider: String,
    pub refresh_adapter: String,
    pub credentials: Vec<CredentialRecord>,
    pub model_reach: ModelReach,
    /// `None` when routing holds no reading for this account.
    pub quota: Option<QuotaReading>,
}

/// Routing's advisory roster: the last successful vault listing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Roster {
    pub view_digest: String,
    pub fetched_at_ms: EpochMs,
    pub accounts: Vec<AccountView>,
}

/// A conversation's affinity row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationAffinity {
    pub pin_id: String,
    pub account_id: String,
    /// The credential binding stored with the affinity.
    pub credential_id: String,
    /// The user-selected model this affinity is bound to. Internal safety
    /// recovery keeps it; a user model switch starts a new generation.
    pub affinity_model: String,
    pub pin_generation: u64,
    /// Idle expiry.
    pub expires_at_ms: EpochMs,
    /// An active conversation lease keeps affinity alive past idle expiry.
    pub lease_active: bool,
}

/// What a fence covered on its account before fences were keyed by pool.
/// Stored rows still carry it; [`super::PoolKey::from`] gives its pool key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "value")]
pub enum FenceScope {
    /// A general window. Applies to every model family.
    General(GeneralWindow),
    /// A family's scoped window (Fable). Applies only to that family.
    Family(ModelFamily),
    /// `account_limit_exhausted` with no `limit_window`: blocks the requested
    /// family only (design, exhaustion table).
    UnknownScope(ModelFamily),
}

impl FenceScope {
    /// Whether this fence restricts work of `family`.
    pub fn applies_to(self, family: ModelFamily) -> bool {
        match self {
            FenceScope::General(_) => true,
            FenceScope::Family(f) | FenceScope::UnknownScope(f) => f == family,
        }
    }
}

/// Which confirmation source created a fence ("Exhaustion is evidence").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfirmationSource {
    /// Source 1: Broca's typed `account_limit_exhausted` for the frozen account.
    BrocaAccountLimit,
    /// Source 2 with authoritative poll-sourced exhaustion observed after the 429.
    PostRateLimitPoll,
    /// Source 2 with raw-qualified header evidence observed after the 429.
    PostRateLimitHeader,
    /// Source 3: a genuine served response whose own raw utilization is >= 1.0.
    RawHeader,
}

/// A block: confirmed exhaustion of one quota pool of one account, or of the
/// whole account. Only bound, confirmed evidence creates one (see
/// `evidence::confirm_exhaustion`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fence {
    pub account_id: String,
    /// The blocked pool; `None` when the exhaustion named no pool, which
    /// blocks the whole account.
    pub pool: Option<super::PoolKey>,
    /// For a whole-account block: the pool keys a reading must report above
    /// reserve before it lifts the block. Fixed at confirmation from the
    /// account's latest fresh reading and stored with the block.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recovery_set: Vec<super::PoolKey>,
    /// Original observation time of the confirming evidence.
    pub observed_at_ms: EpochMs,
    /// A header reset. A Retry-After-derived time is never a reset: it is kept
    /// in `retry_hint_ms` and the fence has unknown recovery.
    pub reset: ResetTime,
    pub retry_hint_ms: Option<EpochMs>,
    pub source: ConfirmationSource,
}

impl Fence {
    /// Whether this block restricts a request for `model` of `family` that
    /// draws on `request_pool`. A whole-account block restricts every model.
    pub fn applies_to(
        &self,
        model: &str,
        family: ModelFamily,
        request_pool: Option<&str>,
        model_pools: &[crate::quota_extract::ModelPool],
    ) -> bool {
        self.pool
            .as_ref()
            .is_none_or(|key| key.applies_to(model, family, request_pool, model_pools))
    }
}

/// A per-principal refusal exclusion of one credential, recorded when a
/// runner's own read was refused. It never affects other principals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrincipalExclusion {
    pub principal: String,
    pub credential_id: String,
    /// The runner's `list_scoped` view digest reported with the refusal.
    pub runner_view_digest: String,
    /// Routing's own roster digest when the refusal was recorded.
    pub roster_view_digest: String,
    pub recorded_at_ms: EpochMs,
}

/// Lifecycle state of a committed admission (design, Admission lifecycle).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionState {
    Reserved,
    Started,
    Released,
    Expired,
    Finished,
}

/// The demand a committed admission charged to its account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionDemand {
    pub account_id: String,
    pub state: AdmissionState,
    pub committed_at_ms: EpochMs,
    pub request_bytes: u64,
}

/// A reference to an account, as a caller or operator names one. Never a label.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountRef {
    AccountId(String),
    CredentialId(String),
}

/// The routing-owned operator override that applies to this request, already
/// resolved by provider (and caller, when scoped) by the caller of `decide`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorOverride {
    pub target: AccountRef,
}

/// One runner-listed credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateRef {
    pub account_id: String,
    pub credential_id: String,
}

/// The runner's own `list_scoped` view for this provider. It only narrows the
/// choice; it is never evidence of a grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerCandidates {
    pub view_digest: String,
    pub accounts: Vec<CandidateRef>,
}

impl RunnerCandidates {
    pub fn contains(&self, account_id: &str, credential_id: &str) -> bool {
        self.accounts.iter().any(|candidate| {
            candidate.account_id == account_id && candidate.credential_id == credential_id
        })
    }
}

/// Who is asking. Broca runs are frozen for their whole life, so Broca cold
/// admissions need the extra spendable floor (design step 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallerKind {
    Broca,
    Plugin,
}

/// Whether the caller supplied the conversation key or Broca fell back to
/// `broca:<run_id>`, which has no affinity across sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversationKeySource {
    Caller,
    BrocaRunFallback,
}

/// One `route.account_for` request, as the allocator sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountRequest {
    /// The transport-authenticated principal.
    pub principal: String,
    pub provider: String,
    /// The model this admission will run.
    pub model: String,
    /// The user-selected model the affinity is bound to.
    pub affinity_model: String,
    pub conversation_key: String,
    pub conversation_key_source: ConversationKeySource,
    pub caller: CallerKind,
    /// True when `model` was reached through internal safety recovery rather
    /// than requested by the caller; such work is not "direct" (step 7).
    pub via_safety_recovery: bool,
    pub initial_input_bytes: u64,
    pub initial_input_estimated: bool,
    /// `None` means the runner sent no list: no narrowing.
    pub candidates: Option<RunnerCandidates>,
    pub requested_account: Option<AccountRef>,
    /// A plugin's one-time import hint; the caller of `decide` passes it only
    /// when an import is still permitted for this conversation.
    pub preferred_existing_account: Option<AccountRef>,
    pub hold_wait_max_s: u64,
    /// The quota pool the requested model draws on, as the runner or the
    /// reading names it. `None` means no pool is supplied or known for the
    /// requested model, so every pool block in its scope applies.
    #[serde(default)]
    pub pool: Option<String>,
}

/// Maps a producer scope id plus window length to a model family.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeIdMapping {
    pub scope_id: String,
    pub window_minutes: u32,
    pub family: ModelFamily,
}

// Insula uses the upstream `limits[].scope.model.id` when available, and the
// display name otherwise. Keep the producer's spelling here for reading IDs.
pub(super) const PRODUCER_SCOPE_IDS: &[(&str, u32, ModelFamily)] =
    &[("Fable", 10_080, ModelFamily::Fable)];

/// Routing policy for account selection. `Default` carries the design's
/// initial values.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AllocatorPolicy {
    #[serde(default)]
    pub strategy: super::policy::AccountStrategy,
    #[serde(default)]
    pub fallback_first: bool,
    #[serde(default)]
    pub soft_quota_remaining_percent: Option<f64>,
    #[serde(default)]
    pub pool_floors: Vec<super::policy::PoolFloor>,
    #[serde(default = "default_paid_credits")]
    pub paid_credits: bool,
    #[serde(default = "default_max_hold_s")]
    pub max_hold_s: u64,
    pub policy_version: u32,
    /// Reserve on the general 5h window, in percentage points (live sidecar value 1).
    pub reserve_five_hour: f64,
    /// Reserve on the general 7d window, in percentage points.
    pub reserve_seven_day: f64,
    /// Whether a person set `reserve_seven_day`. Work that would otherwise
    /// stop may use up the built-in reserve, never one that a person set. Not
    /// part of the published policy.
    #[serde(skip)]
    pub weekly_reserve_set: bool,
    /// Reserve on a family's scoped window (0, as the reference outside its killswitch).
    pub reserve_scoped: f64,
    /// Points a Broca cold admission prefers to have spendable on every
    /// applicable general window. Accounts below it are used only when no
    /// account clears it.
    pub broca_floor_points: f64,
    /// Request bytes charged when the caller could not measure its prompt.
    pub estimated_request_bytes: u64,
    /// How long upstream usage figures trail consumption.
    pub reflection_lag_ms: i64,
    /// Divisor applied to a direct-Opus score on a freshly Fable-exhausted account.
    pub fable_preservation_factor: f64,
    /// A honoured `requested_account` must score within this factor of the best.
    pub requested_account_factor: f64,
    /// Principals granted `account_request` (none by default).
    pub account_request_principals: Vec<String>,
    /// Tie-break order, before account UUID byte order.
    pub account_order: Vec<String>,
    /// The vault account id behind each account key that names one person's
    /// seat in a shared workspace. An `account_order` entry naming the
    /// workspace ranks each of its seats that no entry names itself, so an
    /// order written before the workspace split keeps applying. Routing fills
    /// it from the vault listing; it is not part of the published policy.
    #[serde(skip)]
    pub account_workspaces: std::collections::BTreeMap<String, String>,
    /// When a block has no known reset and no Retry-After hint, the next
    /// admission may try the account this long after confirmation.
    #[serde(default = "default_unknown_reset_retry_ms")]
    pub unknown_reset_retry_ms: i64,
    /// Readings younger than this are in the full band.
    pub full_band_ms: i64,
    /// Readings at least this old are in the excluded band.
    pub excluded_band_ms: i64,
    /// Age factor at the end of the discounted band.
    pub discounted_floor_factor: f64,
    /// A timestamp further ahead of routing's clock than this is clock-invalid.
    pub future_skew_ms: i64,
    /// How long a persisted roster serves cold admissions through a vault outage.
    pub roster_max_age_ms: i64,
    /// Cap on a per-principal refusal exclusion.
    pub principal_exclusion_max_ms: i64,
    /// Base Retry-After for `account_quota_unknown`, before jitter.
    pub quota_unknown_retry_s: u64,
    /// Added to the earliest relevant reset for pool refusals.
    pub pool_retry_margin_s: u64,
    /// Pool refusal Retry-After when no reset is known.
    pub pool_retry_fallback_s: u64,
    pub scope_ids: Vec<ScopeIdMapping>,
    /// Pools that meter only some models (operator config
    /// `quota_model_pools`). Not part of the published policy.
    #[serde(skip)]
    pub model_pools: Vec<crate::quota_extract::ModelPool>,
}

/// Fifteen minutes, the quota overlay's own recheck horizon for a window with no
/// reported reset.
fn default_unknown_reset_retry_ms() -> i64 {
    crate::quota::NO_RESET_REPROBE_HORIZON_MS as i64
}

fn default_max_hold_s() -> u64 {
    3600
}

fn default_paid_credits() -> bool {
    true
}

impl Default for AllocatorPolicy {
    fn default() -> Self {
        Self {
            strategy: super::policy::AccountStrategy::Sticky,
            fallback_first: false,
            soft_quota_remaining_percent: None,
            pool_floors: Vec::new(),
            paid_credits: default_paid_credits(),
            max_hold_s: default_max_hold_s(),
            policy_version: 2,
            reserve_five_hour: 1.0,
            reserve_seven_day: 1.0,
            weekly_reserve_set: false,
            reserve_scoped: 0.0,
            broca_floor_points: 5.0,
            estimated_request_bytes: 32 * 1024,
            reflection_lag_ms: 60_000,
            fable_preservation_factor: 2.0,
            requested_account_factor: 2.0,
            account_request_principals: Vec::new(),
            account_order: Vec::new(),
            account_workspaces: Default::default(),
            unknown_reset_retry_ms: default_unknown_reset_retry_ms(),
            full_band_ms: 5 * 60_000,
            excluded_band_ms: 20 * 60_000,
            discounted_floor_factor: 0.25,
            future_skew_ms: 60_000,
            roster_max_age_ms: 24 * 60 * 60_000,
            principal_exclusion_max_ms: crate::fence_lifetimes::NON_QUOTA_FENCE_MAX_MS,
            quota_unknown_retry_s: 60,
            pool_retry_margin_s: 60,
            pool_retry_fallback_s: 300,
            model_pools: Vec::new(),
            scope_ids: PRODUCER_SCOPE_IDS
                .iter()
                .map(|&(scope_id, window_minutes, family)| ScopeIdMapping {
                    scope_id: scope_id.into(),
                    window_minutes,
                    family,
                })
                .collect(),
        }
    }
}

impl AllocatorPolicy {
    pub fn family_for_model(&self, model: &str) -> ModelFamily {
        [
            ("fable", ModelFamily::Fable),
            ("mythos", ModelFamily::Mythos),
            ("opus", ModelFamily::Opus),
        ]
        .into_iter()
        .find(|(token, _)| model_matches_scope(model, token))
        .map(|(_, family)| family)
        .unwrap_or(ModelFamily::Other)
    }

    /// The family a producer scope window belongs to, or `None` when routing
    /// cannot map its id.
    pub fn family_for_scope(&self, window: &ScopedWindow) -> Option<ModelFamily> {
        self.scope_ids
            .iter()
            .find(|m| m.scope_id == window.scope_id && m.window_minutes == window.window_minutes)
            .map(|m| m.family)
    }
}

/// A producer scope id applies when it occurs at model-token boundaries.
/// Multi-token ids also match, so a future `claude-fable-5` scope covers its
/// version and context-size variants without a model-to-window table.
pub fn model_matches_scope(model: &str, scope_id: &str) -> bool {
    let model = model.to_lowercase();
    let scope = scope_id.to_lowercase();
    if scope.is_empty() {
        return false;
    }
    let boundary = |c: char| matches!(c, '-' | '/' | '[');
    model.match_indices(&scope).any(|(start, _)| {
        let end = start + scope.len();
        (start == 0 || model[..start].ends_with(boundary))
            && (end == model.len() || model[end..].starts_with(boundary))
    })
}

#[cfg(test)]
mod scope_matching_tests {
    use super::model_matches_scope;

    #[test]
    fn scope_ids_match_whole_model_tokens_and_multi_token_ids() {
        for model in [
            "claude-fable-5",
            "claude-fable-5-1[1m]",
            "anthropic/claude-FABLE-5",
            "fable/5",
            "claude[fable",
        ] {
            assert!(model_matches_scope(model, "Fable"), "{model}");
        }
        for model in [
            "claude-fablex-5",
            "claude-prefable-5",
            "claude-fablex",
            "opus",
        ] {
            assert!(!model_matches_scope(model, "Fable"), "{model}");
        }
        assert!(model_matches_scope(
            "anthropic/claude-fable-5-1[1m]",
            "claude-fable-5"
        ));
        assert!(!model_matches_scope("claude-fable-50", "claude-fable-5"));
        assert!(!model_matches_scope("claude-fable-5", ""));
        assert!(!model_matches_scope("claude-fable-5", "7 Day (Fable)"));
        assert!(model_matches_scope("claude-nova-8", "Nova"));
    }
}

/// Everything routing holds that the decision reads. The caller of `decide`
/// loads it inside the selection transaction; `decide` performs no I/O.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AllocatorState {
    /// `None` at a boot with no persisted roster.
    pub roster: Option<Roster>,
    /// This conversation's affinity under this caller and affinity model, if any.
    pub affinity: Option<ConversationAffinity>,
    pub fences: Vec<Fence>,
    pub principal_exclusions: Vec<PrincipalExclusion>,
    pub admissions: Vec<AdmissionDemand>,
    pub operator_override: Option<OperatorOverride>,
    pub policy: AllocatorPolicy,
}
