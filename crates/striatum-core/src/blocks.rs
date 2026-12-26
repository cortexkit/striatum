//! Pure block decisions. Source identity is deliberately independent of scope
//! and cause: two origins with the same scope can have different retry clocks.

/// The kinds with the names under which they are stored. One list gives the
/// type and both constants, so that none of them can miss a kind.
macro_rules! kinds {
    ($count:literal: $($kind:ident = $name:literal,)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Kind {
            $($kind,)*
        }

        impl Kind {
            pub const ALL: [Self; $count] = [$(Self::$kind,)*];

            pub const fn name(self) -> &'static str {
                match self {
                    $(Self::$kind => $name,)*
                }
            }
        }

        pub const SOURCE_KINDS: [&str; $count] = [$($name,)*];
    };
}

kinds! { 14:
    Account = "account",
    Credential = "credential",
    AccountRoute = "account_route",
    NonQuotaRoute = "non_quota_route",
    TransientRoute = "transient_route",
    PoolBilling = "pool_billing",
    PoolRate = "pool_rate",
    Provider = "provider",
    Route = "route",
    Failure = "failure",
    Size = "size",
    NonQuotaSize = "non_quota_size",
    Principal = "principal",
    Observation = "observation",
}

/// The quota windows whose readings end a quota block, or hold back its test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaWindows {
    /// None: the block ends by its time, by a test request or by hand.
    None,
    /// The windows that the block itself names, or all if it names none.
    Named,
    /// Those that the block's model draws on.
    Model,
    /// All windows of the account.
    Account,
}

/// Where the health report lists a standing block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthList {
    /// The refused logins.
    Logins,
    /// The models that are blocked on every login.
    Models,
    /// The spent quota pools of an account.
    Pools,
    /// The API keys that a key pool leaves out.
    Keys,
    /// The models that are blocked on one login.
    LoginModels,
    /// Not listed: it concerns one job, one size of request or a short wait.
    None,
}

/// What a block of one kind means, in one place for everything that has to
/// treat the kinds differently.
#[derive(Clone, Copy, Debug)]
pub struct Meaning {
    pub cause: Cause,
    pub windows: QuotaWindows,
    /// Whether a person's clear of a login ends the block. A block of a whole
    /// model or provider isn't about the login, and one job's own exclusion
    /// ends with that job.
    pub cleared_with_login: bool,
    pub health: HealthList,
    /// The reason as a sentence for a person.
    pub reason: &'static str,
}

impl Kind {
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.name() == name)
    }

    pub const fn meaning(self) -> Meaning {
        match self {
            Self::Account => Meaning {
                cause: Cause::AccountLimit,
                windows: QuotaWindows::Named,
                cleared_with_login: true,
                health: HealthList::Pools,
                reason: "The account's usage limit was reached.",
            },
            Self::Credential => Meaning {
                cause: Cause::CredentialRefusal,
                windows: QuotaWindows::Account,
                cleared_with_login: true,
                health: HealthList::Logins,
                reason: "The provider refused this login.",
            },
            Self::AccountRoute => Meaning {
                cause: Cause::AccountLimit,
                windows: QuotaWindows::Model,
                cleared_with_login: true,
                health: HealthList::LoginModels,
                reason: "The account's usage limit for this model was reached.",
            },
            Self::NonQuotaRoute => Meaning {
                cause: Cause::RouteRefusal,
                windows: QuotaWindows::None,
                cleared_with_login: true,
                health: HealthList::LoginModels,
                reason: "The provider named a spending or usage limit for this model that no quota reading shows.",
            },
            Self::TransientRoute => Meaning {
                cause: Cause::Transient,
                windows: QuotaWindows::None,
                cleared_with_login: true,
                health: HealthList::LoginModels,
                reason: "Requests for this model failed on this login, so it's paused for a while.",
            },
            Self::PoolBilling => Meaning {
                cause: Cause::Billing,
                windows: QuotaWindows::None,
                cleared_with_login: true,
                health: HealthList::Keys,
                reason: "The provider refused this API key, for example because its balance is empty.",
            },
            Self::PoolRate => Meaning {
                cause: Cause::RateLimit,
                windows: QuotaWindows::None,
                cleared_with_login: true,
                health: HealthList::Keys,
                reason: "The provider's rate limit for this API key was reached.",
            },
            Self::Provider => Meaning {
                cause: Cause::ProviderWall,
                windows: QuotaWindows::Account,
                cleared_with_login: false,
                health: HealthList::Models,
                reason: "The provider refused requests for all of its models.",
            },
            Self::Route => Meaning {
                cause: Cause::RouteWall,
                windows: QuotaWindows::Model,
                cleared_with_login: false,
                health: HealthList::Models,
                reason: "The provider refused requests for this model.",
            },
            Self::Failure => Meaning {
                cause: Cause::Failure,
                windows: QuotaWindows::None,
                cleared_with_login: false,
                health: HealthList::Models,
                reason: "This model failed several times in a row.",
            },
            Self::Size => Meaning {
                cause: Cause::SizeRefusal,
                windows: QuotaWindows::Model,
                cleared_with_login: true,
                health: HealthList::None,
                reason: "The account's remaining quota was too small for a request of this size.",
            },
            Self::NonQuotaSize => Meaning {
                cause: Cause::SizeRefusal,
                windows: QuotaWindows::None,
                cleared_with_login: true,
                health: HealthList::None,
                reason: "The provider refused a request of this size, although quota readings show room.",
            },
            Self::Principal => Meaning {
                cause: Cause::PrincipalExclusion,
                windows: QuotaWindows::None,
                cleared_with_login: false,
                health: HealthList::None,
                reason: "The runner of one job couldn't use this login.",
            },
            Self::Observation => Meaning {
                cause: Cause::Transient,
                windows: QuotaWindows::None,
                cleared_with_login: true,
                health: HealthList::None,
                reason: "The provider asked this account to wait.",
            },
        }
    }
}

/// A list of kinds for an SQL `IN (...)`: those whose meaning passes `chosen`.
pub fn sql_kinds(chosen: impl Fn(Meaning) -> bool) -> String {
    Kind::ALL
        .into_iter()
        .filter(|kind| chosen(kind.meaning()))
        .map(|kind| format!("'{}'", kind.name()))
        .collect::<Vec<_>>()
        .join(",")
}

/// The provider codes for a login without paid balance: `billing_exhausted`,
/// `insufficient_quota` from older Model Runner releases, and
/// `credit_insufficient` for a balance too small for the request (OpenRouter's
/// 402).
pub const BILLING_CODES: [&str; 3] = [
    "billing_exhausted",
    "insufficient_quota",
    "credit_insufficient",
];

pub fn is_billing_code(code: &str) -> bool {
    BILLING_CODES.contains(&code)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LifetimeClass {
    Quota,
    NonQuota,
}

impl LifetimeClass {
    pub fn from_quota(quota: bool) -> Self {
        if quota {
            Self::Quota
        } else {
            Self::NonQuota
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    AccountLimit,
    CredentialRefusal,
    RouteRefusal,
    Transient,
    Billing,
    RateLimit,
    ProviderWall,
    RouteWall,
    Failure,
    SizeRefusal,
    PrincipalExclusion,
}

impl Cause {
    pub fn for_kind(kind: &str) -> Option<Self> {
        Kind::parse(kind).map(|kind| kind.meaning().cause)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope<S = String> {
    pub provider: S,
    pub account_id: Option<S>,
    pub credential_id: Option<S>,
    pub model: Option<S>,
    pub size_class: Option<i64>,
    pub principal: Option<S>,
    pub admission_id: Option<S>,
}

impl Scope {
    pub fn borrowed(&self) -> Scope<&str> {
        Scope {
            provider: &self.provider,
            account_id: self.account_id.as_deref(),
            credential_id: self.credential_id.as_deref(),
            model: self.model.as_deref(),
            size_class: self.size_class,
            principal: self.principal.as_deref(),
            admission_id: self.admission_id.as_deref(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Block {
    pub kind: String,
    pub origin_key: String,
    pub scope: Scope,
    pub cause: Cause,
    pub lifetime: LifetimeClass,
    /// For credential origins, this and lifetime are the stored classification,
    /// not a classification inferred from today's quota hold.
    pub classified: bool,
    pub evidence: String,
    pub evidence_at: i64,
    pub next_recheck_at: i64,
    pub reset_check_at: Option<i64>,
    pub last_claimed_at: Option<i64>,
    pub claim_owner: Option<String>,
    pub claim_generation: i64,
    pub cleared_models: Vec<String>,
}

/// Borrowed input lets SQL rows and loaded blocks use the same evaluator
/// without allocating a second scope for each candidate.
#[derive(Clone, Debug)]
pub struct Origin<'a> {
    pub kind: &'a str,
    pub scope: Scope<&'a str>,
    pub lifetime: LifetimeClass,
    pub cleared_models: &'a [String],
}

impl Block {
    pub fn origin(&self) -> Origin<'_> {
        Origin {
            kind: &self.kind,
            scope: self.scope.borrowed(),
            lifetime: self.lifetime,
            cleared_models: &self.cleared_models,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Target<'a> {
    pub provider: &'a str,
    pub account: &'a str,
    pub credential: &'a str,
    pub model: &'a str,
}

pub fn targets(origin: &Origin<'_>, target: Target<'_>, credential_account: Option<&str>) -> bool {
    let scope = &origin.scope;
    let named = scope
        .credential_id
        .filter(|_| {
            (origin.lifetime == LifetimeClass::Quota
                || matches!(
                    origin.kind,
                    "account_route" | "non_quota_route" | "transient_route"
                ))
                && credential_account == Some(target.account)
        })
        .unwrap_or(target.credential);
    (scope.provider.is_empty() || scope.provider == target.provider)
        && scope.account_id.is_none_or(|id| id == target.account)
        && scope.credential_id.is_none_or(|id| id == named)
        && scope.model.is_none_or(|id| id == target.model)
        && !origin
            .cleared_models
            .iter()
            .any(|model| model == target.model)
}

/// Account pool applicability comes from the request's allocator policy. The
/// callback stays lazy for non-account origins.
pub fn origin_applies(
    origin: &Origin<'_>,
    targets: impl FnOnce() -> bool,
    account_pool_applies: impl FnOnce() -> bool,
) -> bool {
    origin.scope.principal.is_none()
        && origin.scope.size_class.is_none()
        && targets()
        && (origin.kind != "account" || account_pool_applies())
}

/// Whether one origin permits entitlement eligibility. Account and route
/// pressure do not remove a credential from entitlement candidates: separate
/// allocation and route checks enforce that pressure. Admission must still
/// claim a due probe before sending.
pub fn eligible(
    origin: &Origin<'_>,
    applies: impl FnOnce() -> bool,
    due: impl FnOnce() -> bool,
) -> bool {
    matches!(
        origin.kind,
        "account"
            | "account_route"
            | "non_quota_route"
            | "transient_route"
            | "observation"
            | "route"
            | "provider"
            | "failure"
    ) || !applies()
        || due()
}

pub fn probe_eligible(applies: bool, due: impl FnOnce() -> bool) -> bool {
    applies && due()
}

pub fn due(
    lifetime: LifetimeClass,
    recovered: bool,
    recheck_at: i64,
    now: i64,
    owned: bool,
    binding_reading: impl FnOnce() -> bool,
) -> bool {
    recovered
        || ((recheck_at <= now || owned)
            && (lifetime == LifetimeClass::NonQuota || !binding_reading()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_kind_is_found_by_the_name_it_is_stored_under() {
        for (kind, name) in Kind::ALL.into_iter().zip(SOURCE_KINDS) {
            assert_eq!(kind.name(), name);
            assert_eq!(Kind::parse(name), Some(kind));
        }
        assert_eq!(Kind::parse("later_kind"), None);
    }

    #[test]
    fn sql_lists_the_chosen_kinds() {
        assert_eq!(
            sql_kinds(|meaning| meaning.health == HealthList::LoginModels),
            "'account_route','non_quota_route','transient_route'"
        );
    }
}
