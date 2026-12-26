# Routing settings

Routing controls how requests select models and accounts, how many requests run at once, and how long routing history is kept. Each heading below is a setting's key path, with its full guidance; the desktop Settings page shows a shorter summary. An asterisk (`*`) in a key path stands for one named entry or list item.

## accounts

These rules apply unless you set different ones for a provider.

## accounts.floors

Minimum remaining quota for individual quota pools.

## accounts.hold_when_reset_within

Wait for an account only if its quota resets within this time. Use seconds (`s`), minutes (`m`), or hours (`h`). Omit to use the request's wait limit.

## accounts.max_hold

Longest time a request may wait for an account. Use seconds (`s`), minutes (`m`), or hours (`h`).

## accounts.order

Preferred account order, listed by account ID.

## accounts.ordered

For the ordered strategy, whether your preferred account order is tried from the first account or from the last.

## accounts.paid_credits

Allow calls to draw on the account's paid credits. When it is off, a conversation that already runs on them moves to another account at its next run, or waits until its plan has room again. A run in the middle of its work goes on to its end.

## accounts.soft_quota_remaining_percent

Prefer accounts with at least this percentage of quota remaining, from 0 to 100.

## accounts.strategy

How routing chooses which of your accounts serves each conversation.

## accounts.weekly_reserve_percent

Share of each weekly quota that new conversations leave free, from 0 to 100 percent. A conversation that already runs on the account goes on there, to keep its prompt cache. For a limit that stops running conversations as well, use `accounts.floors`. Default: `1`. Set to `0` to use all quota that the provider still reports as available. Where saved resets are used when work would stop, new work may use up the default share before it stops, but never a share that you set here, even if you set `1`.

## catalog

Settings for refreshing the model catalog.

## catalog.poll_ms

Time between model catalog refreshes, in milliseconds. Must be at least 1.

## concurrency

Limits on the number of requests running at once.

## concurrency.accounts

Limits by provider/account.

## concurrency.enforcement_enabled

Enforce the limits (the default). When set to `false`, counts are visible but requests are not blocked by these limits.

## concurrency.models

Limits by provider/model.

## concurrency.plans

Limits by provider/plan.

## concurrency.providers

Limits by provider ID.

## consecutive_terminal_failure_threshold

Number of failed sends in a row before temporarily avoiding a route. Must be at least 1.

## consumer_priorities

Scheduling priority by consumer name. The most specific dotted name wins.

## consumers

Routing preferences by consumer name.

## consumers.*.projects.*.pin

Always use this model in the project, as provider/model or provider/model:variant. Requests are refused while it can't serve. Remove the project entry for ordinary selection.

## consumers.*.runners.*

A runner module this consumer may use. A consumer's `runners` list replaces the global list, including automatically enrolled runners: omit a runner to keep this consumer's work off it, or use an empty list to allow no runner. The first listed runner that can serve the chosen route is named. A workspace or project settings file can only narrow your list for a consumer: it can't add a runner, a harness or a route that the list leaves out.

## consumers.*.runners.*.routes

Routes this runner may use, as provider, provider/model, or provider/model/variant. Omit to allow every route the runner supports.

## demand_exponent

Set how quickly the reasoning quality target rises as a request asks for more. Use a number greater than 0.

## head_agents

Names of operator-facing agents allowed to use reserved subscription quota. Case is ignored. Without this setting they are `alfonso`, `head`, `opencode`, `pi` and `claude-code`. A list here replaces those names, and an empty list means no agent.

## min_best_effort_adequacy

Minimum fit for choosing a fallback model when none meets the quality target. Use a score from 0 to 1.

## models

Override catalog values or routing rules by provider/model or provider/model/variant.

## models.*

One per-model override. Every field is optional. A field set here replaces the value from the model catalog; remove it and the catalog's value applies again.

## overqualification

How much to discourage using a stronger model than a request needs.

Cost-scaled mode (the default) multiplies a model's selection cost by a curve built into routing: the further a model's quality exceeds the request's target, the larger the multiplier, from 1 up to 20. Additive mode instead adds a penalty you tune with `threshold`, `doubling` and `base`. Settings with any of those three and no `mode` use additive mode; together with `mode: "cost_scaled"` they are refused.

## overqualification.base

Starting penalty before it grows with excess reasoning quality. In additive mode only; use 0 or more. If omitted in additive mode, uses 0.05.

## overqualification.doubling

Extra reasoning score needed to double the penalty. In additive mode only; use a number greater than 0. If omitted in additive mode, uses 10.

## overqualification.mode

Add a fixed-scale penalty (`additive`) or multiply the estimated cost (`cost_scaled`). If omitted, uses `cost_scaled`, or `additive` when `threshold`, `doubling` or `base` is set.

## overqualification.threshold

How far the model's reasoning score may exceed the target before adding a penalty. In additive mode only; use 0 or more. If omitted in additive mode, uses 40.

## paid_keys

Whether routing uses a pay-per-use key by itself only when no plan can do the job (`after_plans`), or whenever it is cheaper than a plan (`by_price`). A plan that pauses for a moment is waited for, and a plan's larger model comes before a pay-per-use key.

## panels

How many models to choose and how to rank them for each panel type.

## panels.audit

Model selection for audit panels. Omit to use the built-in audit policy.

## panels.audit.by

Rank the leading models by reasoning quality, collaboration quality, or cost.

## panels.audit.extra

Number of additional models to select, from 0 to 8 minus the leading count.

## panels.audit.extra_by

How to choose the additional models. Required when the additional count is above 0.

## panels.audit.floor

Minimum quality score for a panel seat, from 0 to 100. Omit to use the request's quality rules.

## panels.audit.top_k

Number of leading models to select, from 1 to 8.

## panels.design_review

Model selection for design review panels. Omit to use the built-in design review policy.

## panels.design_review.by

Rank the leading models by reasoning quality, collaboration quality, or cost.

## panels.design_review.extra

Number of additional models to select, from 0 to 8 minus the leading count.

## panels.design_review.extra_by

How to choose the additional models. Required when the additional count is above 0.

## panels.design_review.floor

Minimum quality score for a panel seat, from 0 to 100. Omit to use the request's quality rules.

## panels.design_review.top_k

Number of leading models to select, from 1 to 8.

## panels.diagnose

Model selection for diagnosis panels. Omit to use the built-in diagnosis policy.

## panels.diagnose.by

Rank the leading models by reasoning quality, collaboration quality, or cost.

## panels.diagnose.extra

Number of additional models to select, from 0 to 8 minus the leading count.

## panels.diagnose.extra_by

How to choose the additional models. Required when the additional count is above 0.

## panels.diagnose.floor

Minimum quality score for a panel seat, from 0 to 100. Omit to use the request's quality rules.

## panels.diagnose.top_k

Number of leading models to select, from 1 to 8.

## panels.evaluate

Model selection for evaluation panels. Omit to use the built-in evaluation policy.

## panels.evaluate.by

Rank the leading models by reasoning quality, collaboration quality, or cost.

## panels.evaluate.extra

Number of additional models to select, from 0 to 8 minus the leading count.

## panels.evaluate.extra_by

How to choose the additional models. Required when the additional count is above 0.

## panels.evaluate.floor

Minimum quality score for a panel seat, from 0 to 100. Omit to use the request's quality rules.

## panels.evaluate.top_k

Number of leading models to select, from 1 to 8.

## panels.explain

Model selection for explanation panels. Omit to use the built-in explanation policy.

## panels.explain.by

Rank the leading models by reasoning quality, collaboration quality, or cost.

## panels.explain.extra

Number of additional models to select, from 0 to 8 minus the leading count.

## panels.explain.extra_by

How to choose the additional models. Required when the additional count is above 0.

## panels.explain.floor

Minimum quality score for a panel seat, from 0 to 100. Omit to use the request's quality rules.

## panels.explain.top_k

Number of leading models to select, from 1 to 8.

## panels.lab

Model selection for lab panels. Omit to use the built-in lab policy.

## panels.lab.by

Rank the leading models by reasoning quality, collaboration quality, or cost.

## panels.lab.extra

Number of additional models to select, from 0 to 8 minus the leading count.

## panels.lab.extra_by

How to choose the additional models. Required when the additional count is above 0.

## panels.lab.floor

Minimum quality score for a panel seat, from 0 to 100. Omit to use the request's quality rules.

## panels.lab.top_k

Number of leading models to select, from 1 to 8.

## panels.spec

Model selection for specification panels. Omit to use the built-in specification policy.

## panels.spec.by

Rank the leading models by reasoning quality, collaboration quality, or cost.

## panels.spec.extra

Number of additional models to select, from 0 to 8 minus the leading count.

## panels.spec.extra_by

How to choose the additional models. Required when the additional count is above 0.

## panels.spec.floor

Minimum quality score for a panel seat, from 0 to 100. Omit to use the request's quality rules.

## panels.spec.top_k

Number of leading models to select, from 1 to 8.

## pin_origin_callers

Full caller identities whose jobs may use the quota that `providers.*.keep_free_percent` keeps free when they name their model. It doesn't matter whether a person or an agent named it. An empty list allows nobody.

## providers

Routing and account settings by provider ID.

## providers.*.accounts.metered_fallback

Allow this provider to use a pay-per-token account when its subscription accounts are unavailable, also when they only pause for a moment. Set this only per provider; there is no global setting. Default: `false`.

## providers.*.accounts.weekly_reserve_percent

This provider's weekly quota reserve, from 0 to 100 percent. Omit it to use `accounts.weekly_reserve_percent`. This is separate from the provider's `keep_free_percent` for operator-facing sessions.

## providers.*.automatic_for

Consumers that may choose this provider's models automatically although `pin_only`, or the built-in rule for pay-per-use billing and for models that cost nothing, otherwise requires a request to name them. Names include their dotted children. Every other consumer, including one installed later, still has to name the model. It never overrides `only_for`, `not_for`, `pin_only_for` or the provider's `models` list. A model's own `automatic_for` replaces this list, and a model's own `pin_only: true` is not lifted by it. An empty list lets nobody, and records that decision.

## providers.*.subscription

Whether this provider's API keys count as a flat-rate subscription (`true`) or as pay-per-use (`false`). Either value overrides each key's own cost setting in the vault, which you set in Desktop's Sign-ins & keys or with `ck auth set-charge-basis`. Omit it, the usual choice, to let each key's cost setting decide: a key whose usage a subscription includes is chosen automatically, is listed with subscription billing and skips the Spending Tracker check, and a metered key or one whose cost is unknown stays pay-per-use, which by default a request must name to use. A model's own `subscription` value takes precedence over the provider's.

## purchased_credit_for

Who may spend the API credit you bought at a provider, as a map from provider ID to a list of consumer names, for example `{"deepseek": ["magic-context.dream.lab"]}`. This is about API keys whose granted or subscription balance is used up while a balance you bought remains.

- No entry for the provider (the default): bought credit is ordinary pay-per-use money. A request may spend it by naming one of the provider's models. Tasks use it by themselves only where you allow that for the key, as for every other pay-per-use key. The Spending Tracker is asked before each run.
- An empty list (`{"deepseek": []}`): nobody spends it. A request that needs it is refused, and the refusal names this setting. If the key's plan only waits for a full limit to reset, the refusal also says when.
- A list of consumers: only they may spend it, and only when their request names one of the provider's models. The Spending Tracker then refuses at the limit instead of asking you. Everybody else is refused as with an empty list.

With an entry, routing has to know the key's balances. While Usage Limits has no reading of them, they count as bought credit: only listed consumers may use the key, and the refusal of the others names the missing reading. After a failed reading the last balances still count for up to 30 minutes, as quota windows do.

Names match exactly; dotted children are not included. Granted and subscription balances stay open to everybody. A key that a plan covers keeps its bought credit closed unless a listed consumer asks for it. When every balance is empty, the key is used up whatever this setting says. Quota windows, provider billing refusals and concurrency limits still apply. This permission belongs to this computer's accounts, so it is never taken from a fleet value. Default: empty.

## quality_at_100

The quality score that counts as difficulty 100. Use a number greater than 0. Leave it unset to follow the strongest model a request may use; every difficulty then gets harder when a stronger model arrives. A value above the strongest model has no effect. The collaboration (EQ) target always follows the strongest model.

## quota_model_pools

Additional quota pools that apply only to models with a matching name prefix.

## retention

How long to keep routing and account history, and how much scoring detail to keep.

How long the routing store keeps each history table, in whole days, and how many decisions keep full scoring detail. The retention pass rereads this block every minute. A value that is not a whole number keeps its default and one below its minimum is raised to it, each with a warning, so a bad value here never rejects the rest of the file.

## retention.account_observation_days

Days to keep reports from model runners. Minimum 1 day.

## retention.account_selection_days

Days to keep account selections after their last activity. Minimum 7 days.

## retention.model_route_decisions_days

Days to keep the summary of each routing decision. Minimum 1 day.

## retention.model_route_decisions_full_detail_days

Days to keep full scores and quota details for each routing decision. Minimum 1 day.

## retention.model_route_decisions_full_detail_sample_one_in

Keep full scoring details for one decision in this many until its summary expires. Set to 0 to keep no long-term samples.

## retention.model_route_usage_days

Days to keep usage records for individual requests. Minimum 7 days.

## runners

Explicit settings for modules that can run models, in order of preference. A module is enrolled automatically when the CortexKit service started and verified it and it declares a `routing/v1` runner slot. An explicit entry takes precedence for that module. Catalog enrollment adds no tool capabilities and does not require a Vault credential; it does not grant access to logins.

## runners.*

A runner module `routing/v1` answers with (`runners[]`). Listed in preference order: the first listed runner that can serve the answered route is named.

## runners.*.routes

Routes this runner may use, as provider, provider/model, or provider/model/variant. Omit to allow every route the runner supports.

## subscription_multipliers

Divide estimated subscription costs by these provider-specific numbers. Use numbers greater than 0; a provider's own setting takes precedence.
