# AI Model Routing

AI Model Routing decides which AI model and which of your accounts serve each model call that CortexKit makes. When an agent starts work, a runner opens a session or a voice feature needs a speech engine, the module making the call asks routing, and routing answers with a model, an account and its reasons. It weighs how capable each model is against what the request needs, what each option costs, how much quota your subscriptions have left, how fast models respond, and which routes have recently failed. Routing works without any setup, and its settings let you steer it.

## What it does

- **Chooses a model for each request.** A request says how much reasoning and collaboration quality it needs, plus any requirements such as context size, image support or tools. Routing keeps the models that are good enough, then prefers the one that costs least, counting subscription quota by how scarce it is. Among models that cost next to nothing it prefers the stronger, then the faster.
- **Chooses an account for each run.** When you have several logins for one provider, routing picks the account that should serve the run. Unless you choose another way (`/accounts/strategy`), it keeps a conversation on the same account until the provider actually refuses it for a limit, so the provider's prompt cache for that conversation keeps working.
- **Protects your money.** Routing spends subscription quota automatically. Pay-per-use models, billed per token through an API key or gateway, run only when a caller names them or your settings allow them to be chosen automatically. Speech engines are the one exception, described under [Security](#security).
- **Keeps quota for you.** You can reserve part of each provider's weekly quota for the sessions you talk to directly, keep a minimum of quota free in particular pools, and cap how many requests run at once.
- **Waits for a saved reset instead of stopping.** ChatGPT and Claude give an account saved resets that set a used-up limit back once. When every account that a request may use is at a limit that its provider confirmed, work normally stops until the first limit comes back. If you chose in Usage Limits that saved resets are used when work would stop, routing first lets work use up the last percent that it keeps back by itself, then asks Usage Limits to use a reset, and tells the caller to come back in a few seconds. The work goes on by itself as soon as a new reading shows that an account is open again, also in the middle of a run on its own account. If nothing has opened after a minute, or Usage Limits says no, the caller gets the usual refusal with the time when the limit comes back. Usage Limits alone decides whether and which reset is used. Routing never asks for upkeep that nobody waits for, for an account that you keep partly free yourself, or while another account or model could still do the work, and it never opens an account that would go on with bought credit.
- **Avoids failing routes.** After repeated failed sends on a route, routing avoids it for a while and then tries it again.
- **Records and explains its decisions.** Every decision is stored with the chosen route, the models it turned down and why, the quota it saw, and the outcome once the run reports back.

Modules that ask routing for models or accounts:

- **Agent Coordination** asks routing to choose models for agents, worker launches and panels (several models answering the same question), and forwards model outcomes and usage back to it.
- **Model Runner** and **Third-Party Harnesses** (the runner for OpenCode, Pi and Claude Code) ask routing which account to send each run on and report how the run went.
- **Voice and Media** asks routing to choose speech and transcription engines.

Routing reads its facts from other modules and owns none of them:

- **Model Catalog** (required for normal routing): which models exist, their prices, limits, capabilities and quality grades.
- **Credential Vault** (required for normal routing): which logins exist and which providers each one serves. Routing reads this metadata only, never a key or token.
- **Usage Limits** (optional): how much quota each account has used.
- **Spending Tracker** (optional): measured values for subscription plans, used to compare a subscription's cost with pay-per-use prices.

## How to use it

Routing is installed and run by the CortexKit service with the rest of CortexKit. It works with no settings at all: it learns models from the Model Catalog and logins from the Credential Vault, and serves requests as soon as those have loaded.

You can change routing's settings in the desktop app's Settings screen, or in the settings file (see [Settings](#settings)). After editing the file, check that the CortexKit service accepted it:

```sh
ck config status
```

If the file was rejected, the reply names the setting at fault.

Common tasks, written as settings file entries:

**Let routing choose a pay-per-use model by itself.** Models billed per token are used only when named, unless you opt them in. Set `pin_only` to `false` on the model or its provider:

```jsonc
{
  "models": {
    "example-provider/example-model": { "pin_only": false }
  }
}
```

To allow it for some callers only, name them in `automatic_for` instead. Every other caller, including one installed later, still has to name the model:

```jsonc
{
  "models": {
    "example-provider/example-model": { "automatic_for": ["example.consumer"] }
  }
}
```

**Keep a provider or model away from some callers.** Callers are identified by consumer names, which are dotted (a rule for `example` also covers `example.child`). Use `not_for` to block names, or `only_for` to allow only the names listed:

```jsonc
{
  "providers": {
    "example-provider": { "not_for": ["example.consumer"] }
  }
}
```

**Prefer one model for a caller, everywhere or in one project:**

```jsonc
{
  "consumers": {
    "example.consumer": {
      "pin": { "model": "example-provider/example-model" },
      "projects": {
        "example-project-id": { "pin": "example-provider/other-model" }
      }
    }
  }
}
```

**Choose which runner a project uses.** A workspace or project may change runner placement, service speed and token limits (see `/model_limits`). Put them in `.cortexkit/striatum.jsonc` at the workspace or project root. A project file, but not a workspace file, can also limit providers for delegated work with `/delegated_providers`. The runner must either be listed in your own settings or be enrolled automatically from the CortexKit service's list of modules. If your own settings have a runner list for the task, the file can only narrow it: it can't add a runner, a runner's named mode (`harness`), or a provider that your list leaves out. A workspace file counts only when the workspace's folder is approved in Agents and Projects (`ck workspaces root` approves it after you confirm); an unapproved workspace's file is ignored:

```jsonc
{
  "consumers": {
    "example.consumer": {
      "runners": [{ "module": "example-runner" }]
    }
  }
}
```

**Reserve quota for your own sessions.** Keep 20% of a provider's weekly quota free for the agent sessions you talk to, so background workers whose model routing picks can't use it up:

```jsonc
{
  "providers": {
    "example-provider": { "keep_free_percent": 20 }
  }
}
```

**Stop drawing on credit balances.** When every subscription account for a provider has used up its quota, routing may let new work draw on credits held on those accounts. Turn that off with `"accounts": { "paid_credits": false }`, for all providers or under one provider's `accounts`. That also ends the use of credits by conversations that already run: at its next run such a conversation moves to an account with room, or it waits for the plan's reset. A run in the middle of its work goes on to its end, and a short side question that branches off it stays on the same account.

**Cap parallel requests.** Set limits under `concurrency`. To count requests against the limits without blocking any, set `concurrency.enforcement_enabled` to `false`.

**See what routing is doing.** Run `ck health striatum` to see whether routing is healthy, and why if not.

## Features

- Demand-based model choice: a request's reasoning and collaboration levels (0 to 100) are compared against the strongest model available, and routing chooses among models that meet that target.
- A fixed model list per caller, as an alternative to demand-based choice (`mode: "ladder"`).
- Model pins per caller and per project, with optional reasoning variants.
- Panels: several models chosen for one question, ranked by reasoning quality, collaboration quality or cost, with extra seats drawn at random if you want them.
- Subscription-aware pricing: a subscription route is priced by the list cost of a typical task on that model, divided by the plan's measured value and multiplied by how scarce the quota is. Quota that would otherwise expire unused is cheap; quota close to a limit is expensive.
- Account selection with four strategies (`sticky`, `round_robin`, `hybrid`, `ordered`), per-provider overrides, quota floors, spending limits and same-account waits.
- Same-account waits: when a conversation's account is blocked and its quota resets soon, routing can ask the runner to wait instead of moving the conversation, if the wait is shorter than both the runner's prompt-cache lifetime and your limit.
- Reserved quota for the sessions you talk to (`keep_free_percent`).
- Concurrency caps by provider, plan, model and account.
- Service speeds (`standard`, `fast`, `ultrafast`) where a plan and runner support them, falling back to slower speeds, never faster.
- Failure backoff: after three failed sends in a row on a route (by default), routing avoids it for ten minutes, doubling up to one hour. Local network errors, failures before sending and content-policy refusals don't count.
- Observed speed: once routing has enough recent usage reports for a model, their measured speed replaces the catalog's figure.
- Decision history with explanations, kept for 30 days by default.

The features are the same on macOS, Linux and Windows. Only file locations differ:

- **macOS and Linux:** the settings file is `~/.config/cortexkit/striatum.jsonc` (or `$XDG_CONFIG_HOME/cortexkit/striatum.jsonc`). The store files are in `~/.local/share/cortexkit/striatum/` (or `$XDG_DATA_HOME/cortexkit/striatum/`).
- **Windows:** the settings file is `%APPDATA%\cortexkit\striatum.jsonc`. The store files are in `%LOCALAPPDATA%\cortexkit\striatum\` (or `%USERPROFILE%\AppData\Local\cortexkit\striatum\` when `LOCALAPPDATA` isn't set), so they stay on this computer rather than roaming with your profile. If `XDG_CONFIG_HOME` or `XDG_DATA_HOME` is set, it is used instead, as on the other platforms.

## Security

**What it can reach.** Routing makes no network connections of its own and never calls an AI provider; the runners send the requests. It talks only to other CortexKit modules, through the CortexKit service, and it reads only its own settings and store files.

**Credentials.** Routing reads the Credential Vault's list of logins it is allowed to see: login IDs, assigned provider IDs, model vendors, the sign-in method, and plan and display labels. A login with no assigned provider offers no models, even if it names a model vendor. Routing never asks the vault for a key or token, so a secret never passes through routing.

**Spending.** Routing chooses on its own only routes paid for by a subscription. Specifically:

- Subscription quota is used automatically.
- Routing can use bought credit on a subscription when every usable account for that provider has used up its quota or reached your reserve. If an account with quota is only paused briefly, the run waits for it. At the next run, routing prefers an account with quota again. When routing chooses bought credit, it asks Spending Tracker first and counts the use at the provider's price for it. A provider can also switch to extras by itself in the middle of an answer; such use counts only after the runner reports it. To stop routing from choosing bought credit for new work, set `/accounts/paid_credits` to `false`.
- Pay-per-use billing (an API key or a gateway billed per token) is used only when a caller names the model, or when you allow it: `pin_only: false` or `subscription: true` on the provider or model, `automatic_for` naming the caller on the provider or model, or `providers.<id>.accounts.metered_fallback` set to `true` for that provider. Speech engines are an exception; see the known limits below. Set per-sign-in spending limits on the Spending page.
- A model that costs nothing is used only when a caller names it, or when you allow it with `pin_only: false` or `automatic_for`, because some free models train on the texts they get. That means a model that needs no login, or one whose published input and output prices are both zero. If a plan covers the login, a zero counts only when the same provider states a price for another model: some plans list every model at zero because the fee includes the usage.

**When a paid key runs out.** If the provider refuses a request because the key's balance is empty, and nothing of the answer has arrived yet, a compatible runner asks routing for another key. Routing offers only another of your own pay-per-use keys for the same provider and model, and only after Spending Tracker allows it for the same project and Alfonso. A key that ran out isn't used again in that job, even if you top it up meanwhile. When no other key is left, the job stops and names the reason.

**When a key reaches its own spending limit.** For a new request, routing asks Spending Tracker about your next allowed key for the same provider and model. It never goes past a limit for all work, a project or an Alfonso. If no other key may be used, you get the approval card or the refusal of the limit, as you set it. Once your runner supports first-step pricing, you are asked only once about the message at the limit, with the price of its first step.

**When Spending Tracker can't answer.** If you have a spending limit, a request to a paid key needs an answer from Spending Tracker. While Spending Tracker restarts or updates, a compatible runner waits and repeats the request; nothing is sent to the provider in the meantime. With an older runner, such a request goes to the provider without a check in that time. If Spending Tracker is still adding up earlier charges, the wait is at most 30 seconds, and the request keeps its key and price. Without a spending limit, requests go on without waiting.

**When a spending check no longer matches.** With a compatible runner and Spending Tracker, a retry stops if the earlier approval does not cover the current key, project or cost. Routing leaves the earlier reservation alone because the original work may still need it. Start a new request to check the current cost.

**What it stores.** Routing keeps two SQLite files in its data folder (see [Features](#features) for the folder on each platform):

- `store.db`, the live state: routing decisions with their explanations, which account serves each conversation, usage records (token counts, timings and cost estimates), reports from runners, the latest quota readings, the login metadata described above, and model facts including any scores you set.
- `history.db`, the history of account limits: refusals and limit evidence for each account, waits, and a log of quota readings kept for three days.

Routing can start with an empty `history.db` if the file is missing, damaged, or doesn't belong to `store.db` (after a restore, for example). It sets an unusable file aside as `history.db.set-aside-<time>` and keeps only the newest copy. Keep that copy. If startup stopped after the rename, it may be the only history file left.

If `ck doctor` says routing will check the history file at the next start, that does not mean the file is damaged.

Retention settings decide how long most records stay (see `/retention`). When your computer's clock has moved by more than a day, routing deletes nothing until the clock has been steady for an hour, so a wrong date doesn't cost you the history. The files aren't encrypted; anyone who can read your user account's files can read them.

**Who can change what.** A workspace or project settings file can change a consumer's runners and service speeds, and the token limits of providers and models. Only the project file can forbid providers for delegated work, with `/delegated_providers`; the list doesn't change which models a person can choose for a chat. If a project's file sets a field it can't change, the CortexKit service leaves that field out and uses the rest; a workspace's file with such a field is refused as a whole. What you allow for a task in `/consumers/runners/routes` in your own settings holds in every project: a workspace or project file can only narrow it, and when it leaves nothing of it, the task is refused with a message that names the file. A request can't pick a project for itself: routing uses the project the CortexKit service attaches to the caller. Only you can preview decisions and lift a block on a login or a model, on this computer or on a paired device. An agent's session can't. A recorded decision is shown only to the module that asked for it and to you. An agent you talk to can read routing's list of current problems, which names logins by their ID. Any module can ask how full an account is if it knows the account's ID, and so can you; an agent's session can't. The description of routing that everybody can read names no account. Only the callers listed in `/pin_origin_callers` can let a job that names its model use the quota you keep free for your own sessions.

**Approvals.** Routing asks for no approvals. It runs nothing and sends nothing to providers; it only answers which model and account to use.

**Known limits.**

- The pay-per-use rule above covers language models. Remote speech and transcription engines for Voice and Media are chosen automatically even when they are billed per use, because they have no subscription alternative; a provider's `pin_only` doesn't stop them. To keep one out, set `not_for` on its provider or model. A speech model that runs on this computer comes first when Voice and Media lists it as preferred, which it does while the model is installed, fast enough and wanted. A model that you name, or your own order, still decides before that.
- Classification requests (short labelling calls that Model Runner makes) use small decision models of their own, and today no subscription serves one. Until you allow a pay-per-use key, or a decision model that costs nothing, these requests are refused, also when you have a subscription. To allow a key for them alone, set `automatic_for` on its provider to `["broca.classifier"]`.
- Quota readings come from Usage Limits and can be minutes old, so a run can still reach a provider's limit. Routing stops using an account once the provider refuses it, but it can't stop the provider from charging credits you allowed.
- Concurrency limits hold back requests by default, including limits that a plan's provider publishes. To only count them, set `/concurrency/enforcement_enabled` to `false`. Routing counts the requests of this computer only. If you use one account on several computers, divide its limit between them.
- A company AI gateway serves Claude models only. The vault stores a gateway key for other vendors, too, but no model uses it yet. The Model Catalog has to know a model by the name that the gateway uses for it.

## Settings

Change your settings in the desktop app's Settings screen, or in the settings file: `~/.config/cortexkit/striatum.jsonc` on macOS and Linux, `%APPDATA%\cortexkit\striatum.jsonc` on Windows (see [Features](#features)). The file is JSON with comments. A workspace or project can add `.cortexkit/striatum.jsonc` at its root for `/consumers/runners`, `/consumers/service_tier`, `/consumers/service_tiers` and `/model_limits` without `/model_limits/alfonsos`. Only a project file can set `/delegated_providers`, and it applies only to delegated work. A workspace file counts only when the workspace's folder is approved in Agents and Projects; an unapproved workspace's file is ignored. The CortexKit service merges defaults, your file, the workspace file and the project file, in that order; lists replace each other whole and objects merge key by key.

Every setting applies live: routing picks up a saved change without a restart and uses it from the next request. A decision already made keeps the values it was made with.

Each heading below is the setting's key. Where a key passes through a name you choose, such as a provider ID or a consumer name, that part is left out: `/providers/prompt_cache` means `providers.<provider ID>.prompt_cache` in the file. Consumer names are dotted, and a consumer setting applies to the consumer and every name below it (`example` covers `example.child`) unless the more specific name sets it too.

### `/accounts`

These rules apply unless you set different ones for a provider.

### `/accounts/floors`

Minimum remaining quota for individual quota pools. Routing doesn't start new work on an account whose remaining quota in a pool is below that pool's floor, and a conversation that already runs there leaves the account at its next request. A list of entries with the fields below. Default: empty.

### `/accounts/floors/model`

The model this floor applies to. Omit it to apply the floor to every model using the pool. Text.

### `/accounts/floors/pool`

Name of the quota pool. Give a pool name, a window length, or both. Text.

### `/accounts/floors/remaining_percent`

Minimum quota that must remain in the pool, from 0 to 100 percent. Required in each entry.

### `/accounts/floors/window_minutes`

Length of the quota window this floor applies to, in minutes (0 or more). Give a window length, a pool name, or both.

### `/accounts/hold_when_reset_within`

Wait for a blocked account only if its quota resets within this time. Write a whole number followed by `s` (seconds), `m` (minutes) or `h` (hours), for example `30m`. Default: none, so the request's own wait limit applies.

### `/accounts/max_hold`

Longest time a request may wait for an account, written like `3600s`, `60m` or `1h`. Waiting is useful because it keeps a conversation on the account whose prompt cache it already has. Default: `3600s`.

### `/accounts/order`

Preferred account order, as a list of account IDs. Used by fixed-order selection and to break ties. Default: empty.

The desktop app's account picker gets these IDs from routing's read-only query `route.account_choices`, which lists, for each provider, every account routing would rank: sign-ins, API keys and company gateway logins. Each account appears once under its ID, with the email, organization name and plan the Credential Vault lists for each login behind it, and `condition` (such as `needs_reauth`) when the vault marks that login unusable. Two logins under one ID, such as two seats in one business workspace, share one position. It never returns a credential ID, key, token or quota figure. Only you can call it, from this computer (not from an agent's session) or from a paired app; a paired phone can't.

### `/accounts/ordered`

For the ordered strategy, whether your preferred account order is tried from the first account (`main-first`, the default) or from the last (`fallback-first`). Unlisted accounts come last, in ascending account ID order.

### `/accounts/paid_credits`

Allow runs to draw on credits held on a subscription account once every usable subscription account has used up its quota or is held back by routing's reserve. With `false`, a conversation that already runs on credits leaves that account at its next run, or waits for the plan's reset. `true` or `false`. Default: `true`.

### `/accounts/soft_quota_remaining_percent`

Prefer accounts with at least this percentage of quota remaining, from 0 to 100. When no account has that much left, routing uses the one with the most left, before any credits or pay-per-use key. Default: none.

### `/accounts/strategy`

How routing chooses which of your accounts serves each conversation:

- **Keep chats on their account** (`sticky`): Keep each conversation on its account, and start new conversations where quota would otherwise run out unused first: routing weighs what an account has left against the time until its limit resets.
- **Keep chats, spread new ones** (`hybrid`): Keep each conversation on its account, and start new ones on the account with the fewest runs in progress. Among equals, the one that was used longest ago.
- **Spread every run** (`round_robin`): Put each run on the account with the fewest runs in progress, without keeping conversations on an account. Among equals, the one that was used longest ago.
- **Fixed order** (`ordered`): Start new conversations on the first usable account in the order set by `/accounts/order` and `/accounts/ordered`. An existing conversation stays on its account while it can still serve the chat, even if an earlier account recovers or you reorder the list. A brief transient pause can make the chat wait on its account, but when a confirmed quota limit blocks the account, routing looks for another usable account in order instead of waiting for the reset. Keeping the same account lets the provider reuse its prompt cache.

By default, routing keeps conversations on their account (`sticky`). If the same account has a sign-in made on this computer and a shared copy from another computer, routing prefers the local sign-in when both are usable. The change can take effect on the next turn, never in the middle of a request. Both sign-ins share the account’s quota and limit on simultaneous requests.

### `/accounts/weekly_reserve_percent`

Share of each weekly quota that new conversations leave free, from 0 to 100 percent. A conversation that already runs on the account goes on there, to keep its prompt cache, and can use up this share. For a limit that stops running conversations as well, use `/accounts/floors`. Default: `1`. Setting it to `0` does not lift a provider-reported quota limit. Where saved resets are used when work would stop, new work may use up the default share before it stops, but never a share that you set yourself.

### `/catalog`

Settings for refreshing model information from the Model Catalog.

### `/catalog/poll_ms`

Time between Model Catalog refreshes, in milliseconds, at least 1. Default: `1800000` (30 minutes).

### `/concurrency`

Limits on how many requests run at once. Each limit map below is keyed by a name you choose. When several limits match a request, the most specific one wins whole: account, then model, then plan, then provider, then the limit published in the Model Catalog.

### `/concurrency/accounts`

Limits by account, keyed `provider/account ID`. Each entry has `limit` and optional `scope`. Default: empty.

### `/concurrency/accounts/limit`

Maximum simultaneous requests on this account: a whole number of at least 1, or no limit (`"none"`). Required in each entry.

### `/concurrency/accounts/scope`

How to count requests for this limit: `account` counts all requests on the account together; `account_model` counts each model on the account separately. Omit it to count as the Model Catalog says, or per account when it says nothing.

### `/concurrency/enforcement_enabled`

Block requests over these limits (`true`), or only count them (`false`). Default: `true`.

### `/concurrency/models`

Limits by model, keyed `provider/model`. Each entry has `limit`. A model limit always counts that model separately on each account. Default: empty.

### `/concurrency/models/limit`

Maximum simultaneous requests on this model: a whole number of at least 1, or no limit (`"none"`). Required in each entry.

### `/concurrency/plans`

Limits by subscription plan, keyed `provider/plan`. Each entry has `limit` and optional `scope`. Default: empty.

### `/concurrency/plans/limit`

Maximum simultaneous requests on each account with this plan: a whole number of at least 1, or no limit (`"none"`). Required in each entry.

### `/concurrency/plans/scope`

`account` or `account_model`, as for `/concurrency/accounts/scope`. Omit it to count as the Model Catalog says, or per account when it says nothing.

### `/concurrency/providers`

Limits by provider, keyed by provider ID. Each entry has `limit` and optional `scope`. Default: empty.

### `/concurrency/providers/limit`

Maximum simultaneous requests on each of this provider's accounts: a whole number of at least 1, or no limit (`"none"`). Required in each entry.

### `/concurrency/providers/scope`

`account` or `account_model`, as for `/concurrency/accounts/scope`. Omit it to count as the Model Catalog says, or per account when it says nothing.

### `/consecutive_terminal_failure_threshold`

Number of failed sends in a row before routing temporarily avoids a route. The avoidance starts at ten minutes and doubles up to one hour. A whole number of at least 1. Default: `3`.

### `/consumer_priorities`

Scheduling priority by consumer name, as a map from consumer name to `interactive`, `blocking`, `worker` or `background`. The most specific dotted name wins, and these settings beat what a module declares for its consumers. Consumers without a declared or set priority are `worker`. Priorities change nothing while `/concurrency/enforcement_enabled` is off; with enforcement on, `interactive` consumers are never refused for a full concurrency limit. Default: empty.

### `/consumers`

Routing preferences by consumer name. A consumer is a named kind of caller, such as one kind of agent or one feature of a module; names are dotted, and a setting on a name also applies to the names below it. Each entry may contain the fields below. Default: empty.

### `/consumers/below_bar`

What to do when no model meets the request's quality target: decline the request (`refuse`) or use the best available model (`best_effort`). Applies to automatic choices only; a named model is unaffected. Default: depends on the consumer; most use `best_effort`.

### `/consumers/context_tokens`

Minimum context capacity in tokens that the chosen model must have. A whole number, 0 or more. Default: none.

### `/consumers/eq`

Minimum collaboration quality requested, from 0 to 100. Default: none, so the consumer's own request decides.

### `/consumers/iq`

Minimum reasoning quality requested, from 0 to 100. Default: none, so the consumer's own request decides.

### `/consumers/ladder`

Ordered list of models to try when `/consumers/mode` is `ladder`, each written as `provider/model` or `provider/model:variant`. Routing tries them in order and refuses when none can serve; it doesn't fall back to automatic choice. Entries here may be models that are otherwise only used when named. Default: none.

### `/consumers/max_output_tokens`

Minimum output capacity in tokens that the chosen model must have. A whole number, 0 or more. Default: none.

### `/consumers/mode`

How to choose a model: `demand` chooses one for each request from its quality needs; `ladder` follows `/consumers/ladder`. Default: none, so `demand` unless the consumer declares otherwise.

### `/consumers/owner`

The module responsible for this consumer. Omit it to use the owner the consumer declares.

### `/consumers/pay_per_token`

`true` limits this consumer to routes priced per token. Default: none (not limited).

### `/consumers/pin`

The one model this consumer uses, with fields `model` and `variant`. Routing never replaces it: while the model can't serve, the consumer's requests are refused. To give routing a choice, use `/consumers/ladder` or no entry at all.

### `/consumers/pin/model`

The model, written as `provider/model`. Required when `pin` is set.

### `/consumers/pin/variant`

An optional named variant of the model, such as a reasoning level. Omit it to use the model's usual variant.

### `/consumers/projects`

The model this consumer uses in particular projects, keyed by project ID. Default: empty.

### `/consumers/projects/pin`

In this project, always use this model, written as `provider/model` or `provider/model:variant`. As with `/consumers/pin`, routing refuses rather than replaces it. Remove the project entry to return to ordinary selection. Required in each entry.

### `/consumers/runner`

Name of the module you prefer to run this consumer's models.

### `/consumers/runners`

Replaces the global runner list, including automatically enrolled runners, for this consumer and its dotted names. List only the runners you want it to use, in order of preference. An empty list allows no runner. This setting can also be set in a workspace or project file, but such a file can only narrow your own list: an entry counts only for the runners, harnesses and routes that your list allows as well. Each entry has the fields below.

### `/consumers/runners/harness`

Limit this entry to one of the runner's named execution environments.

### `/consumers/runners/module`

Name of the runner module. Required in each entry. In a workspace or project file, the module must either be in your global `/runners` list or be enrolled automatically from the CortexKit service's list of modules, and your own list for this consumer, if you have one, must name it, too.

### `/consumers/runners/routes`

The routes this runner may use, as `provider`, `provider/model` or `provider/model/variant`. Omit it to allow every route the runner supports.

### `/consumers/runners/tool_capabilities`

Tools this runner can provide, named by capability tags such as `code.read/v1`. Only your own settings file may set this. Default: empty.

### `/consumers/runners/via_vault`

`true` requires an available account credential from the Credential Vault before choosing this runner. Only your own settings file may set this. Default: `false`.

### `/consumers/service_tier`

Service speed to request for this consumer: `standard`, `fast` or `ultrafast`. A faster speed is used only where the plan and the runner support it; otherwise routing steps down to a slower one. Omit it to follow the broader routing policy. Can also be set in a workspace or project file.

### `/consumers/service_tiers`

Service speed for particular providers or models, as a map from a provider ID or model ID to `standard`, `fast` or `ultrafast`. Can also be set in a workspace or project file.

### `/consumers/tool_capabilities`

Tools the chosen runner must provide, as a list of capability tags. Default: none.

### `/consumers/workload`

Name of the kind of work this consumer does, used with the Model Catalog's per-workload advice (for example which reasoning level to use). The catalog can also mark a model as unsuitable for a kind of work, for example a large model for lookups. Routing then picks it only when no other model can do the job, or only a pay-per-use key could and plans come first (`/paid_keys`), and no other model that could do it is about to be available again. A mark that you set yourself in the Model Catalog always holds. Omit it when the consumer declares no workload. An unknown name is treated as none.

### `/delegated_providers`

**Providers for delegated work.** Set this only in the project's `.cortexkit/striatum.jsonc`, not in a workspace or personal file. It limits language-model requests for delegated agents and panels that the CortexKit service identifies as work for that project. It doesn't change your chat choices or allow a provider that your personal settings exclude.

Use exact serving provider IDs, with no `/` or whitespace. A gateway needs its own ID, not the upstream provider's ID. Model keys, account names, prefixes and wildcards don't match a group of providers. Omit the list for no provider restriction, or use `[]` to allow none.

Even if the list includes every provider you use, work that routing would otherwise run on a plan or for free won't move to `metered_fallback` or `paid_credits` when the plan fills up. If that work needs a login, the runner must declare `follows_account_choice` and account selection must be on. This isn't a spending cap: routing doesn't control fees the provider charges independently, or calls a runner makes without using the account choice tied to the routing decision.

### `/demand_exponent`

How quickly the reasoning quality target rises as a request asks for more. The target is the strongest available model's score, or `/quality_at_100` when that is lower, times (demand ÷ 100) raised to this power. A number greater than 0. Default: `0.35`.

### `/head_agents`

Names of the agents you talk to directly that may use reserved subscription quota. Case is ignored. A list here replaces the default, and an empty list means no agent. Default: `alfonso`, `head`, `opencode`, `pi` and `claude-code`.

### `/min_best_effort_adequacy`

Minimum fit, from 0 to 1, for choosing a fallback model when no model meets the quality target. Default: `0.6`.

### `/model_limits`

Token limits by `provider` or `provider/model`. Routing excludes models that cannot meet a request's declared context or output needs. It looks for each limit separately: first in the attributed Alfonso's rules, then in workspace and project rules, then in global rules. Within any of those groups, a model entry wins over a provider entry. A workspace's or project's limit comes before your general rule, so it also wins when it is higher. No rule can raise a limit above what the Model Catalog states for the model.

### `/model_limits/context_tokens`

Maximum total context tokens, as a positive integer. The limit cannot raise the catalog window for the route's login method: a subscription sign-in and an API key can have different windows.

### `/model_limits/output_tokens`

Maximum generated output tokens, as a positive integer. If the catalog reports no output limit or one at least as large as the window, routing uses 32,000 tokens unless a rule sets a limit; neither may exceed the catalog window.

### `/model_limits/workloads`

Limits by consumer name. The longest matching dotted name wins: `prefrontal.mason` applies to `prefrontal.mason.review` but not `prefrontal.masonary`.

### `/model_limits/workloads/context_tokens`

Context limit for this workload, in tokens; omit it to use the next applicable rule or the catalog window.

### `/model_limits/workloads/output_tokens`

Output limit for this workload, in tokens; omit it to use the next applicable rule or the catalog limit or fallback.

### `/model_limits/alfonsos`

User-level limits keyed by the ID of the Alfonso agent on whose behalf the request runs. Each agent entry uses the same provider, model, and workload keys as the general map. A matching agent's rules take precedence over general rules; each missing limit falls through independently.

### `/models`

Overrides by model, keyed `provider/model` or `provider/model/variant`. A field set here replaces the value from the Model Catalog; remove it and the catalog's value applies again. Every field is optional. Default: empty.

### `/models/automatic_for`

Consumers, with their dotted names, that may choose this model automatically although `pin_only` (on the model or its provider) or the billing rule for pay-per-use models otherwise requires naming it. All other consumers still have to name it. It never overrides `only_for`, `not_for`, `pin_only_for` or the provider's `models` list. Omit it to inherit the provider's list. An empty list lets nobody, and records that decision.

### `/models/cost_per_mtok_out`

Price in US dollars per million output tokens, 0 or more. Omit it to use the catalog's price.

### `/models/elo`

The model's reasoning score. A number greater than 0. Omit it to use the catalog's score.

### `/models/eq`

The model's collaboration score. A number greater than 0. Omit it to use the catalog's score.

### `/models/not_for`

Consumers that may not use this model, with their dotted names. Omit it to inherit the broader block list.

### `/models/only_for`

Consumers that alone may use this model, with their dotted names. Omit it to inherit the broader allow list.

### `/models/output_tokens_per_second`

Generation speed in output tokens per second, 0 or more. Omit it to use the measured or catalog speed.

### `/models/pin_only`

`true` makes routing use this model only when a caller names it; `false` lets routing choose it automatically, including a pay-per-use model or one that costs nothing. Omit it to follow the provider's setting or the billing rule. A model's value overrides its provider's.

### `/models/pin_only_for`

Consumers, with their dotted names, for which this model is used only when named.

### `/models/service_tier`

Service speed to request for this model: `standard`, `fast` or `ultrafast`. Omit it to follow the broader routing policy.

### `/models/speed_multiplier`

Multiplies the speed used to compare this model with others. A number greater than 0 and at most 2.

### `/models/subscription`

`true` treats this model as covered by a flat-rate subscription, so routing may choose it automatically. `false` treats it as pay-per-use. Omit it to follow the provider's setting. If neither setting is present, routing uses the cost setting of each API key or company gateway key in the vault.

### `/models/subscription_multiplier`

Ignored. Set `/providers/subscription_multiplier` instead.

### `/models/vision`

Whether the model can read images. Omit it to use the catalog's answer.

### `/overqualification`

How much to discourage using a stronger model than a request needs. In `cost_scaled` mode (the default) routing multiplies a model's cost by a built-in curve: the further the model's quality exceeds the target, the larger the multiplier, from 1 up to 20. In `additive` mode it instead adds a penalty that you tune with `threshold`, `doubling` and `base`. Setting any of those three without a mode means `additive`; `cost_scaled` refuses them.

### `/overqualification/base`

Starting penalty before it grows with excess reasoning quality. Additive mode only; 0 or more, and 0 turns the penalty off. Default in additive mode: `0.05`.

### `/overqualification/doubling`

Extra reasoning score that doubles the penalty. Additive mode only; a number greater than 0. Default in additive mode: `10`.

### `/overqualification/mode`

`additive` adds a penalty on a fixed scale; `cost_scaled` multiplies the estimated cost. Default: `cost_scaled`, or `additive` when `threshold`, `doubling` or `base` is set.

### `/overqualification/threshold`

How far a model's reasoning score may exceed the target before the penalty starts. Additive mode only; 0 or more. Default in additive mode: `40`.

### `/paid_keys`

`paid_keys` applies only to keys you allow routing to use automatically.

- **Plans first** (`after_plans`, the default): Routing tries a suitable model on a plan before a pay-per-use key. If all suitable plans are busy, the job waits for a place. A panel can leave a seat empty rather than pay for a replacement. A brief pause after a rate limit or a failure can also make the job wait. For an ordinary job, routing can try a larger model on the plan before using a paid key.
- **By price** (`by_price`): Routing compares the cost of the available models, including paid keys.

A busy plan is different from one with no quota left. If no plan meets the requirements, or all suitable plans are out of quota or held back by a reserve, routing can use an allowed paid key. This setting does not override an explicit model choice or reorder a list in `/consumers/ladder`.

### `/panels`

How many models to choose, and how to rank them, for each kind of panel. A panel asks several models the same question. Each panel kind below is optional; omit it to use that kind's built-in policy. A panel can seat at most 8 models.

### `/panels/audit`

Model selection for audit panels, with the fields below. Omit it to use the built-in audit policy.

### `/panels/audit/by`

Rank the leading models by reasoning quality (`iq`), collaboration quality (`eq`) or cost (`cost`). Required when `/panels/audit` is set.

### `/panels/audit/extra`

Number of additional models to add after the leading ones, from 0 to 8 minus `top_k`. Default: `0`.

### `/panels/audit/extra_by`

How to choose the additional models: `random`, `iq`, `eq` or `cost`. Required when `extra` is above 0.

### `/panels/audit/floor`

Minimum quality score for a seat on the panel, from 0 to 100. Omit it to use the request's quality rules.

### `/panels/audit/top_k`

Number of leading models to select, from 1 to 8. Required when `/panels/audit` is set.

### `/panels/design_review`

Model selection for design review panels, with the fields below. Omit it to use the built-in design review policy.

### `/panels/design_review/by`

Rank the leading models by reasoning quality (`iq`), collaboration quality (`eq`) or cost (`cost`). Required when `/panels/design_review` is set.

### `/panels/design_review/extra`

Number of additional models to add after the leading ones, from 0 to 8 minus `top_k`. Default: `0`.

### `/panels/design_review/extra_by`

How to choose the additional models: `random`, `iq`, `eq` or `cost`. Required when `extra` is above 0.

### `/panels/design_review/floor`

Minimum quality score for a seat on the panel, from 0 to 100. Omit it to use the request's quality rules.

### `/panels/design_review/top_k`

Number of leading models to select, from 1 to 8. Required when `/panels/design_review` is set.

### `/panels/diagnose`

Model selection for diagnosis panels, with the fields below. Omit it to use the built-in diagnosis policy.

### `/panels/diagnose/by`

Rank the leading models by reasoning quality (`iq`), collaboration quality (`eq`) or cost (`cost`). Required when `/panels/diagnose` is set.

### `/panels/diagnose/extra`

Number of additional models to add after the leading ones, from 0 to 8 minus `top_k`. Default: `0`.

### `/panels/diagnose/extra_by`

How to choose the additional models: `random`, `iq`, `eq` or `cost`. Required when `extra` is above 0.

### `/panels/diagnose/floor`

Minimum quality score for a seat on the panel, from 0 to 100. Omit it to use the request's quality rules.

### `/panels/diagnose/top_k`

Number of leading models to select, from 1 to 8. Required when `/panels/diagnose` is set.

### `/panels/evaluate`

Model selection for evaluation panels, with the fields below. Omit it to use the built-in evaluation policy.

### `/panels/evaluate/by`

Rank the leading models by reasoning quality (`iq`), collaboration quality (`eq`) or cost (`cost`). Required when `/panels/evaluate` is set.

### `/panels/evaluate/extra`

Number of additional models to add after the leading ones, from 0 to 8 minus `top_k`. Default: `0`.

### `/panels/evaluate/extra_by`

How to choose the additional models: `random`, `iq`, `eq` or `cost`. Required when `extra` is above 0.

### `/panels/evaluate/floor`

Minimum quality score for a seat on the panel, from 0 to 100. Omit it to use the request's quality rules.

### `/panels/evaluate/top_k`

Number of leading models to select, from 1 to 8. Required when `/panels/evaluate` is set.

### `/panels/explain`

Model selection for explanation panels, with the fields below. Omit it to use the built-in explanation policy.

### `/panels/explain/by`

Rank the leading models by reasoning quality (`iq`), collaboration quality (`eq`) or cost (`cost`). Required when `/panels/explain` is set.

### `/panels/explain/extra`

Number of additional models to add after the leading ones, from 0 to 8 minus `top_k`. Default: `0`.

### `/panels/explain/extra_by`

How to choose the additional models: `random`, `iq`, `eq` or `cost`. Required when `extra` is above 0.

### `/panels/explain/floor`

Minimum quality score for a seat on the panel, from 0 to 100. Omit it to use the request's quality rules.

### `/panels/explain/top_k`

Number of leading models to select, from 1 to 8. Required when `/panels/explain` is set.

### `/panels/lab`

Model selection for lab panels, with the fields below. Omit it to use the built-in lab policy.

### `/panels/lab/by`

Rank the leading models by reasoning quality (`iq`), collaboration quality (`eq`) or cost (`cost`). Required when `/panels/lab` is set.

### `/panels/lab/extra`

Number of additional models to add after the leading ones, from 0 to 8 minus `top_k`. Default: `0`.

### `/panels/lab/extra_by`

How to choose the additional models: `random`, `iq`, `eq` or `cost`. Required when `extra` is above 0.

### `/panels/lab/floor`

Minimum quality score for a seat on the panel, from 0 to 100. Omit it to use the request's quality rules.

### `/panels/lab/top_k`

Number of leading models to select, from 1 to 8. Required when `/panels/lab` is set.

### `/panels/spec`

Model selection for specification panels, with the fields below. Omit it to use the built-in specification policy.

### `/panels/spec/by`

Rank the leading models by reasoning quality (`iq`), collaboration quality (`eq`) or cost (`cost`). Required when `/panels/spec` is set.

### `/panels/spec/extra`

Number of additional models to add after the leading ones, from 0 to 8 minus `top_k`. Default: `0`.

### `/panels/spec/extra_by`

How to choose the additional models: `random`, `iq`, `eq` or `cost`. Required when `extra` is above 0.

### `/panels/spec/floor`

Minimum quality score for a seat on the panel, from 0 to 100. Omit it to use the request's quality rules.

### `/panels/spec/top_k`

Number of leading models to select, from 1 to 8. Required when `/panels/spec` is set.

### `/personal_models`

CortexKit Setup saves the model order you approve for background work in your own
OpenCode and Pi chats. Routing chooses from the models and sign-ins in that app,
not from accounts managed by CortexKit. The order lives in your settings on this
computer. It can include choices for a project, but the project's settings file
cannot change them.

### `/pin_origin_callers`

The callers whose jobs may use the quota that `/providers/keep_free_percent` keeps free when they name their model, each written as the caller's full identity as the CortexKit service reports it. Agent Coordination marks every job that names a model this way, whether you named it or an agent did. An empty list allows nobody. Default: Agent Coordination only.

### `/providers`

Routing and account settings by provider, keyed by provider ID. Each entry may contain the fields below. Default: empty.

### `/providers/accounts`

Account selection and spending rules for this provider, overriding `/accounts`. Each field below works like the field of the same name under `/accounts`; a field you leave out keeps the `/accounts` value.

### `/providers/accounts/floors`

This provider's minimum remaining quota for individual quota pools, replacing `/accounts/floors`. Each entry has the fields below.

### `/providers/accounts/floors/model`

The model this floor applies to. Omit it to apply the floor to every model using the pool.

### `/providers/accounts/floors/pool`

Name of the quota pool. Give a pool name, a window length, or both.

### `/providers/accounts/floors/remaining_percent`

Minimum quota that must remain in the pool, from 0 to 100 percent. Required in each entry.

### `/providers/accounts/floors/window_minutes`

Length of the quota window in minutes (0 or more). Give a window length, a pool name, or both.

### `/providers/accounts/hold_when_reset_within`

Wait for one of this provider's accounts only if its quota resets within this time, written like `30m`. Omit it to use `/accounts/hold_when_reset_within`.

### `/providers/accounts/max_hold`

Longest time a request may wait for one of this provider's accounts, written like `3600s`, `60m` or `1h`. Omit it to use `/accounts/max_hold`.

### `/providers/accounts/metered_fallback`

Allow this provider to use a pay-per-token account when its subscription accounts are unavailable, also when they only pause for a moment. Set this only per provider; there is no global setting. `true` or `false`. Default: `false`.

### `/providers/accounts/order`

This provider's preferred account order, as a list of account IDs. Omit it to use `/accounts/order`.

### `/providers/accounts/ordered`

For fixed-order selection, whether routing tries this provider's preferred accounts from the first or the last, as for `/accounts/ordered`. Omit it to use the `/accounts` value.

### `/providers/accounts/paid_credits`

Allow this provider's runs to draw on subscription account credits, as for `/accounts/paid_credits`. Omit it to use the `/accounts` value.

### `/providers/accounts/soft_quota_remaining_percent`

Prefer this provider's accounts with at least this percentage of quota remaining, from 0 to 100. Omit it to use the `/accounts` value.

### `/providers/accounts/strategy`

How routing chooses which of this provider's accounts serves each conversation, as described under `/accounts/strategy`. Omit it to use the `/accounts` value.

### `/providers/accounts/weekly_reserve_percent`

This provider's weekly quota reserve, from 0 to 100 percent. Omit it to use `/accounts/weekly_reserve_percent`. Unlike `/providers/keep_free_percent`, this reserve also holds for the sessions you talk to. Like the general one, it keeps only new conversations away; `/providers/accounts/floors` stops running ones, too.

### `/providers/automatic_for`

Consumers, with their dotted names, that may choose this provider's models automatically although `pin_only` or the billing rule for pay-per-use providers otherwise requires naming them. All other consumers still have to name a model. It never overrides `only_for`, `not_for`, `pin_only_for` or `/providers/models`, and it doesn't lift a `pin_only: true` set on a model. An empty list lets nobody, and records that decision.

### `/providers/banked_resets`

When a saved quota reset counts as an extra weekly window in the price of this provider's models. `automatic` counts it only while Usage Limits uses saved resets by itself when work would stop; `capacity` always counts it, which fits when you use your resets by hand. Default: `automatic`. This changes how routing prices the provider, not when an account can serve: an account at its limit still waits until the reset is used.

### `/providers/keep_free_percent`

Percentage of each account's weekly quota to keep free for the sessions you talk to directly, from 0 to 100. It counts for each account by itself, and only for the weekly quota: a background worker doesn't start on an account that has no more than this left, even while another account of the plan has plenty. Work that has already started may finish on its account. If it has to move to another account in the middle, it uses the kept share only when no account outside it is free. The share is kept from work whose model routing picks. Your own sessions can always use it. So can work for which the settings name the model, and a job that names its model itself, whether you named it or an agent did for you (see `/pin_origin_callers`). Credit you bought isn't spent to protect the share: it comes in only when no account has weekly quota left. A changed percentage counts at once. Workers are also refused when no account of the plan has a quota reading and this is above 0, because nobody can tell then whether that share is left; the refusal says so. Default: `0`.

### `/providers/models`

The models this provider may serve. Omit it to allow every model the provider offers.

### `/providers/not_for`

Consumers that may not use this provider, with their dotted names. Omit it to inherit the broader block list.

### `/providers/only_for`

Consumers that alone may use this provider, with their dotted names. Omit it to inherit the broader allow list.

### `/providers/pin_only`

`true` makes routing use this provider's models only when a caller names them; `false` lets routing choose them automatically, including pay-per-use billing. Omit it to follow the billing rule: pay-per-use providers and models that cost nothing are used only when named, subscriptions automatically.

### `/providers/pin_only_for`

Consumers, with their dotted names, for which this provider's models are used only when named.

### `/providers/prompt_cache`

Allow this provider to use cached prompts when available. Default: `true`.

### `/providers/service_tier`

Service speed to request for this provider: `standard`, `fast` or `ultrafast`. Omit it to follow the broader routing policy.

### `/providers/subscription`

`true` treats this provider as a flat-rate subscription. Routing may choose its models automatically unless you set `pin_only: true`. `false` treats it as pay-per-use. A model's own setting takes precedence.

If neither setting is present, account sign-ins default to subscription coverage. For API keys and company gateway keys, routing uses the cost setting of each key in **Sign-ins & keys** or `ck auth set-charge-basis`. This applies even when the key uses a different provider name, such as `anthropic-platform` for Anthropic models.

Mark a key as included only if the plan covers its use. Routing may then choose it automatically. Usage included in the plan does not count against your spending limits. A metered key or one with an unknown cost stays pay-per-use, even if another key for the same provider is covered. A company gateway does not inherit the upstream provider's subscription.

### `/providers/subscription_multiplier`

Divide the estimated cost of using this provider's subscription by this number, greater than 0. Used when the Spending Tracker has no current measured value for the plan. Takes precedence over `/subscription_multipliers`.

### `/purchased_credit_for`

Who may spend the API credit you bought at a provider, as a map from provider ID to a list of task (consumer) names, for example `{"deepseek": ["magic-context.dream.lab"]}`. Some API keys hold two balances, one the provider granted and one you bought. This setting says what happens once the granted one, or one that belongs to a subscription, is used up.

- **No entry for the provider** (the default): the balance you bought is spent like any other pay-per-use money. Naming one of the provider's models is enough. Tasks pick the key by themselves only if you allowed that, and the Spending Tracker is asked before each run.
- **An empty list**, `{"deepseek": []}`: no task spends it. A run that would need it is refused with the name of this setting. If the key belongs to a plan whose limit is full, the refusal also says when the limit resets.
- **A list of tasks**: only these may spend it, and only when they name one of the provider's models. At your spending limit such a run is refused instead of asking you. All other tasks are refused as with an empty list.

An entry needs Usage Limits: as long as there is no reading of the key's balances, nobody can tell which money pays, so they count as bought. Then only the tasks you list may use the key, and the refusal of the others names the missing reading. After a failed reading the last balances count for up to 30 minutes, as limits do. Without an entry a missing reading changes nothing.

Names match exactly; a task's dotted subgroups are not included. Granted and subscription balances stay open to every task. If you marked the key as covered by a plan, its bought balance stays closed except for the tasks you list. Once all balances of a key are empty, its provider refuses requests, whatever you set here. Quota limits, billing refusals from the provider and concurrency limits still apply. This setting only applies on this computer and is never shared with your other computers. Default: empty.

### `/quality_at_100`

The quality score that counts as difficulty 100. A number greater than 0. Omit it to follow the strongest model a request may use: every difficulty then gets harder when a stronger model arrives. A value above the strongest model has no effect, so a request at 100 can always run. The collaboration (EQ) target always follows the strongest model.

### `/quota_model_pools`

Additional quota pools that apply only to models whose names start with a given prefix, for plans that give some models their own quota. A list of entries with the fields below. Default: empty.

### `/quota_model_pools/model_prefix`

Beginning of the model name this pool applies to. Required in each entry.

### `/quota_model_pools/pool`

Name of the additional quota pool used by matching models. Required in each entry.

### `/retention`

How long routing keeps its history, in whole days, and how much scoring detail it keeps. Routing rereads these values every minute. A value that isn't a whole number keeps its default, and a value below its minimum is raised to the minimum, each with a warning, so a bad value here never rejects the rest of the file.

### `/retention/account_observation_days`

Days to keep reports from model runners. At least 1. Default: `7`.

### `/retention/account_selection_days`

Days to keep account selections after their last activity. At least 7. Default: `30`.

### `/retention/model_route_decisions_days`

Days to keep the summary of each routing decision. At least 1. Default: `30`.

### `/retention/model_route_decisions_full_detail_days`

Days to keep the full scores and quota details of each routing decision. After that, routing keeps the summary and the chosen route's detail. At least 1. Default: `2`.

### `/retention/model_route_decisions_full_detail_sample_one_in`

Keep full scoring detail for one decision in this many for as long as its summary is kept. `0` keeps no long-term samples. Default: `20`.

### `/retention/model_route_usage_days`

Days to keep usage records for individual requests. At least 7. Default: `30`.

### `/runners`

Explicit settings for modules that can run models, in order of preference. Routing automatically enrolls modules the CortexKit service started and verified that declare a `routing/v1` runner slot. An entry here takes precedence for the same module. Automatically enrolled runners follow the listed runners, with no tool capabilities or requirement for a Vault credential. Routing does not give runners secrets; the Credential Vault decides which modules can read a login. Each entry has the fields below. Default: empty.

### `/runners/harness`

Limit this entry to one of the runner's named execution environments.

### `/runners/module`

Name of the runner module. Required in each entry.

### `/runners/routes`

The routes this runner may use, as `provider`, `provider/model` or `provider/model/variant`. Omit it to allow every route the runner supports.

### `/runners/tool_capabilities`

Tools this runner can provide, named by capability tags such as `code.read/v1`. Default: empty.

### `/runners/via_vault`

`true` requires an available account credential from the Credential Vault before choosing this runner. Default: `false`.

### `/subscription_multipliers`

Divide estimated subscription costs by these numbers, as a map from provider ID to a number greater than 0. A provider's own `/providers/subscription_multiplier` takes precedence. Default: empty.

## Settings shared by every computer

You can set a fleet-wide value for each of these routing settings:

- Models, providers, consumer routing preferences, model token limits, panel selection rules, and account selection rules.
- Subscription cost multipliers, quota model pools, agents allowed to use reserved quota, and consumer scheduling priorities.
- Overqualification rules, the demand exponent, the minimum best-effort adequacy, and the threshold for consecutive terminal failures.

If a computer sets any part of one of these settings locally, its own value wins for that whole setting. The CortexKit service does not mix in any part of the fleet value. Remove the local setting to use the fleet value again.

## Commands

Two commands work on the running module. Both are for you alone, so run them from your own shell:

- `ck striatum fences clear <credential-id>` clears routing's blocks on one login at once, for example right after you topped up its balance: refusals of the login or API key, limits of its account, and models or request sizes that are blocked on it. It names each block and its reason, and says when the vault lists no such login. If a limit is still real, the provider's next refusal blocks the login again. `ck striatum fences clear --model <provider/model>` does the same for one model: it also undoes a report that the model is retired, which otherwise has no time limit.
- `ck striatum what-if <consumer>` shows which models routing would choose, without starting anything.

Routing's program, `ck-striatum`, is in CortexKit's program folder rather than on your `PATH`, and has these one-off modes for checking it by hand:

- `ck-striatum --check-config` checks your routing settings file without starting routing, and prints the file's path and a short summary.
- `ck-striatum --print-config-schema` prints the settings schema as JSON.
- `ck-striatum --print-manifest` prints the module's manifest as JSON.

## Troubleshooting

### Offline diagnostics

`ck doctor` checks routing's settings file and whether `store.db` or `history.db` was upgraded by a newer routing build; `ck upgrade` installs the newest release in that case. Run `ck config status` to see why a settings file was rejected. `ck doctor --full` also checks both databases for damage; [If `store.db` is damaged](#if-storedb-is-damaged) says what to do then. A finding about `history.db` that says nothing has to be done is only for your information: routing replaces that file by itself.

The version and integrity checks, and the check that both files belong together, need databases that are not in use. If damage prevents routing from starting, it lets go of its database so you can check it without stopping the program. If routing or another program has either database in use, `ck doctor` reports `store.in_use` and names the file it skipped. Files that a crashed routing left behind don't count as in use: the check reads them, including the newest changes in the write-ahead log. It reports `store.not_checked` if nobody seems to use a database but reading it isn't possible without changing a file, for example after an interrupted write, which routing undoes at its next start. The finding says why. An old journal of an unfinished database beside a restored file is reported as `store.old_journal` or `history.old_journal`: nothing is undone then. At its next start, routing renames the journal to `<file>.set-aside-journal`, writes one warning to its log and uses the restored file; you can delete the renamed journal. Checks are read-only and offer no automatic fixes. Routing writes logs to stderr, which the CortexKit service captures in `run/logs/striatum.stderr.log`; `ck doctor` reads that file for routing's log lines.

### Restoring a lost computer

An automatic restore brings back your approved routing settings. It leaves the databases on the replacement computer in place. Account choices and temporary blocks from the lost computer do not replace the ones here.

### If `store.db` is damaged

If damage prevents routing from starting, it stays connected to CortexKit but can't choose models or accounts. Its health says `failing`. Routing doesn't replace the damaged file or check it again until the next start. If only data that routing can start without is unreadable, such as a saved usage reading, routing starts anyway and logs what it couldn't read.

You can restore a backup or begin again with an empty store:

1. Run `ck doctor --full` to check the file. If it says the file is in use, run `ck module stop striatum` and check again. Stop routing before moving files, even if the check could read them while it was running.
2. In routing's data folder, move `store.db` to another place, and with it `store.db-wal`, `store.db-shm` and `store.db-journal` if they are there. They belong to the old database. Left behind, they can damage the new one.
3. If you have a backup of `store.db`, copy it into the data folder. Backup and Restore in the Alfonso Desktop app gives you `store.db` from a day you choose, but puts it into a folder of its own, so this copy is yours to make.
4. Run `ck module start striatum`. Without a backup, routing creates an empty `store.db`.

`history.db` can stay. If it doesn't match `store.db`, routing sets it aside or starts an empty one by itself. What routing noted after the backup is gone, or everything if you had none: its decisions and usage records, which account serves each conversation, and which accounts and models are blocked for a while. The last two come back by themselves as requests run. A report that a model is retired has no time limit: if you had undone one after the backup, undo it again with `ck striatum fences clear --model <provider/model>`. Your settings aren't in these files and don't change.

### Live health

Run `ck health striatum`. It asks routing at that moment and shows its status, `ok`, `degraded`, or `failing`, and below it one sentence. When all is well, that's "Running normally". Otherwise the sentence says what the problem means for you and what you can do, if there is anything to do. If there are several problems, you see the most important one, in this order:

1. Routing can't save its data, for example because the disk is full or its database is locked, damaged or not accessible.
2. Routing can't use its settings, or the CortexKit service doesn't give it any. It keeps working with the last good settings if it has some. `ck config status` shows more.
3. Routing is still starting.
4. The Model Catalog withdrew its model list, or routing can't use the list yet. Routing takes no new requests until it has a valid list.
5. Routing has no current list of logins from the Credential Vault, finds no login that it can use, or left out entries that it couldn't read.
6. The prices from the Model Catalog haven't arrived yet.
7. Routing has had no new readings from Usage Limits for over 15 minutes, or the last try to get them failed.

In the first minute after a start, routing waits for the other parts without calling it a problem: for the list of logins, the prices, the check of the model list, and the first readings from Usage Limits. Only the notes for operators name them then.

Two values follow the sentence: `pricingReady` says whether the prices have arrived, and `serving` is `false` while routing still starts or can't use its database at startup.

`ck health striatum --verbose` adds routing's notes for operators, which name every problem that is present, with ages and error texts. It also shows all measured values, such as whether the Model Catalog has been reached, how many active logins routing knows, and when it last got readings from Usage Limits. A note can also be there while routing is `ok`: "no model sign-ins in the vault yet" on a new computer, or "no quota module" when Usage Limits isn't running.

`ck health` without a name shows the same sentence in its list of modules. It comes from the service's last regular check, so it can be a little older. If routing isn't running, the list says why instead.

**When another module is down.**

- **Model Catalog:** routing keeps the models it already knows and retries. Until the first catalog has loaded, model pickers get a "not ready, try again" answer.
- **Credential Vault:** routing keeps the last list of logins it saw, restored from its store after a restart. Before it has any list, account requests get a "try again in 3 seconds" answer.
- **Usage Limits:** routing keeps serving without quota information. An account with no quota reading counts as available. A reading stops counting after 20 minutes, or after 30 minutes when Usage Limits itself passed it on as an older value. From then on the account is used only when no other subscription account can take the work, and not while its last reading shows a used-up limit that hasn't reset yet. Credits and pay-per-use keys still come after that. If `/providers/keep_free_percent` is above 0, workers whose model routing picks are refused on accounts with no reading that counts.
- **Spending Tracker:** routing prices subscriptions with `/providers/subscription_multiplier` or `/subscription_multipliers` instead, or with a value of 1 when neither is set. A run that asks for the first time goes on without a spending check. A run that was already refused, or that waits for your approval, keeps waiting: the last answer holds until there is a new one, the run ends, or the limit starts a new period. The log says so once for each such run.

**Common problems.**

- **A pay-per-use model is never chosen.** Models billed per token are used only when named. Set `pin_only: false` on the model or provider, list the caller in its `automatic_for`, or name the model in the request. The same goes for the decision models that classification uses.
- **A free model is never chosen.** Models that cost nothing are used only when named, because some of them train on the texts they get. Allow one in the same way.
- **A new model is never chosen automatically.** Routing chooses a model automatically only once it has a quality score from the Model Catalog or from `/models/elo`. Models the catalog marks as deprecated are refused.
- **A model or provider is skipped for a while.** After `/consecutive_terminal_failure_threshold` failed sends in a row, routing avoids the route for ten minutes, doubling up to one hour. A successful run resets the count.
- **A model isn't chosen because it was reported as retired, but it still works.** Routing stops using a model when a provider answers that it's gone. If that was wrong, run `ck striatum fences clear --model <provider/model>`.
- **A conversation stays on a nearly full account.** Routing keeps the account while it can still serve the conversation, to reuse the prompt cache. Spread every run is the exception: it chooses again for each run. Use `/accounts/weekly_reserve_percent` or `/accounts/soft_quota_remaining_percent` to steer new conversations away from accounts earlier, and `/accounts/floors` for a limit that running conversations respect, too.
- **A workspace or project settings file has no effect.** Those files may set `/consumers/runners`, `/consumers/service_tier`, `/consumers/service_tiers` and `/model_limits` without `/model_limits/alfonsos`. Only the project file may also set `/delegated_providers`, and only delegated work uses it. Anything else in a project's file is left out, and a workspace's file with such a line is refused as a whole; `ck config status` shows which.
- **Your settings file is rejected.** Run `ck config status`: the CortexKit service names the setting at fault.
- **Routing says that the disk is full or that its database is locked.** Free some space, or close the program that holds `store.db` open. Routing tries again by itself, so you don't have to restart it.
- **A setting is refused because a name starts or ends with a space.** Names are compared exactly, so such a rule would never apply. Remove the space.
- **More detail in the logs.** Routing writes warnings and errors to its error output. Set `STRIATUM_LOG` (or `RUST_LOG`) to a level such as `info` or `debug` for more.
