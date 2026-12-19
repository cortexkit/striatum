# Pools the provider doesn't measure

Status: direction approved by Ufuk (19 Dec, on ask_70ca821185bcf6be). The wire shape below is mine, for reader checks.

## The case

Google Workspace (enterprise) Antigravity logins have quota, but Google reports no per-user usage for them. Both `retrieveUserQuotaSummary` and `retrieveUserQuota` answer 2xx with no usable buckets. The summary names two groups:
- **"Gemini Models":** "Your Gemini usage draws from your quota, with optional pay-as-you-go overages managed by your administrator."
- **"Third-Party Models":** "Not included in base quota. Usage is billed pay-as-you-go."

agy shows nothing for such accounts either. Today insula publishes `decode_failed`, which is wrong: nothing failed to decode.

## Wire

`Usage` gains `unmetered_pools: Option<Vec<UnmeteredPool>>`, serialized `unmeteredPools` and omitted when empty.

```
UnmeteredPool {
    id: String,             // stable id, same naming as extra windows ("gemini", "3p")
    title: Option<String>,  // display name ("Gemini Models")
    charge: String,         // open vocabulary: "included" | "pay_as_you_go"
    model_scope: Option<String>, // as on RateWindow: "all" | "subset"
}
```

- **`included`:** the account has an allowance for this pool, but the provider doesn't say how much is used. It is not 0% and not 100%.
- **`pay_as_you_go`:** every request on this pool costs money beyond the plan.
- An unknown `charge` value decodes intact. A reader treats it like `pay_as_you_go`, the cautious side.
- An entry with `unmeteredPools` and no windows is a serving entry: no `errorClass`, `fetchedAt` set, and it counts toward `completeProviders` like any reading.

## Readers

- **Apps (phone, desktop, `ck quota`):** show each unmetered pool as "Quota unknown" (included) or "Pay as you go". The row is not a "no plan" row, so it stays visible.
- **Routing:** an `included` pool counts as full headroom until routing's own exhaustion record for that account and pool says otherwise. It then waits and retries, under rules that are routing's. A `pay_as_you_go` pool is never chosen automatically; an operator override can still pick it.
- **Spending Tracker:** no window means no utilization sample. It must not count an unmetered pool as 0% used.

## insula

Antigravity publishes `unmeteredPools` when the summary's groups have no buckets: Gemini → `included`, third-party → `pay_as_you_go`. A group is mapped by its id/name only to these two kinds; any other bucketless group stays unreported. Nothing else changes for accounts that report windows.
