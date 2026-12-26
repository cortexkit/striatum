//! The evidence package ceiling for a panel, derived from the seats that read it.
//!
//! A consult's evidence package is sent whole to every seat, so it must fit the
//! selected seat with the smallest context window. A model whose ceiling is too
//! small gets no seat; the budget itself never grows. For each seat the ceiling is
//!
//! ```text
//! (context_window - output_ceiling - SEAT_PROMPT_RESERVE_TOKENS) / 2
//! ```
//!
//! and the consult takes the smallest over its seats. The output ceiling and the
//! prompt reserve are spent on every send regardless of the package. Halving what
//! remains gives the panel's own discussion (every other member's prior-round
//! verdict, the answers to the round's evidence requests, the correction digest)
//! as much room as the package itself, so a seat holds the package plus a full
//! round of discussion with margin. For current frontier windows (500k to 1M
//! tokens) that is roughly 200k to 450k tokens of package.

use serde::{Deserialize, Serialize};

/// Tokens a seat's prompt spends outside the evidence package: the member role
/// material, the verdict contract, the consult prompt and the correction digest.
pub const SEAT_PROMPT_RESERVE_TOKENS: u64 = 16_000;
/// Window assumed for a seat whose catalog fact carries none. It is deliberately
/// small so an unknown model can shrink the package but never overfill a seat.
pub const UNKNOWN_SEAT_CONTEXT_WINDOW_TOKENS: u64 = 128_000;
/// The output limit Broca itself applies to a route whose catalog output limit is
/// unknown: missing, or a placeholder at least as large as the context window
/// (Broca 0.3.125). Routing uses the value only where it has to assume an output
/// size, such as reserving output room when sizing an evidence package.
pub const BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS: u64 = 32_000;
/// Output room assumed for a seat whose catalog fact carries no output ceiling:
/// the same figure Broca falls back to for that seat.
pub const UNKNOWN_SEAT_OUTPUT_TOKENS: u64 = BROCA_UNKNOWN_OUTPUT_FALLBACK_TOKENS;
/// Output room reserved for one seat when sizing the evidence package. Only the
/// package budget uses it; it never caps what a seat is sent, which is the route's
/// own catalog limit. Some catalog rows carry a placeholder output limit equal to
/// the context window (grok-4.7: 500,000/500,000) that would leave no room for any
/// package, so the reserve is bounded.
pub const PACKAGE_OUTPUT_RESERVE_TOKENS: u64 = 64_000;

/// A package ceiling and the seat whose window set it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PackageCeiling {
    pub tokens: usize,
    /// The seat whose window set the ceiling.
    pub route_key: String,
    pub context_window: u64,
    /// False when the seat's catalog fact had no window and the conservative
    /// default stood in for it.
    pub context_window_known: bool,
}

/// The ceiling one seat can hold.
pub fn seat_package_ceiling(
    route_key: &str,
    context_window: Option<u64>,
    max_output_tokens: Option<u64>,
) -> PackageCeiling {
    let known = context_window.filter(|window| *window > 0);
    let window = known.unwrap_or(UNKNOWN_SEAT_CONTEXT_WINDOW_TOKENS);
    let output = max_output_tokens
        .unwrap_or(UNKNOWN_SEAT_OUTPUT_TOKENS)
        .min(PACKAGE_OUTPUT_RESERVE_TOKENS);
    let tokens = window
        .saturating_sub(output)
        .saturating_sub(SEAT_PROMPT_RESERVE_TOKENS)
        / 2;
    PackageCeiling {
        tokens: usize::try_from(tokens).unwrap_or(usize::MAX),
        route_key: route_key.to_string(),
        context_window: window,
        context_window_known: known.is_some(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seat_ceiling_halves_what_the_output_and_prompt_leave() {
        let ceiling = seat_package_ceiling("xai/grok-4.7", Some(500_000), Some(64_000));
        assert_eq!(ceiling.tokens, (500_000 - 64_000 - 16_000) / 2);
        assert!(ceiling.context_window_known);
    }

    #[test]
    fn a_placeholder_output_ceiling_equal_to_the_window_still_leaves_room() {
        // grok-4.7's catalog row carries output 500,000 on a 500,000 window; the
        // package reserves a bounded 64,000 for output rather than the placeholder.
        let ceiling = seat_package_ceiling("xai/grok-4.7", Some(500_000), Some(500_000));
        assert_eq!(ceiling.tokens, (500_000 - 64_000 - 16_000) / 2);
    }

    #[test]
    fn an_unknown_window_falls_back_to_the_conservative_default() {
        let ceiling = seat_package_ceiling("new/model", None, None);
        assert_eq!(ceiling.context_window, UNKNOWN_SEAT_CONTEXT_WINDOW_TOKENS);
        assert!(!ceiling.context_window_known);
        assert_eq!(ceiling.tokens, (128_000 - 32_000 - 16_000) / 2);
    }
}
