# Spending requests without an estimate

These files are byte-for-byte copies from `test-vectors/budget-v1/` of the
published crate `cortexkit-role-budget` 0.1.11, which holds the `budget/v1`
contract. The two requests show the form that routing sends when it knows no
price. The refusal is what a Spending Tracker answers when a request has an
estimate that it must not have, or lacks one that it must have.
