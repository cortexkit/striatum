-- Caller JSON in existing observations cannot establish router provenance.
ALTER TABLE account_observation ADD COLUMN run_only_billing_refusal INTEGER;

CREATE INDEX account_observation_run_only_billing_refusal
  ON account_observation (principal)
  WHERE kind = 'credential_refused' AND bound = 0 AND admission_id IS NULL
    AND run_only_billing_refusal IS 1;
