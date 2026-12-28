-- The started-run index cannot find the final close of a run.
CREATE INDEX account_admission_by_run
  ON account_admission (principal, run_id)
  WHERE run_id IS NOT NULL;

-- Match the loader's marker predicate, including damaged marked rows.
CREATE INDEX account_continue_billing_by_run
  ON account_continue (principal, run_id)
  WHERE CASE WHEN json_valid(request_json)
             THEN json_type(request_json,'$.routing_billing') IS NOT NULL
             ELSE instr(request_json, '"routing_billing":') > 0 END;

-- The observation's admission may have been pruned before the run closed.
CREATE INDEX account_observation_signed_out_by_run
  ON account_observation (principal,
    CASE WHEN json_valid(observation_json) THEN json_extract(observation_json,'$.run_id') END)
  WHERE kind = 'signed_out' AND bound = 1 AND admission_id IS NOT NULL;
