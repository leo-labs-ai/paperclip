-- ANALYZE evaluates an extended-statistics expression for every sampled row. On
-- heartbeat_runs that detoasts each large result_json and keeps it until the
-- sample is done, so ANALYZE grew past 1.4 GB and was OOM-killed (HOM-1243).
-- The partial index heartbeat_runs_native_unpresented_response_idx carries the
-- same predicate, so the unpresented-response query does not need these stats.
DROP STATISTICS IF EXISTS "heartbeat_runs_native_response_selection_stats";
