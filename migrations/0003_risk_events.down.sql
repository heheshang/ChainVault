-- rollback for 0003_risk_events
DROP TRIGGER IF EXISTS trg_risk_events_no_rewrite ON risk_events;
DROP FUNCTION IF EXISTS risk_events_no_rewrite();
DROP TABLE IF EXISTS risk_events;
