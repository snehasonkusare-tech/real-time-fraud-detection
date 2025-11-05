CREATE TABLE IF NOT EXISTS fraud_alerts (
  id BIGSERIAL PRIMARY KEY,
  ts TIMESTAMP NOT NULL,
  user_id BIGINT,
  merchant_id BIGINT,
  amount DOUBLE PRECISION,
  score DOUBLE PRECISION,
  reason TEXT,
  payload_json JSONB
);
