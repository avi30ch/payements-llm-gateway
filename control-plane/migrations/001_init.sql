CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS merchants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    webhook_url TEXT NOT NULL DEFAULT '',
    webhook_secret TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id UUID NOT NULL REFERENCES merchants(id) ON DELETE CASCADE,
    name TEXT NOT NULL DEFAULT 'default',
    key_hash TEXT NOT NULL UNIQUE,
    key_prefix TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'revoked')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS api_keys_merchant_id_idx ON api_keys (merchant_id);

CREATE TABLE IF NOT EXISTS merchant_limits (
    merchant_id UUID PRIMARY KEY REFERENCES merchants(id) ON DELETE CASCADE,
    algorithm TEXT NOT NULL CHECK (algorithm IN ('token_bucket', 'sliding_window')),
    limit_count INTEGER NOT NULL CHECK (limit_count > 0),
    window_seconds INTEGER NOT NULL CHECK (window_seconds > 0),
    burst INTEGER NOT NULL CHECK (burst > 0),
    refill_rate DOUBLE PRECISION NOT NULL CHECK (refill_rate > 0),
    spend_limit_cents BIGINT NOT NULL CHECK (spend_limit_cents > 0),
    spend_window_seconds INTEGER NOT NULL CHECK (spend_window_seconds > 0),
    velocity_limit INTEGER NOT NULL CHECK (velocity_limit > 0),
    velocity_window_seconds INTEGER NOT NULL CHECK (velocity_window_seconds > 0),
    fraud_flag_zscore DOUBLE PRECISION NOT NULL DEFAULT 3.0,
    fraud_block_zscore DOUBLE PRECISION NOT NULL DEFAULT 4.5,
    fraud_card_flag INTEGER NOT NULL DEFAULT 5,
    fraud_card_block INTEGER NOT NULL DEFAULT 8,
    fraud_velocity_flag INTEGER NOT NULL DEFAULT 25,
    fraud_velocity_block INTEGER NOT NULL DEFAULT 40,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS alerts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id UUID NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('flag', 'block')),
    rule TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS alerts_merchant_created_idx ON alerts (merchant_id, created_at DESC);
