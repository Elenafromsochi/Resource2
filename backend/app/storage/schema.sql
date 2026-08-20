CREATE TABLE IF NOT EXISTS channels (
    id BIGINT PRIMARY KEY,
    username TEXT,
    title TEXT NOT NULL,
    channel_type TEXT NOT NULL,
    link TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS users (
    id BIGINT PRIMARY KEY,
    username TEXT,
    first_name TEXT,
    last_name TEXT,
    bio TEXT,
    photo TEXT,
    conclusion JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS prompts (
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    text TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS messages (
    channel_id BIGINT NOT NULL,
    message_id BIGINT NOT NULL,
    detail JSONB NOT NULL,
    date TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (channel_id, message_id)
);

ALTER TABLE messages ADD COLUMN IF NOT EXISTS date TIMESTAMPTZ;
UPDATE messages
SET date = (detail->>'date')::TIMESTAMPTZ
WHERE date IS NULL;

CREATE OR REPLACE FUNCTION messages_set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.detail IS DISTINCT FROM OLD.detail THEN
        NEW.updated_at = NOW();
    ELSE
        NEW.updated_at = OLD.updated_at;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_messages_set_updated_at ON messages;
CREATE TRIGGER trg_messages_set_updated_at
BEFORE UPDATE ON messages
FOR EACH ROW
EXECUTE FUNCTION messages_set_updated_at();

CREATE INDEX IF NOT EXISTS idx_messages_channel_id ON messages (channel_id);
CREATE INDEX IF NOT EXISTS idx_messages_channel_date ON messages (channel_id, date);

ALTER TABLE users DROP COLUMN IF EXISTS messages_count;
ALTER TABLE users ADD COLUMN IF NOT EXISTS conclusion JSONB;
DROP INDEX IF EXISTS idx_users_activity;
DROP TABLE IF EXISTS channel_users;
DROP TABLE IF EXISTS migrations;

-- LETS (Local Exchange Trading System) resource exchange.

CREATE TABLE IF NOT EXISTS lets_members (
    id BIGSERIAL PRIMARY KEY,
    telegram_user_id BIGINT,
    name TEXT NOT NULL,
    contact TEXT,
    bio TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lets_members_telegram_user_id
    ON lets_members (telegram_user_id);

CREATE TABLE IF NOT EXISTS lets_offers (
    id BIGSERIAL PRIMARY KEY,
    member_id BIGINT NOT NULL REFERENCES lets_members (id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    description TEXT,
    category TEXT,
    price NUMERIC(12, 2),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lets_offers_member_id ON lets_offers (member_id);
CREATE INDEX IF NOT EXISTS idx_lets_offers_category ON lets_offers (category);

CREATE TABLE IF NOT EXISTS lets_wants (
    id BIGSERIAL PRIMARY KEY,
    member_id BIGINT NOT NULL REFERENCES lets_members (id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    description TEXT,
    category TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lets_wants_member_id ON lets_wants (member_id);
CREATE INDEX IF NOT EXISTS idx_lets_wants_category ON lets_wants (category);

CREATE TABLE IF NOT EXISTS lets_transactions (
    id BIGSERIAL PRIMARY KEY,
    from_member_id BIGINT NOT NULL REFERENCES lets_members (id) ON DELETE RESTRICT,
    to_member_id BIGINT NOT NULL REFERENCES lets_members (id) ON DELETE RESTRICT,
    amount NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    description TEXT,
    offer_id BIGINT REFERENCES lets_offers (id) ON DELETE SET NULL,
    want_id BIGINT REFERENCES lets_wants (id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT lets_transactions_distinct_members CHECK (from_member_id <> to_member_id)
);

CREATE INDEX IF NOT EXISTS idx_lets_transactions_from_member_id
    ON lets_transactions (from_member_id);
CREATE INDEX IF NOT EXISTS idx_lets_transactions_to_member_id
    ON lets_transactions (to_member_id);
