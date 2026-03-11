-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS player_ratings (
    user_id      UUID PRIMARY KEY,
    rating       INT NOT NULL DEFAULT 1200,
    games_played INT NOT NULL DEFAULT 0,
    wins         INT NOT NULL DEFAULT 0,
    losses       INT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_player_ratings_rating ON player_ratings (rating DESC);

CREATE TABLE IF NOT EXISTS rating_history (
    id         BIGSERIAL PRIMARY KEY,
    match_id   UUID NOT NULL,
    user_id    UUID NOT NULL,
    old_rating INT NOT NULL,
    new_rating INT NOT NULL,
    delta      INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_rating_history_user
    ON rating_history (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS processed_events (
    consumer    TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer, event_id)
);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS processed_events;
DROP TABLE IF EXISTS rating_history;
DROP TABLE IF EXISTS player_ratings;
-- +goose StatementEnd
