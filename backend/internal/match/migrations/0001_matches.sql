-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS matches (
    id                   UUID PRIMARY KEY,
    creator_id           UUID NOT NULL,
    format               SMALLINT NOT NULL,
    status               SMALLINT NOT NULL,
    team_a_player_ids    UUID[] NOT NULL DEFAULT '{}',
    team_b_player_ids    UUID[] NOT NULL DEFAULT '{}',
    team_a_score         INT NOT NULL DEFAULT 0,
    team_b_score         INT NOT NULL DEFAULT 0,
    submitted_by_user_id UUID,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at         TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_matches_creator ON matches (creator_id);
CREATE INDEX IF NOT EXISTS idx_matches_status  ON matches (status);
CREATE INDEX IF NOT EXISTS idx_matches_team_a  ON matches USING GIN (team_a_player_ids);
CREATE INDEX IF NOT EXISTS idx_matches_team_b  ON matches USING GIN (team_b_player_ids);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS matches;
-- +goose StatementEnd
