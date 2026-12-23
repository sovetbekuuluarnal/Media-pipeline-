-- Выполняется автоматически при первом запуске контейнера PostgreSQL.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;

-- RAW: ответы Apify как есть, без изменений. Только добавляем, никогда не меняем.
CREATE TABLE IF NOT EXISTS raw.instagram_items (
    id          BIGSERIAL PRIMARY KEY,
    source      TEXT        NOT NULL,          -- 'post' или 'comment'
    run_id      TEXT        NOT NULL,          -- ID запуска актора в Apify
    payload     JSONB       NOT NULL,          -- весь объект из Apify
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_raw_items_source_run ON raw.instagram_items (source, run_id);

-- Журнал запусков пайплайна: статус, объёмы, стоимость, ошибки.
CREATE TABLE IF NOT EXISTS raw.pipeline_runs (
    id                BIGSERIAL PRIMARY KEY,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ,
    status            TEXT        NOT NULL DEFAULT 'running',   -- running / success / failed
    posts_fetched     INTEGER     DEFAULT 0,
    comments_fetched  INTEGER     DEFAULT 0,
    cost_usd          NUMERIC(10, 4) DEFAULT 0,
    apify_run_ids     TEXT[]      DEFAULT '{}',
    error_message     TEXT
);

-- STAGING: очищенные таблицы, которые строятся из raw.
CREATE TABLE IF NOT EXISTS staging.posts (
    post_url        TEXT PRIMARY KEY,
    short_code      TEXT,
    owner_username  TEXT,          -- аккаунт бренда, не частное лицо
    type            TEXT,
    caption         TEXT,
    likes           INTEGER,       -- NULL, если лайки скрыты (Instagram отдаёт -1)
    comments_count  INTEGER,
    video_views     BIGINT,
    posted_at       TIMESTAMPTZ,
    comments_count_at_fetch INTEGER,
    comments_fetched_at     TIMESTAMPTZ,
    first_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.comments (
    comment_id     TEXT PRIMARY KEY,
    post_url       TEXT,
    author_hash    TEXT,           -- хэш ника с солью, сам ник не хранится
    text           TEXT,
    likes          INTEGER,
    commented_at   TIMESTAMPTZ,
    first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_comments_post_url ON staging.comments (post_url);
