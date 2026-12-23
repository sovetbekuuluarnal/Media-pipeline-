-- raw.instagram_items (source = 'post')  →  staging.posts
-- Параметр run_ids = список ID запусков Apify; NULL = перестроить из всего raw.

INSERT INTO staging.posts (
    post_url, short_code, owner_username, type, caption,
    likes, comments_count, video_views, posted_at
)
SELECT DISTINCT ON (payload->>'url')
    payload->>'url',
    payload->>'shortCode',
    payload->>'ownerUsername',
    payload->>'type',
    payload->>'caption',
    CASE WHEN (payload->>'likesCount')::numeric >= 0
         THEN (payload->>'likesCount')::numeric::int END,
    (payload->>'commentsCount')::numeric::int,
    (payload->>'videoViewCount')::numeric::bigint,
    (payload->>'timestamp')::timestamptz
FROM raw.instagram_items
WHERE source = 'post'
  AND payload->>'url' IS NOT NULL
  AND (%(run_ids)s::text[] IS NULL OR run_id = ANY(%(run_ids)s::text[]))
ORDER BY payload->>'url', loaded_at DESC, id DESC
ON CONFLICT (post_url) DO UPDATE SET
    caption        = EXCLUDED.caption,
    likes          = EXCLUDED.likes,
    comments_count = EXCLUDED.comments_count,
    video_views    = EXCLUDED.video_views,
    updated_at     = now();
