-- raw.instagram_items (source = 'comment')  →  staging.comments
-- Ник автора заменяется на хэш с секретной солью: sha256(salt || username).
-- Параметр run_ids = список ID запусков Apify; NULL = перестроить из всего raw.

INSERT INTO staging.comments (
    comment_id, post_url, author_hash, text, likes, commented_at
)
SELECT DISTINCT ON (payload->>'id')
    payload->>'id',
    payload->>'postUrl',
    CASE WHEN payload->>'ownerUsername' IS NOT NULL
         THEN left(encode(sha256(convert_to(%(salt)s || (payload->>'ownerUsername'), 'UTF8')), 'hex'), 16)
    END,
    payload->>'text',
    (payload->>'likesCount')::numeric::int,
    (payload->>'timestamp')::timestamptz
FROM raw.instagram_items
WHERE source = 'comment'
  AND payload->>'id' IS NOT NULL
  AND (%(run_ids)s::text[] IS NULL OR run_id = ANY(%(run_ids)s::text[]))
ORDER BY payload->>'id', loaded_at DESC, id DESC
ON CONFLICT (comment_id) DO UPDATE SET
    likes = EXCLUDED.likes;
