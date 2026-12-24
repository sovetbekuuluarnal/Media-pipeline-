"""
Обзор Instagram по данным, которые уже лежат в базе (staging).
Apify не вызывается, деньги не тратятся. Тексты комментариев не выводятся.

Запуск:  python src/instagram_overview.py
"""

import os
import sys
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

SUMMARY = """
SELECT count(*), min(posted_at)::date, max(posted_at)::date,
       max(posted_at)::date - min(posted_at)::date + 1,
       count(*) FILTER (WHERE comments_count > 0),
       coalesce(sum(comments_count), 0),
       coalesce(sum(likes), 0), count(*) FILTER (WHERE likes IS NULL),
       coalesce(sum(video_views), 0), count(video_views)
FROM staging.posts
"""

BY_AUTHOR = """
SELECT coalesce(owner_username, 'неизвестно'), count(*)
FROM staging.posts GROUP BY 1 ORDER BY 2 DESC
"""

BY_WEEK = """
SELECT to_char(date_trunc('week', posted_at), 'DD.MM.YYYY'), count(*)
FROM staging.posts WHERE posted_at IS NOT NULL
GROUP BY date_trunc('week', posted_at) ORDER BY date_trunc('week', posted_at)
"""

TOP = """
SELECT comments_count, likes, posted_at::date, short_code,
       left(regexp_replace(coalesce(caption, ''), '\\s+', ' ', 'g'), 40)
FROM staging.posts WHERE comments_count > 0
ORDER BY comments_count DESC, posted_at DESC LIMIT 5
"""


def main():
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    try:
        conn = psycopg2.connect(os.getenv("PG_DSN", ""))
    except psycopg2.OperationalError as exc:
        sys.exit(f"Нет связи с базой. Запущен ли docker compose? {exc}")

    with conn, conn.cursor() as cur:
        def rows(sql):
            cur.execute(sql)
            return cur.fetchall()

        (posts, first, last, days, with_comments, shown,
         likes, hidden, views, videos) = rows(SUMMARY)[0]
        if not posts or first is None:
            sys.exit("В базе нет постов. Сначала запусти: python src/pipeline.py")
        collected = rows("SELECT count(*) FROM staging.comments")[0][0]

        print(f"Аккаунт:               {os.getenv('IG_PROFILES', '')}")
        print(f"Постов в базе:         {posts}")
        print(f"Самый старый пост:     {first}")
        print(f"Самый новый пост:      {last}")
        print(f"Частота:               {posts / days:.1f} в день, ~{posts / days * 7:.0f} в неделю, ~{posts / days * 30:.0f} в месяц")
        print(f"Посты с комментариями: {with_comments}")
        print(f"Комментариев:          Instagram показывает {shown}, собрано {collected}")
        print(f"Лайков всего:          {likes} (скрыты у {hidden} постов)")
        print(f"Просмотров видео:      {views} (есть у {videos} постов)")
        print("Авторы постов:         " + ", ".join(f"{a}: {n}" for a, n in rows(BY_AUTHOR)))
        print("Посты по неделям:      " + ", ".join(f"с {w}: {n}" for w, n in rows(BY_WEEK)))
        print("\nБольше всего комментариев:")
        for n, lk, date, code, text in rows(TOP):
            print(f"  {n:>5} комм.  {'скрыто' if lk is None else lk:>7} лайков  {date}  {code}  {text}")
    conn.close()


if __name__ == "__main__":
    main()