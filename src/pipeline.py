import argparse
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
from apify_client import ApifyClient
from dotenv import load_dotenv
from psycopg2.extras import Json, execute_values

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = PROJECT_ROOT / "sql"
LOG_DIR = PROJECT_ROOT / "logs"

POSTS_ACTOR = "apify/instagram-post-scraper"
COMMENTS_ACTOR = "apify/instagram-comment-scraper"

MAX_ATTEMPTS = 3          # сколько раз пробовать запустить актор
RETRY_BASE_SECONDS = 20   # пауза перед повтором: 20 с, потом 40 с
COST_POLL_ATTEMPTS = 6    # Apify досчитывает стоимость с задержкой: спрашиваем до 6 раз
COST_POLL_SECONDS = 5     # с паузой 5 с (максимум ~30 с ожидания)

log = logging.getLogger("pipeline")


# ---------------------------------------------------------------- настройка

def setup_logging():
    """Логи пишутся и в терминал, и в файл logs/pipeline.log."""
    LOG_DIR.mkdir(exist_ok=True)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S")
    for handler in (logging.StreamHandler(sys.stdout),
                    logging.FileHandler(LOG_DIR / "pipeline.log", encoding="utf-8")):
        handler.setFormatter(fmt)
        log.addHandler(handler)
    log.setLevel(logging.INFO)


def load_config():
    """Читает .env и проверяет, что всё обязательное заполнено."""
    load_dotenv(PROJECT_ROOT / ".env")
    cfg = {
        "apify_token": os.getenv("APIFY_TOKEN", ""),
        "pg_dsn": os.getenv("PG_DSN", ""),
        "hash_salt": os.getenv("HASH_SALT", ""),
        "profiles": [p.strip() for p in os.getenv("IG_PROFILES", "").split(",") if p.strip()],
        "posts_limit": int(os.getenv("POSTS_LIMIT", "30")),
        "comments_limit": int(os.getenv("COMMENTS_LIMIT", "50")),
        "first_run_days": int(os.getenv("FIRST_RUN_DAYS", "14")),
        "lookback_days": int(os.getenv("LOOKBACK_DAYS", "3")),
    }
    missing = [k for k in ("apify_token", "pg_dsn", "hash_salt") if not cfg[k]]
    if not cfg["profiles"]:
        missing.append("profiles (IG_PROFILES)")
    if missing:
        sys.exit(f"В .env не заполнено: {', '.join(missing)}. Смотри .env.example")
    return cfg


def read_sql(name):
    return (SQL_DIR / name).read_text(encoding="utf-8")


# ---------------------------------------------------------------- Apify

def run_actor(client, actor_id, run_input):
    """
    Запускает актор и ждёт результата. При сбое повторяет до MAX_ATTEMPTS раз.
    Возвращает (run_id, dataset_id, items).
    """
    last_error = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            log.info("Запуск %s (попытка %d/%d), input=%s", actor_id, attempt, MAX_ATTEMPTS, run_input)
            run = client.actor(actor_id).call(run_input=run_input)
            if run is None:
                raise RuntimeError("Apify не вернул информацию о запуске")
            if run.get("status") != "SUCCEEDED":
                raise RuntimeError(f"Статус запуска: {run.get('status')}")

            items = list(client.dataset(run["defaultDatasetId"]).iterate_items())
            log.info("%s: получено %d записей", actor_id, len(items))
            return run["id"], run["defaultDatasetId"], items

        except Exception as exc:  # сеть, лимиты Apify, упавший актор
            last_error = exc
            log.warning("Ошибка %s: %s", actor_id, exc)
            if attempt < MAX_ATTEMPTS:
                pause = RETRY_BASE_SECONDS * attempt
                log.info("Повтор через %d с...", pause)
                time.sleep(pause)

    raise RuntimeError(f"{actor_id} не удалось запустить за {MAX_ATTEMPTS} попытки: {last_error}")


def get_final_cost(client, run_id):
    """
    Точная стоимость запуска.
    Apify досчитывает usageTotalUsd через несколько секунд после окончания запуска,
    поэтому сразу после .call() там часто ноль. Перезапрашиваем, пока не появится.
    """
    cost = 0.0
    for attempt in range(1, COST_POLL_ATTEMPTS + 1):
        run = client.run(run_id).get() or {}
        cost = float(run.get("usageTotalUsd") or 0)
        if cost > 0:
            break
        if attempt < COST_POLL_ATTEMPTS:
            time.sleep(COST_POLL_SECONDS)
    if cost == 0:
        log.warning("Стоимость запуска %s пока не посчитана Apify — записываю 0, проверь в консоли", run_id)
    log.info("Стоимость запуска %s: $%.4f", run_id, cost)
    return cost


def delete_apify_dataset(client, dataset_id):
    """
    Удаляет результаты запуска из облака Apify (правило 9: данные с никами
    не храним во внешнем сервисе дольше, чем нужно). Вызывается ТОЛЬКО после
    того, как данные сохранены в raw. Ошибка удаления не валит пайплайн.
    """
    try:
        client.dataset(dataset_id).delete()
        log.info("Apify: датасет %s удалён из облака", dataset_id)
    except Exception as exc:
        log.warning("Apify: не удалось удалить датасет %s: %s", dataset_id, exc)


# ---------------------------------------------------------------- база данных

def save_raw(conn, source, run_id, items):
    """Сохраняет ответ Apify в raw как есть и сразу фиксирует (commit)."""
    if not items:
        return 0
    with conn.cursor() as cur:
        execute_values(
            cur,
            "INSERT INTO raw.instagram_items (source, run_id, payload) VALUES %s",
            [(source, run_id, Json(item)) for item in items],
        )
    conn.commit()
    log.info("raw: сохранено %d записей (%s, run %s)", len(items), source, run_id)
    return len(items)


def transform(conn, sql_file, run_ids, salt):
    """Раскладывает raw по staging-таблице. run_ids=None — перестроить из всего raw."""
    with conn.cursor() as cur:
        cur.execute(read_sql(sql_file), {"run_ids": run_ids, "salt": salt})
        affected = cur.rowcount
    conn.commit()
    log.info("%s: вставлено/обновлено строк: %d", sql_file, affected)


def posts_newer_than(conn, profile, cfg):
    """
    Инкрементальность для постов.
    Первый запуск: посты за FIRST_RUN_DAYS дней.
    Далее: от самого свежего поста в базе минус LOOKBACK_DAYS
    (небольшое перекрытие, чтобы обновить лайки и число комментариев).
    """
    with conn.cursor() as cur:
        cur.execute("SELECT max(posted_at) FROM staging.posts WHERE owner_username = %s", (profile,))
        latest = cur.fetchone()[0]
    if latest is None:
        since = datetime.now(timezone.utc) - timedelta(days=cfg["first_run_days"])
        log.info("%s: данных ещё нет — первый запуск, берём посты с %s", profile, since.date())
    else:
        since = latest - timedelta(days=cfg["lookback_days"])
        log.info("%s: последний пост в базе %s — берём посты с %s", profile, latest.date(), since.date())
    return since.strftime("%Y-%m-%d")


def posts_needing_comments(conn, post_run_ids):
    """
    Инкрементальность для комментариев.
    Берём посты из текущего запуска, у которых число комментариев выросло
    с момента прошлого сбора (или комментарии ещё ни разу не собирались).
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT post_url
            FROM staging.posts
            WHERE post_url IN (
                SELECT payload->>'url' FROM raw.instagram_items
                WHERE source = 'post' AND run_id = ANY(%s)
            )
              AND coalesce(comments_count, 0) > 0
              AND coalesce(comments_count, 0) > coalesce(comments_count_at_fetch, -1)
            """,
            (post_run_ids,),
        )
        return [row[0] for row in cur.fetchall()]


def mark_comments_fetched(conn, urls):
    """Запоминаем, сколько комментариев было у поста в момент сбора."""
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE staging.posts
            SET comments_count_at_fetch = comments_count,
                comments_fetched_at     = now()
            WHERE post_url = ANY(%s)
            """,
            (urls,),
        )
    conn.commit()


def check_data_quality(conn):
    """
    Простые проверки качества данных после загрузки.
    Не останавливают пайплайн, а пишут предупреждения в лог.
    """
    checks = {
        "посты без даты публикации":
            "SELECT count(*) FROM staging.posts WHERE posted_at IS NULL",
        "посты с отрицательными счётчиками":
            "SELECT count(*) FROM staging.posts WHERE comments_count < 0 OR likes < 0",
        "комментарии без поста в staging.posts (сироты)":
            """SELECT count(*) FROM staging.comments c
               LEFT JOIN staging.posts p ON p.post_url = c.post_url
               WHERE p.post_url IS NULL""",
        "комментарии с датой из будущего":
            "SELECT count(*) FROM staging.comments WHERE commented_at > now() + interval '1 hour'",
        "комментарии с пустым текстом":
            "SELECT count(*) FROM staging.comments WHERE coalesce(trim(text), '') = ''",
    }
    problems = 0
    with conn.cursor() as cur:
        for name, sql in checks.items():
            cur.execute(sql)
            n = cur.fetchone()[0]
            if n:
                problems += n
                log.warning("Качество данных: %s — %d", name, n)
    if problems == 0:
        log.info("Качество данных: все проверки пройдены")
    return problems


def start_run(conn):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO raw.pipeline_runs DEFAULT VALUES RETURNING id")
        run_row_id = cur.fetchone()[0]
    conn.commit()
    return run_row_id


def finish_run(conn, run_row_id, status, stats, error=None):
    conn.rollback()  # на случай, если транзакция осталась в состоянии ошибки
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE raw.pipeline_runs
            SET finished_at = now(), status = %s, posts_fetched = %s, comments_fetched = %s,
                cost_usd = %s, apify_run_ids = %s, error_message = %s
            WHERE id = %s
            """,
            (status, stats["posts"], stats["comments"], round(stats["cost"], 4),
             stats["run_ids"], error, run_row_id),
        )
    conn.commit()


# ---------------------------------------------------------------- основной сценарий

def run_pipeline(conn, cfg):
    client = ApifyClient(cfg["apify_token"])
    stats = {"posts": 0, "comments": 0, "cost": 0.0, "run_ids": []}
    run_row_id = start_run(conn)
    log.info("=== Запуск пайплайна #%d, профили: %s ===", run_row_id, cfg["profiles"])

    try:
        # 1. Посты: по одному запуску на профиль, только новые + окно пересбора
        post_run_ids = []
        for profile in cfg["profiles"]:
            run_input = {
                "username": [profile],
                "resultsLimit": cfg["posts_limit"],
                "onlyPostsNewerThan": posts_newer_than(conn, profile, cfg),
            }
            run_id, dataset_id, items = run_actor(client, POSTS_ACTOR, run_input)
            stats["posts"] += save_raw(conn, "post", run_id, items)
            delete_apify_dataset(client, dataset_id)
            stats["cost"] += get_final_cost(client, run_id)
            stats["run_ids"].append(run_id)
            post_run_ids.append(run_id)

        transform(conn, "transform_posts.sql", post_run_ids, cfg["hash_salt"])

        # 2. Комментарии: только к постам, где появились новые
        urls = posts_needing_comments(conn, post_run_ids)
        log.info("Постов с новыми комментариями: %d", len(urls))

        if urls:
            run_input = {"directUrls": urls, "resultsLimit": cfg["comments_limit"]}
            run_id, dataset_id, items = run_actor(client, COMMENTS_ACTOR, run_input)
            stats["comments"] += save_raw(conn, "comment", run_id, items)
            delete_apify_dataset(client, dataset_id)
            stats["cost"] += get_final_cost(client, run_id)
            stats["run_ids"].append(run_id)
            transform(conn, "transform_comments.sql", [run_id], cfg["hash_salt"])
            mark_comments_fetched(conn, urls)

        check_data_quality(conn)
        finish_run(conn, run_row_id, "success", stats)
        log.info("=== Готово: постов %d, комментариев %d, стоимость $%.4f ===",
                 stats["posts"], stats["comments"], stats["cost"])

    except Exception as exc:
        log.exception("Пайплайн упал: %s", exc)
        finish_run(conn, run_row_id, "failed", stats, error=str(exc))
        raise


def rebuild_staging(conn, cfg):
    """Перестраивает staging из всего raw. Apify не вызывается, деньги не тратятся."""
    log.info("=== Перестройка staging из raw ===")
    transform(conn, "transform_posts.sql", None, cfg["hash_salt"])
    transform(conn, "transform_comments.sql", None, cfg["hash_salt"])
    check_data_quality(conn)
    log.info("=== Готово ===")


def main():
    parser = argparse.ArgumentParser(description="Social Media Listening: Instagram → PostgreSQL")
    parser.add_argument("--rebuild", action="store_true",
                        help="перестроить staging из raw без обращения к Apify")
    args = parser.parse_args()

    setup_logging()
    cfg = load_config()

    try:
        conn = psycopg2.connect(cfg["pg_dsn"])
    except psycopg2.OperationalError as exc:
        log.error("Не удалось подключиться к PostgreSQL. Запущен ли docker compose? %s", exc)
        sys.exit(1)

    try:
        if args.rebuild:
            rebuild_staging(conn, cfg)
        else:
            run_pipeline(conn, cfg)
    except Exception:
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()