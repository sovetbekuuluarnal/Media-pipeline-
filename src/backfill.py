"""
Разовый сбор истории Instagram с лимитом расходов (согласован с куратором).
Тратит не больше BUDGET_SHARE месячных кредитов Apify, остальное — запас на демо.

    python src/backfill.py                  # показать план, ничего не тратить
    python src/backfill.py --run            # собрать посты и комментарии
    python src/backfill.py --run --comments-only   # продолжить с комментариев
"""

import argparse
import sys
from decimal import Decimal

import psycopg2
from apify_client import ApifyClient

import pipeline as p

PLAN_USD = 5.0            # кредиты бесплатного плана в месяц
BUDGET_SHARE = 0.80       # какую долю кредитов можно потратить всего за месяц
PRICE = 0.0026            # цена одной записи (измерена на первых запусках), с запасом
COMMENTS_PER_POST = 4     # в среднем собранных комментариев на пост
MAX_PER_POST = 15         # потолок бесплатного плана
MAX_RECORDS = 1500        # согласованный объём: посты + комментарии
BATCH = 10                # постов в одной пачке комментариев
OLDEST_DATE = "2026-10-24"


def collect(client, conn, stats, actor, source, run_input, budget_left):
    """Один запуск актора. Сохраняет всё, что пришло, даже если запуск оборвался."""
    run = client.actor(actor).call(
        run_input=run_input,
        max_total_charge_usd=Decimal(str(round(budget_left, 2))),
        logger=None,
    )
    if run is None:
        raise RuntimeError("Apify не вернул информацию о запуске")
    items = list(client.dataset(run["defaultDatasetId"]).iterate_items())
    saved = p.save_raw(conn, source, run["id"], items)
    p.delete_apify_dataset(client, run["defaultDatasetId"])
    # если Apify ещё не досчитал цену, берём оценку, чтобы не выйти за лимит
    cost = max(p.get_final_cost(client, run["id"]), saved * PRICE)
    stats["cost"] += cost
    stats["run_ids"].append(run["id"])
    stats["posts" if source == "post" else "comments"] += saved
    if run.get("status") != "SUCCEEDED":
        raise RuntimeError(f"Запуск {run['id']} завершился со статусом {run.get('status')}")
    return run["id"], saved


def posts_without_comments(conn):
    """Посты, у которых комментарии есть, но ещё не собраны. Сначала новые."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT post_url FROM staging.posts
            WHERE coalesce(comments_count, 0) > coalesce(comments_count_at_fetch, 0)
            ORDER BY posted_at DESC NULLS LAST""")
        return [r[0] for r in cur.fetchall()]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", action="store_true", help="запустить сбор (тратит кредиты)")
    parser.add_argument("--comments-only", action="store_true", help="не собирать посты заново")
    args = parser.parse_args()

    p.setup_logging()
    cfg = p.load_config()
    client = ApifyClient(cfg["apify_token"])
    account = client.user().limits()
    if not account:
        sys.exit("Apify не отдал данные о балансе — запуск отменён")
    used = float(account["current"]["monthlyUsageUsd"])
    plan = min(PLAN_USD, float(account["limits"]["maxMonthlyUsageUsd"]))
    budget = plan * BUDGET_SHARE - used
    n_posts = min(int(budget / (PRICE * (1 + COMMENTS_PER_POST))),
                  MAX_RECORDS // (1 + COMMENTS_PER_POST))

    print(f"Кредитов в месяц: ${plan:.2f}, уже потрачено: ${used:.2f}")
    print(f"Можно потратить сейчас: ${max(budget, 0):.2f}, запас на демо: ${plan * (1 - BUDGET_SHARE):.2f}")
    print(f"Новый цикл Apify начнётся после: {account['monthlyUsageCycle']['endAt']}")
    print(f"План: до {max(n_posts, 0)} постов, затем комментарии к ним, пока хватает лимита")
    if budget < 0.1:
        sys.exit("Лимит уже исчерпан — запуск отменён")
    if not args.run:
        print("Это только план, ничего не потрачено. Запуск: python src/backfill.py --run")
        return

    conn = psycopg2.connect(cfg["pg_dsn"])
    stats = {"posts": 0, "comments": 0, "cost": 0.0, "run_ids": []}
    row_id = p.start_run(conn)
    try:
        if not args.comments_only:
            p.log.info("Собираю до %d постов...", n_posts)
            run_id, _ = collect(client, conn, stats, p.POSTS_ACTOR, "post",
                                {"username": cfg["profiles"][:1], "resultsLimit": n_posts,
                                 "onlyPostsNewerThan": OLDEST_DATE}, budget)
            p.transform(conn, "transform_posts.sql", [run_id], cfg["hash_salt"])

        queue = posts_without_comments(conn)
        p.log.info("Постов, к которым нужны комментарии: %d", len(queue))
        while queue:
            left = budget - stats["cost"]
            room = MAX_RECORDS - stats["posts"] - stats["comments"]
            # берём столько постов, сколько оплатим даже в худшем случае (по 15 комментариев)
            size = min(BATCH, int(left / (PRICE * MAX_PER_POST)), room // MAX_PER_POST)
            if size < 1:
                p.log.info("Лимит достигнут. Осталось постов без комментариев: %d", len(queue))
                break
            urls, queue = queue[:size], queue[size:]
            run_id, _ = collect(client, conn, stats, p.COMMENTS_ACTOR, "comment",
                                {"directUrls": urls, "resultsLimit": MAX_PER_POST}, left)
            p.transform(conn, "transform_comments.sql", [run_id], cfg["hash_salt"])
            p.mark_comments_fetched(conn, urls)
            p.log.info("Потрачено $%.2f из $%.2f, постов в очереди: %d", stats["cost"], budget, len(queue))

        p.check_data_quality(conn)
        p.finish_run(conn, row_id, "success", stats)
        p.log.info("=== Готово: постов %d, комментариев %d, стоимость $%.2f ===",
                   stats["posts"], stats["comments"], stats["cost"])
    except (Exception, KeyboardInterrupt) as exc:
        p.finish_run(conn, row_id, "failed", stats, error=str(exc) or "остановлено вручную")
        p.log.error("Остановлено: %s. Собранное сохранено. Продолжить: "
                    "python src/backfill.py --run --comments-only", exc or "вручную")
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()