# Social Media Listening — MVP-пайплайн (Instagram)

Собирает публичные посты и комментарии официальных аккаунтов O! в Instagram
и сохраняет их в PostgreSQL.

```
Apify (посты, комментарии)
        │
        ▼
raw.instagram_items      ← JSON из Apify как есть, только добавление
        │  SQL-трансформация
        ▼
staging.posts            ← чистые таблицы для анализа
staging.comments         ← ник автора заменён на хэш с солью
```

## Требования

- Docker и Docker Compose
- Python 3.9+
- Аккаунт Apify (бесплатный план, $5 кредитов в месяц)

## Запуск с нуля

```bash
# 1. Настройки
cp .env.example .env
# открыть .env и заполнить APIFY_TOKEN и HASH_SALT

# 2. База данных (таблицы создаются автоматически из sql/init.sql)
docker compose up -d

# 3. Python-окружение
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 4. Сбор данных
python src/pipeline.py
```

## Что происходит при повторном запуске

Пайплайн **инкрементальный** и **идемпотентный**:

| Шаг | Логика |
|---|---|
| Посты | Первый запуск — за `FIRST_RUN_DAYS` дней. Дальше — только от самого свежего поста в базе минус `LOOKBACK_DAYS` (перекрытие, чтобы обновить лайки и счётчик комментариев). |
| Комментарии | Собираются только для постов, где Instagram показывает больше комментариев, чем уже есть в базе. |
| Дубли | `ON CONFLICT` по `post_url` и `comment_id`: повторы не создаются, счётчики обновляются. |

Если новых данных нет, повторный запуск почти ничего не стоит.

## Перестройка без обращения к Apify

```bash
python src/pipeline.py --rebuild
```

Перестраивает `staging` из всего `raw`. Используется, если изменилась логика
трансформации или нужно новое поле: данные уже лежат в `raw.payload`.

## Обработка ошибок и логи

- Каждый запуск актора повторяется до 3 раз с паузой (20 с, 40 с).
- Ответ Apify сохраняется в `raw` сразу (`commit`), поэтому ошибка на следующем шаге не теряет уже оплаченные данные.
- Логи пишутся в терминал и в `logs/pipeline.log`.
- Каждый запуск записывается в `raw.pipeline_runs`: статус, объёмы, стоимость, текст ошибки.

```sql
SELECT id, started_at, status, posts_fetched, comments_fetched, cost_usd, error_message
FROM raw.pipeline_runs ORDER BY id DESC;
```

## Полезные запросы

```bash
docker exec -it arnal_smm_postgres psql -U smm -d smm
```

```sql
-- Комментарии вместе с постами
SELECT left(p.caption, 40) AS post, c.text, c.commented_at
FROM staging.comments c
JOIN staging.posts p ON p.post_url = c.post_url
ORDER BY c.commented_at DESC;

-- Любое поле из исходного JSON, даже не вынесенное в staging
SELECT payload->>'url', payload->>'videoViewCount'
FROM raw.instagram_items WHERE source = 'post';
```

## Безопасность и данные

- Токены только в `.env`, файл в `.gitignore`.
- Ники авторов комментариев в `staging` не хранятся: `sha256(HASH_SALT || username)`.
- `raw` содержит исходные данные, включая ники, и остаётся только в локальной базе.
- Собранные данные не передаются во внешние сервисы. Исключение: сам сбор
  выполняется на стороне Apify, и результаты временно хранятся в его dataset
  (риск описан в исследовании).

## Остановка

```bash
docker compose down        # остановить, данные сохранятся
docker compose down -v     # остановить и удалить все данные
```
