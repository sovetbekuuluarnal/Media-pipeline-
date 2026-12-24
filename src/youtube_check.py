"""
Практическая проверка YouTube Data API v3 — для раздела «Глубина доступа».
Ничего не сохраняет и не печатает имена авторов (правило 9).

Запуск:  python src/youtube_check.py <ID_видео>
ID видео — часть ссылки после v=  (youtube.com/watch?v=<ID>)
"""

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from dotenv import load_dotenv

API = "https://www.googleapis.com/youtube/v3"
MAX_PAGES = 5  # не больше 5 страниц по 100 комментариев


def call(endpoint, params):
    """GET-запрос к YouTube API. Возвращает JSON или печатает понятную ошибку."""
    url = f"{API}/{endpoint}?{urllib.parse.urlencode(params)}"
    try:
        with urllib.request.urlopen(url, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            reason = json.loads(body)["error"]["errors"][0]["reason"]
        except Exception:
            reason = body[:300]
        sys.exit(f"Ошибка YouTube API {exc.code}: {reason}")


def main():
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    key = os.getenv("YOUTUBE_API_KEY", "")
    if not key:
        sys.exit("Нет YOUTUBE_API_KEY в .env")
    if len(sys.argv) < 2:
        sys.exit("Использование: python src/youtube_check.py <ID_видео>")
    video_id = sys.argv[1]
    quota = 0

    # 1. Что YouTube показывает о видео (1 единица квоты)
    info = call("videos", {"part": "snippet,statistics", "id": video_id, "key": key})
    quota += 1
    if not info.get("items"):
        sys.exit("Видео не найдено. Проверь ID.")
    video = info["items"][0]
    shown = int(video["statistics"].get("commentCount", 0))
    print(f"Видео:   {video['snippet']['title']}")
    print(f"Канал:   {video['snippet']['channelTitle']}")
    print(f"YouTube показывает комментариев: {shown}")

    # 2. Сколько реально отдаёт API (1 единица квоты за страницу)
    threads, replies, page_token, fields = 0, 0, None, set()
    for _ in range(MAX_PAGES):
        params = {"part": "snippet,replies", "videoId": video_id, "maxResults": 100,
                  "textFormat": "plainText", "key": key}
        if page_token:
            params["pageToken"] = page_token
        data = call("commentThreads", params)
        quota += 1
        for item in data.get("items", []):
            threads += 1
            top = item["snippet"]["topLevelComment"]["snippet"]
            fields.update(top.keys())
            replies += len(item.get("replies", {}).get("comments", []))
        page_token = data.get("nextPageToken")
        if not page_token:
            break

    print(f"API отдал: {threads} комментариев + {replies} ответов = {threads + replies}")
    if page_token:
        print(f"(остановились на {MAX_PAGES} страницах, дальше есть ещё)")
    print(f"Дата:    {video['snippet']['publishedAt'][:10]}")
    print(f"Просмотров: {video['statistics'].get('viewCount', 'скрыто')}, лайков: {video['statistics'].get('likeCount', 'скрыто')}")
    print(f"Поля комментария: {', '.join(sorted(fields))}")
    print(f"Потрачено квоты: {quota} из 10 000 единиц в день")


if __name__ == "__main__":
    main()