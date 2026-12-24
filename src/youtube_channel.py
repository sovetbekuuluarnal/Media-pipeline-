"""
Обзор YouTube-канала по ID любого его видео: подписчики, активность,
глубина истории и видео с наибольшим числом комментариев.
Тексты комментариев и имена авторов не запрашивает.

Запуск:  python src/youtube_channel.py <ID_видео>
"""

import os
import sys
from collections import Counter
from pathlib import Path

from dotenv import load_dotenv

from youtube_check import call


def main():
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    key = os.getenv("YOUTUBE_API_KEY", "")
    if not key or len(sys.argv) < 2:
        sys.exit("Нужны YOUTUBE_API_KEY в .env и ID видео: python src/youtube_channel.py <ID_видео>")

    # 1. По видео находим канал, по каналу — плейлист со всеми его видео
    found = call("videos", {"part": "snippet", "id": sys.argv[1], "key": key})["items"]
    if not found:
        sys.exit("Видео не найдено. Проверь ID.")
    channel = call("channels", {"part": "snippet,statistics,contentDetails",
                                "id": found[0]["snippet"]["channelId"], "key": key})["items"][0]
    uploads = channel["contentDetails"]["relatedPlaylists"]["uploads"]
    quota = 2

    # 2. Страницами по 50 собираем ID видео и сразу берём их статистику
    videos, token = [], None
    while True:
        params = {"part": "contentDetails", "playlistId": uploads, "maxResults": 50, "key": key}
        if token:
            params["pageToken"] = token
        page = call("playlistItems", params)
        ids = ",".join(i["contentDetails"]["videoId"] for i in page.get("items", []))
        quota += 1
        if ids:
            for v in call("videos", {"part": "snippet,statistics", "id": ids, "key": key})["items"]:
                videos.append((v["snippet"]["publishedAt"][:10],
                               int(v["statistics"].get("commentCount", 0)),
                               v["id"], v["snippet"]["title"],
                               int(v["statistics"].get("viewCount", 0))))
            quota += 1
        token = page.get("nextPageToken")
        if not token:
            break
    if not videos:
        sys.exit("На канале нет публичных видео.")

    # 3. Итоги
    videos.sort()
    with_comments = [v for v in videos if v[1] > 0]
    print(f"Канал:                {channel['snippet']['title']}")
    print(f"Подписчиков:          {channel['statistics'].get('subscriberCount', 'скрыто')}")
    print(f"Видео получено:       {len(videos)}")
    print(f"Самое старое видео:   {videos[0][0]}")
    print(f"Самое новое видео:    {videos[-1][0]}")
    print(f"Видео с комментариями: {len(with_comments)}, всего комментариев: {sum(v[1] for v in videos)}")
    print(f"Просмотров всего:     {sum(v[4] for v in videos)}")
    print("Видео по годам:       " + ", ".join(
        f"{y}: {n}" for y, n in sorted(Counter(v[0][:4] for v in videos).items())))
    if with_comments:
        print(f"Самое старое с комментариями: {with_comments[0][0]}  ID: {with_comments[0][2]}")
        print("\nБольше всего комментариев:")
        for date, n, vid, title, views in sorted(with_comments, key=lambda v: -v[1])[:5]:
            print(f"  {n:>5} комм.  {views:>9} просм.  {date}  {vid}  {title[:40]}")
    print(f"\nПотрачено квоты: {quota} из 10 000")


if __name__ == "__main__":
    main()