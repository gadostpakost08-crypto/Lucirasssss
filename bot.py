"""LUCIANO. Четыре поста каждые два часа по Алматы."""

import asyncio
import base64
import gzip
import hmac
import io
import json
import logging
import os
import re
import secrets
import signal
import sqlite3
import time
from collections import Counter
from contextlib import closing, contextmanager, suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp
from aiohttp import web

log = logging.getLogger(__name__)
BRAND = "LUCIANO"
EDITION = "luciano"
COVER_PATH = Path(__file__).with_name("LUCIANO_Bot_640x360.png")
OWNER_COMMANDS = (
    ("menu", "Панель LUCIANO"),
    ("posts", "Четыре поста и их кнопки"),
    ("chats", "Выбрать группы"),
    ("addchat", "Подключить группу по ID"),
    ("preview", "Посмотреть посты в личке"),
    ("run", "Проверить список и запустить"),
    ("pause", "Остановить рассылку"),
    ("timer", "Время до следующего цикла"),
    ("reports", "Отчёты по группам"),
    ("check", "Проверить права и подключение"),
    ("backup", "Резервные копии"),
    ("help", "Инструкция"),
    ("cancel", "Закрыть черновик и вернуться в меню"),
)

ZONE = timezone(timedelta(hours=5))
PERIOD = 7200
GRACE = 900
GAP = 1.1
ROOM_PAGE = 6
CHECK_PAGE = 8
REPORT_PAGE = 6
GROUP_ID = re.compile(r"-[1-9][0-9]{0,15}")
ID_TRANSLATION = str.maketrans(
    {
        **dict.fromkeys("−‐‑‒–—﹣－", "-"),
        **dict.fromkeys("\u200b\u200e\u200f\u2060\ufeff\u202a\u202b\u202c\u2066\u2067\u2068\u2069"),
    }
)
ADMIN_ROLES = ("creator", "administrator")
POST_RIGHTS = {
    "sendMessage": ("can_send_messages", "текст"),
    "sendPhoto": ("can_send_photos", "фото"),
    "sendVideo": ("can_send_videos", "видео"),
    "sendAnimation": ("can_send_other_messages", "GIF"),
}
# Одновременно обслуживаем ограниченное число групп. Остальные ждут в БД.
WORKERS = 20


def group_ids(text):
    """Один ID или список из личного чата. Не извлекаем номера из произвольного текста."""
    parts = re.split(r"[\s,;]+", text.translate(ID_TRANSLATION).strip())
    unique = list(dict.fromkeys(x for x in parts if x))
    if not all(GROUP_ID.fullmatch(x) and -int(x) < 2**52 for x in unique):
        return []
    return [int(x) for x in unique]


def page_bounds(total, requested, size):
    pages = max(1, (total + size - 1) // size)
    return min(max(0, requested), pages - 1), pages


def now():
    return int(time.time())


def next_slot(t):
    return ((t + 18000) // PERIOD + 1) * PERIOD - 18000


def stamp(t):
    return datetime.fromtimestamp(t, ZONE).strftime("%d.%m  %H:%M")


def countdown(t):
    h, r = divmod(max(0, int(t)), 3600)
    m, s = divmod(r, 60)
    return f"{h:02}:{m:02}:{s:02}"


def dump(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


class BusyDB(Exception):
    pass


class DB:
    def __init__(self, url, bot_id, owner):
        if (
            type(bot_id) is not int
            or type(owner) is not int
            or not (0 < bot_id < 2**63 and 0 < owner < 2**63)
        ):
            raise RuntimeError("Проверь ID бота и ADMIN_ID.")
        self.pg = url.startswith(("postgres://", "postgresql://"))
        self.schema = f"luciano_{bot_id}"
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row

            self.conn = psycopg.connect(
                url,
                autocommit=True,
                row_factory=dict_row,
                connect_timeout=8,
                options="-c statement_timeout=8000",
            )
        elif url.startswith("sqlite:///") and not os.getenv("RAILWAY_SERVICE_ID"):
            self.conn = sqlite3.connect(url[10:], isolation_level=None)
            self.conn.row_factory = sqlite3.Row
            self.conn.create_function("lower", 1, lambda s: s.lower() if s is not None else None)
            self.q("PRAGMA journal_mode=WAL")
        else:
            raise RuntimeError("Укажи DATABASE_URL сервиса PostgreSQL.")
        try:
            if self.pg and not self.one("SELECT pg_try_advisory_lock(?) AS ok", bot_id)["ok"]:
                raise BusyDB()
            self.initialize(bot_id, owner)
        except Exception:
            self.conn.close()
            raise

    def prepare_storage(self, bot_id, owner):
        """Обновляем имена в транзакции и только для базы этого бота и владельца."""
        tables = {"settings", "posts", "rooms", "runs", "jobs", "monitor"}
        if self.pg:
            rows = self.all(
                """SELECT schemaname AS ns, tablename AS name FROM pg_catalog.pg_tables
                   WHERE schemaname ~ ?""", f"^luciano_([a-z]+_)?{bot_id}$"
            )
        else:
            rows = self.all("SELECT name FROM sqlite_master WHERE type='table'")

        # В прежней версии метка схемы совпадала с префиксом всех шести таблиц.
        groups = {}
        for row in rows:
            tag, _, kind = row["name"].partition("_")
            if kind not in tables or not re.fullmatch(r"[a-z]{1,24}", tag):
                continue
            ns = self.schema if tag == EDITION else f"luciano_{tag}_{bot_id}"
            if not self.pg or row["ns"] == ns:
                groups.setdefault(tag, set()).add(kind)

        old = None
        if groups.keys() - {EDITION}:
            if len(groups) != 1:
                raise RuntimeError("Найдено несколько наборов таблиц LUCIANO. Проверь DATABASE_URL.")
            old, found = next(iter(groups.items()))
            if found != tables:
                raise RuntimeError("Не хватает таблиц прежней версии LUCIANO. Проверь резервную копию базы.")
            old_schema = f"luciano_{old}_{bot_id}"
            source = f'"{old_schema}".' if self.pg else ""
            info = self.one(f'SELECT bot, owner_id FROM {source}"{old}_settings" WHERE id=1')
            if not info or (info["bot"], info["owner_id"]) != (bot_id, owner):
                raise RuntimeError("Проверь ID бота и ADMIN_ID. Прежняя база LUCIANO не изменена.")

        if self.pg:
            from psycopg import sql

            schema = sql.Identifier(self.schema)
            if old:
                self.conn.execute(
                    sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(sql.Identifier(old_schema), schema)
                )
            else:
                self.conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema))
            self.conn.execute(sql.SQL("SET search_path TO {}").format(schema))
            if self.one("SELECT current_schema() AS name")["name"] != self.schema:
                raise RuntimeError("Нет доступа к схеме LUCIANO. Проверь права PostgreSQL.")

        if old:
            for kind in sorted(tables):
                self.q(f'ALTER TABLE "{old}_{kind}" RENAME TO "luciano_{kind}"')
            indexes = ["wait", "directory", "reports"]
            if self.pg:
                indexes.extend(f"{kind}_pkey" for kind in sorted(tables))
                for name in indexes:
                    self.q(f'ALTER INDEX IF EXISTS "{old}_{name}" RENAME TO "luciano_{name}"')
            else:
                # SQLite не умеет переименовывать индексы. Их создаст initialize ниже.
                for name in indexes:
                    self.q(f'DROP INDEX IF EXISTS "{old}_{name}"')

    def initialize(self, bot_id, owner):
        with self.tx():
            self.prepare_storage(bot_id, owner)
            for sql in [
                """CREATE TABLE IF NOT EXISTS luciano_settings(
                    id INT PRIMARY KEY, bot BIGINT, owner_id BIGINT, due BIGINT, cursor_id BIGINT)""",
                "CREATE TABLE IF NOT EXISTS luciano_posts(n INT PRIMARY KEY, body TEXT NOT NULL)",
                """CREATE TABLE IF NOT EXISTS luciano_rooms(
                    cid BIGINT PRIMARY KEY, title TEXT, consent INT, selected INT)""",
                """CREATE TABLE IF NOT EXISTS luciano_runs(
                    slot BIGINT PRIMARY KEY, batch TEXT, note TEXT, reported INT DEFAULT 0)""",
                """CREATE TABLE IF NOT EXISTS luciano_jobs(
                    slot BIGINT, cid BIGINT, n INT, state TEXT, mid BIGINT, detail TEXT,
                    ready BIGINT, PRIMARY KEY(slot,cid,n))""",
                "CREATE INDEX IF NOT EXISTS luciano_wait ON luciano_jobs(state,slot,cid,n)",
                "CREATE INDEX IF NOT EXISTS luciano_directory ON luciano_rooms(consent,title,cid)",
                "CREATE INDEX IF NOT EXISTS luciano_reports ON luciano_runs(reported,slot)",
            ]:
                self.q(sql)
            self.q("""CREATE TABLE IF NOT EXISTS luciano_monitor(
                 id INT PRIMARY KEY, auto_copy INT DEFAULT 0, saved BIGINT DEFAULT 0, issue TEXT DEFAULT '')""")
            self.q("INSERT INTO luciano_monitor(id) VALUES(1) ON CONFLICT DO NOTHING")
            self.q("INSERT INTO luciano_settings VALUES(1,?,?,0,0) ON CONFLICT DO NOTHING", bot_id, owner)
            info = self.settings()
            if (info["bot"], info["owner_id"]) != (bot_id, owner):
                raise RuntimeError(
                    "ID бота или ADMIN_ID отличается от сохранённого. Проверь переменные LUCIANO. Данные не изменены."
                )
            self.q(
                "UPDATE luciano_jobs SET state='unknown',detail='Перезапуск при отправке' WHERE state='sending'"
            )

    def q(self, sql, *args):
        return self.conn.execute(sql.replace("?", "%s") if self.pg else sql, args)

    def all(self, sql, *args):
        return [dict(x) for x in self.q(sql, *args).fetchall()]

    def one(self, sql, *args):
        row = self.q(sql, *args).fetchone()
        return dict(row) if row is not None else None

    @contextmanager
    def tx(self):
        if self.pg:
            with self.conn.transaction():
                yield
        else:
            self.q("BEGIN IMMEDIATE")
            with self.conn:
                yield

    def settings(self):
        return self.one("SELECT * FROM luciano_settings WHERE id=1")

    def posts(self):
        return {
            str(r["n"]): json.loads(r["body"]) for r in self.all("SELECT * FROM luciano_posts ORDER BY n")
        }

    def save(self, n, post):
        assert n in range(1, 5)
        self.q(
            """INSERT INTO luciano_posts VALUES(?,?) ON CONFLICT(n)
                  DO UPDATE SET body=excluded.body""",
            n,
            dump(post),
        )

    def rooms(self):
        return self.all("SELECT * FROM luciano_rooms ORDER BY selected DESC,title,cid")

    def active(self):
        return self.all("SELECT * FROM luciano_rooms WHERE consent=1 AND selected=1 ORDER BY title,cid")

    def active_count(self):
        return self.one("SELECT COUNT(*) AS n FROM luciano_rooms WHERE consent=1 AND selected=1")["n"]

    def directory(self, requested=0, search="", selected=False, size=ROOM_PAGE):
        # При выборе чат не должен перескакивать на другую страницу.
        where = " WHERE consent=1"
        args = ()
        if selected:
            where += " AND selected=1"
        if search:
            pattern = search.lower().replace("!", "!!").replace("%", "!%").replace("_", "!_")
            where += " AND (lower(title) LIKE ? ESCAPE '!' OR CAST(cid AS TEXT) LIKE ? ESCAPE '!')"
            args = ("%" + pattern + "%",) * 2
        totals = self.one(
            "SELECT COUNT(*) AS total,COALESCE(SUM(selected),0) AS chosen FROM luciano_rooms" + where, *args
        )
        total = totals["total"]
        page, pages = page_bounds(total, requested, size)
        rows = self.all(
            "SELECT cid,title,selected FROM luciano_rooms" + where + " ORDER BY title,cid LIMIT ? OFFSET ?",
            *args,
            size,
            page * size,
        )
        return rows, total, totals["chosen"], page, pages

    def room(self, cid):
        return self.one("SELECT * FROM luciano_rooms WHERE cid=?", cid)

    def consent(self, cid, title, value):
        with self.tx():
            if value:
                self.q(
                    """INSERT INTO luciano_rooms VALUES(?,?,1,0) ON CONFLICT(cid)
                          DO UPDATE SET consent=1,title=excluded.title""",
                    cid,
                    title[:60],
                )
            else:
                self.q("UPDATE luciano_rooms SET consent=0,selected=0 WHERE cid=?", cid)
                self.cancel(cid)

    def connect_group(self, cid, title):
        """Вызывается после проверки доступа к публикациям в группе."""
        self.q(
            """INSERT INTO luciano_rooms VALUES(?,?,1,1) ON CONFLICT(cid)
               DO UPDATE SET consent=1,selected=1,title=excluded.title""",
            cid, title[:60],
        )

    def skip_group(self, slot, cid, reason, revoke=False):
        with self.tx():
            self.q(
                """UPDATE luciano_jobs SET state='skip',detail=?
                   WHERE slot=? AND cid=? AND state='wait'""",
                reason, slot, cid,
            )
            if revoke:
                self.q("UPDATE luciano_rooms SET consent=0,selected=0 WHERE cid=?", cid)
                self.cancel(cid)

    def cancel(self, cid=None):
        sql = "UPDATE luciano_jobs SET state='skip',detail='Отключено' WHERE state='wait'"
        if cid is None:
            self.q(sql)
        else:
            self.q(sql + " AND cid=?", cid)

    def select(self, cid, enabled):
        with self.tx():
            self.q("UPDATE luciano_rooms SET selected=? WHERE cid=? AND consent=1", int(enabled), cid)
            if not enabled:
                self.cancel(cid)

    def start(self, t):
        if self.settings()["due"] or len(self.posts()) != 4 or not self.active_count():
            return False
        self.q("UPDATE luciano_settings SET due=? WHERE id=1", next_slot(t))
        return True

    def pause(self):
        with self.tx():
            self.q("UPDATE luciano_settings SET due=0 WHERE id=1")
            self.cancel()

    def tick(self, t):
        due = self.settings()["due"]
        if not due:
            return
        if t >= due:
            with self.tx():
                batch, rooms = self.posts(), self.active_count()
                current = next_slot(t) - PERIOD
                if due < current:
                    self.q(
                        "INSERT INTO luciano_runs(slot,batch,note) VALUES(?,?,?) ON CONFLICT DO NOTHING",
                        due,
                        "{}",
                        f"Простой. Пропущено циклов до {stamp(current)} · {(current - due) // PERIOD}",
                    )
                note = (
                    "Окно в 15 минут истекло"
                    if t >= current + GRACE
                    else "Нет включённых чатов"
                    if not rooms
                    else "Нужно 4 поста"
                    if len(batch) != 4
                    else ""
                )
                created = self.q(
                    "INSERT INTO luciano_runs(slot,batch,note) VALUES(?,?,?) ON CONFLICT DO NOTHING",
                    current,
                    dump(batch),
                    note,
                )
                if created.rowcount and not note:
                    self.q(
                        """INSERT INTO luciano_jobs(slot,cid,n,state,mid,detail,ready)
                              SELECT ?,r.cid,s.n,'wait',NULL,'',?
                              FROM luciano_rooms r CROSS JOIN
                              (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4) s
                              WHERE r.consent=1 AND r.selected=1""",
                        current,
                        current,
                    )
                self.q("UPDATE luciano_settings SET due=? WHERE id=1", next_slot(t))
                self.q("DELETE FROM luciano_jobs WHERE slot<?", t - 90 * 86400)
                self.q("DELETE FROM luciano_runs WHERE slot<?", t - 90 * 86400)
        self.q(
            "UPDATE luciano_jobs SET state='skip',detail='Время истекло' WHERE state='wait' AND slot<=?",
            t - GRACE,
        )

    def report(self, slot):
        return self.report_page(slot, 0)[0]

    def report_page(self, slot, requested):
        run = self.one("SELECT note FROM luciano_runs WHERE slot=?", slot)
        if not run:
            return "Отчёт удалён по сроку хранения.", 0, 1
        total = self.one("SELECT COUNT(DISTINCT cid) AS n FROM luciano_jobs WHERE slot=?", slot)["n"]
        page, pages = page_bounds(total, requested, REPORT_PAGE)
        jobs = self.all(
            """SELECT j.cid,j.state,j.detail,r.title FROM luciano_jobs j
                         LEFT JOIN luciano_rooms r ON r.cid=j.cid
                         WHERE j.slot=? AND j.cid IN (
                             SELECT DISTINCT cid FROM luciano_jobs WHERE slot=? ORDER BY cid LIMIT ? OFFSET ?)
                         ORDER BY j.cid,j.n""",
            slot,
            slot,
            REPORT_PAGE,
            page * REPORT_PAGE,
        )
        counts = Counter(
            {
                r["state"]: r["n"]
                for r in self.all(
                    "SELECT state,COUNT(*) AS n FROM luciano_jobs WHERE slot=? GROUP BY state", slot
                )
            }
        )
        lines = [
            f"{BRAND}\n{stamp(slot)}  ·  Алматы",
            run["note"] or f"Опубликовано {counts['sent']} из {sum(counts.values())} · Чатов {total}",
        ]
        if total:
            lines.append(
                f"Ошибки {counts['fail']} · Пропуски {counts['skip']} · Без ответа {counts['unknown']}"
            )
            lines.append(f"Страница {page + 1} из {pages}")
        icons = {"sent": "✓", "wait": "·", "sending": "…", "fail": "×", "unknown": "?", "skip": "–"}
        for cid in dict.fromkeys(j["cid"] for j in jobs):
            rows = [j for j in jobs if j["cid"] == cid]
            title = (rows[0]["title"] or "")[:45]
            lines.append(f"\n{title} · {cid}\n" + "  ".join(icons[j["state"]] for j in rows))
            for reason in dict.fromkeys(x["detail"] for x in rows if x["detail"]):
                lines.append(
                    "   " + (reason[:51] + "…" if len(reason.encode("utf-16-le")) > 200 else reason)
                )
        if counts["unknown"]:
            lines.append("?  Нет подтверждения. Проверь чат вручную, автоматически не повторяю.")
        return "\n".join(lines), page, pages


class Failure(Exception):
    def __init__(self, code, retry=0, detail=""):
        self.code, self.retry, self.detail = code, retry, detail


class GroupDenied(Exception):
    """Telegram подтвердил отсутствие доступа к группе или к нужным типам постов."""


class AdminCheckUnavailable(Failure):
    """Не удалось подтвердить роль человека, когда бот — обычный участник."""


def is_group_admin(admins, uid):
    return isinstance(admins, list) and any(
        isinstance(a, dict) and a.get("status") in ADMIN_ROLES
        and isinstance(a.get("user"), dict) and a["user"].get("id") == uid
        for a in admins
    )


def check_send_rights(member, permissions, posts):
    role = member.get("status")
    if role in ("left", "kicked") or member.get("is_member") is False:
        raise GroupDenied("Бота нет в группе. Добавь его и пришли ID ещё раз.")
    if role in ADMIN_ROLES:
        return
    if role == "restricted":
        if member.get("is_member") is not True:
            raise GroupDenied("У бота нет доступа к группе.")
        permissions = member
    elif role != "member":
        raise Failure(0)
    if not isinstance(permissions, dict):
        raise Failure(0)
    methods = {post["method"] for post in posts.values()} or {"sendMessage"}
    blocked = [name for method, (key, name) in POST_RIGHTS.items()
               if method in methods and permissions.get(key) is not True]
    if blocked:
        raise GroupDenied("Боту запрещено отправлять " + ", ".join(blocked) + ".")


def access_failure(error):
    if isinstance(error, AdminCheckUnavailable):
        return "Бот не администратор. Telegram не подтвердил роль владельца панели. Повтори проверку позже."
    if error.code == 429:
        return f"Telegram ограничил запросы. Повтори через {max(error.retry, 1)} сек."
    if error.code == 403:
        return "Telegram закрыл боту доступ к группе. Проверь, что бот остался в ней."
    if error.code == 400 and "chat not found" in error.detail.lower():
        return "Telegram не нашёл группу для этого бота. Проверь её ID и участие бота."
    if error.code == 400:
        return "Telegram отклонил запрос к группе. Проверь её ID и участие бота."
    return "Не удалось проверить права в Telegram. Повтори позже."


class Telegram:
    def __init__(self, session, token):
        self.http = session
        self.url = "https://api.telegram.org/bot" + token + "/"
        self.files = "https://api.telegram.org/file/bot" + token + "/"
        self.cover_id = None

    async def download(self, file_id):
        item = await self("getFile", file_id=file_id)
        try:
            async with self.http.get(
                self.files + item["file_path"],
                timeout=aiohttp.ClientTimeout(total=30),
                allow_redirects=False,
            ) as response:
                if response.status != 200:
                    raise Failure(response.status)
                data = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    data.extend(chunk)
                    if len(data) > 15000000:
                        raise ValueError("Превышен размер копии.")
                return bytes(data)
        except (aiohttp.ClientError, TimeoutError, KeyError) as e:
            raise Failure(0) from e

    async def cover(self, owner, text, rows):
        data = {"chat_id": owner, "caption": text, "reply_markup": {"inline_keyboard": rows}}
        try:
            result = await self("sendPhoto", photo=self.cover_id or COVER_PATH.read_bytes(), **data)
        except Failure as e:
            if self.cover_id and e.code == 400:
                self.cover_id = None
                result = await self("sendPhoto", photo=COVER_PATH.read_bytes(), **data)
            else:
                raise
        if result.get("photo"):
            self.cover_id = result["photo"][-1]["file_id"]
        return result

    async def __call__(self, method, **body):
        try:
            media = next((k for k in ("photo", "document") if isinstance(body.get(k), bytes)), None)
            options = {"json": body}
            if media:
                form = aiohttp.FormData()
                content = body.pop(media)
                filename = body.pop("filename", COVER_PATH.name)
                for key, value in body.items():
                    form.add_field(key, value if isinstance(value, str) else dump(value))
                form.add_field(
                    media,
                    content,
                    filename=filename,
                    content_type="image/png" if media == "photo" else "application/octet-stream",
                )
                options = {"data": form}
            async with self.http.post(
                self.url + method,
                **options,
                timeout=aiohttp.ClientTimeout(total=35 if method == "getUpdates" else 16),
            ) as resp:
                data = await resp.json(content_type=None)
            if not data.get("ok"):
                raise Failure(
                    data.get("error_code", 502),
                    data.get("parameters", {}).get("retry_after", 0),
                    data.get("description", "")[:120],
                )
            return data["result"]
        except aiohttp.ClientConnectorError as exc:
            # Соединение не установлено. Запрос с постом не дошёл до Telegram.
            raise Failure(-1, 8) from exc
        except (aiohttp.ClientError, TimeoutError, ValueError, KeyError, AttributeError) as exc:
            raise Failure(0) from exc


def link_url(value):
    """Проверяем адрес без сетевых запросов и не меняем параметры приглашений."""
    if not isinstance(value, str) or not value:
        raise ValueError("Нет ссылки.")
    if value.startswith(("t.me/", "telegram.me/")):
        value = "https://" + value
    elif re.fullmatch(r"@[a-zA-Z0-9_]{1,32}", value):
        value = "https://t.me/" + value[1:]
    if any(c.isspace() or ord(c) < 32 or c in "\\\x7f" for c in value):
        raise ValueError("Проверь пробелы в ссылке.")
    try:
        url = urlsplit(value)
        if (
            url.scheme not in ("http", "https", "tg")
            or not url.hostname
            or url.username is not None
            or url.port == 0
        ):
            raise ValueError()
        if url.scheme == "tg" and url.netloc.lower() not in ("resolve", "user", "join", "privatepost"):
            raise ValueError()
    except ValueError:
        raise ValueError("Нужна ссылка https://… или @username.") from None
    return value


def public_keyboard(markup):
    """Клавиатура поста не может содержать команды админки или чужие callback_data."""
    rows = []
    skipped = 0
    if not markup:
        return rows, skipped
    source = markup.get("inline_keyboard") if isinstance(markup, dict) else None
    if not isinstance(source, list):
        return [], 1
    for row in source:
        if not isinstance(row, list):
            skipped += 1
            continue
        out = []
        for item in row:
            try:
                if (
                    not isinstance(item, dict)
                    or not isinstance(item.get("text"), str)
                    or not item["text"].strip()
                ):
                    raise ValueError()
                kinds = set(item) - {"text", "style", "icon_custom_emoji_id"}
                b = {"text": item["text"]}
                if kinds == {"url"}:
                    b["url"] = link_url(item["url"])
                elif kinds == {"copy_text"} and isinstance(item["copy_text"], dict):
                    val = item["copy_text"].get("text")
                    if not isinstance(val, str) or not 1 <= len(val) <= 256:
                        raise ValueError()
                    b["copy_text"] = {"text": val}
                else:
                    raise ValueError()
                if item.get("style") in ("success", "danger", "primary"):
                    b["style"] = item["style"]
                out.append(b)
            except ValueError:
                skipped += 1
        if out:
            rows.append(out)
    return rows, skipped


def link_rows(text):
    rows = []
    for line_no, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        row = []
        for part in line.split("||"):
            label, separator, addr = part.partition("|")
            if not separator or not label.strip() or not addr.strip():
                raise ValueError(f"Строка {line_no}. Нужны название и ссылка через |.")
            try:
                row.append({"text": label.strip(), "url": link_url(addr.strip())})
            except ValueError as err:
                raise ValueError(f"Строка {line_no}. {err}") from None
        rows.append(row)
    if not rows:
        raise ValueError("Пришли названия и ссылки текстом.")
    return rows


def keyboard(post):
    return post["params"].get("reply_markup", {}).get("inline_keyboard", [])


def keyboard_matches(post, message):
    """Сверяем действия, не завися от цвета кнопки и завершающего / у домена."""
    expected = keyboard(post)
    if not expected:
        return True
    actual, skipped = public_keyboard(message.get("reply_markup"))

    def target(btn):
        if "url" not in btn:
            return ("copy", btn["copy_text"]["text"])
        url = urlsplit(btn["url"])
        return ("url", url.scheme, url.netloc.lower(), url.path or "/", url.query, url.fragment)

    def actions(rows):
        return [[target(b) for b in row] for row in rows]

    return not skipped and actions(expected) == actions(actual)


def with_keyboard(post, rows):
    params = dict(post["params"])
    if rows:
        params["reply_markup"] = {"inline_keyboard": rows}
    else:
        params.pop("reply_markup", None)
    return {"method": post["method"], "params": params}


def parse(msg, *, warnings=None):
    if msg.get("media_group_id") or msg.get("has_protected_content"):
        raise ValueError("Пришли отдельный пост без альбома и защиты копирования.")
    params = {}
    if msg.get("text"):
        method = "sendMessage"
        params["text"] = msg["text"]
        if msg.get("link_preview_options"):
            params["link_preview_options"] = msg["link_preview_options"]
    else:
        kind = next((k for k in ("animation", "video", "photo") if msg.get(k)), None)
        if not kind:
            raise ValueError("Подойдут текст, фото, видео или GIF.")
        method = "send" + kind.capitalize()
        item = msg[kind][-1] if kind == "photo" else msg[kind]
        params[kind] = item["file_id"]
        for k in ("caption", "has_spoiler", "show_caption_above_media"):
            if k in msg:
                params[k] = msg[k]
    for field in ("entities", "caption_entities"):
        if msg.get(field):
            params[field] = msg[field]
    rows, skipped = public_keyboard(msg.get("reply_markup"))
    if warnings is not None and skipped:
        warnings.append(f"Не перенесено кнопок — {skipped}. Действия другого бота можно заменить ссылками.")
    return with_keyboard({"method": method, "params": params}, rows)


def emoji_ids(data):
    return [
        (e["offset"], e.get("custom_emoji_id"))
        for field in ("entities", "caption_entities")
        for e in data.get(field, [])
        if e["type"] == "custom_emoji"
    ]


def standard_post(post):
    """Оставляем исходные символы и UTF-16 смещения остальных сущностей."""
    params = dict(post["params"])
    for key in ("entities", "caption_entities"):
        if key in params:
            rows = [e for e in params[key] if e["type"] != "custom_emoji"]
            if rows:
                params[key] = rows
            else:
                params.pop(key)
    return {"method": post["method"], "params": params}


def diagnose_error(code, detail):
    reason = detail.lower()
    if "button" in reason or "reply markup" in reason or "reply_markup" in reason:
        return "Проверь кнопки и адреса в /posts."
    if code == 403 or "chat not found" in reason or "bot is not a member" in reason:
        return "Доступ потерян. Проверь права бота и снова пришли ID группы в личку."
    if "rights" in reason or "forbidden" in reason:
        return "Проверь разрешения на публикацию текста и медиа в группе."
    if "file" in reason:
        return "Файл недоступен. Загрузи его заново в нужный слот."
    if "emoji" in reason or "entities" in reason:
        return "Проверь эмодзи и оформление через /preview."
    return f"Telegram {code} · {detail[:85]}"


def button(text, key):
    item = {"text": text, "callback_data": key}
    if key in ("start", "preview", "check", "makecopy", "addchat"):
        item["style"] = "primary"
    elif key.startswith(("save:", "go:")):
        item["style"] = "success"
    elif key == "pause" or key.startswith("apply:"):
        item["style"] = "danger"
    return item


def backup_label(filename):
    """Для прежних копий метка формата совпадает с расширением исходного файла."""
    name = (filename or "").lower()
    if name.endswith(f".{EDITION}"):
        return EDITION
    match = re.fullmatch(r"luciano-([a-z]{1,24})-[0-9]{8}-[0-9]{4}(?: ?\([0-9]+\))?\.\1", name)
    return match[1] if match else None


def vault(label=EDITION):
    try:
        from cryptography.fernet import Fernet
    except ImportError:
        return None
    key = os.getenv("BACKUP_KEY", "").strip() or os.getenv("BOT_TOKEN", "").strip()
    if len(key) < 32:
        return None
    digest = hmac.digest(key.encode(), f"{label}.backup.v1".encode(), "sha256")
    return Fernet(base64.urlsafe_b64encode(digest))


def archive(db):
    with db.tx():
        info = {"version": 1, "edition": EDITION, "created": now(), "settings": db.settings()}
        for tbl in ("posts", "rooms", "runs", "jobs", "monitor"):
            info[tbl] = db.all("SELECT * FROM luciano_" + tbl)
    return info


def encode_copy(info):
    data = dump(info).encode()
    if len(data) > 64000000:
        raise ValueError("Слишком много данных. Создай копию в Railway.")
    blob = vault().encrypt(gzip.compress(data, compresslevel=4))
    if len(blob) > 15000000:
        raise ValueError("Копия слишком велика. Используй резервирование в Railway.")
    return blob


def read_copy(blob, bot_id, owner, label=EDITION):
    from cryptography.fernet import InvalidToken

    try:
        packed = vault(label).decrypt(blob)
        with gzip.GzipFile(fileobj=io.BytesIO(packed)) as f:
            raw = f.read(64000001)
        if len(raw) > 64000000:
            raise ValueError()
        data = json.loads(raw)
        if (
            not isinstance(data, dict)
            or data.get("edition") != EDITION
            or data["version"] != 1
            or data["settings"]["bot"] != bot_id
            or data["settings"]["owner_id"] != owner
        ):
            raise ValueError()
        for row in data["posts"]:
            p = json.loads(row["body"])
            if row["n"] not in (1, 2, 3, 4) or p["method"] not in (
                "sendPhoto",
                "sendMessage",
                "sendVideo",
                "sendAnimation",
            ):
                raise ValueError()
            if not set(p["params"]) <= {
                "photo",
                "video",
                "animation",
                "text",
                "caption",
                "reply_markup",
                "entities",
                "caption_entities",
                "has_spoiler",
                "show_caption_above_media",
                "link_preview_options",
            }:
                raise ValueError()
            if "reply_markup" in p["params"]:
                rows, skipped = public_keyboard(p["params"]["reply_markup"])
                if skipped or not rows or p["params"]["reply_markup"] != {"inline_keyboard": rows}:
                    raise ValueError()
        return data
    except (
        InvalidToken,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
        OSError,
        EOFError,
        RecursionError,
    ) as e:
        raise ValueError("Нужна целая копия LUCIANO с тем же ключом, ID бота и владельцем.") from e


def restore_empty(db, data):
    # Импорт только в чистую БД. Конечное состояние истории не порождает новые отправки.
    with db.tx():
        if (
            db.settings()["due"]
            or db.posts()
            or db.rooms()
            or db.one("SELECT slot FROM luciano_runs LIMIT 1")
            or db.one("SELECT slot FROM luciano_jobs LIMIT 1")
        ):
            raise ValueError("Полное восстановление возможно только в пустой базе на паузе.")
        for r in data["posts"]:
            db.save(r["n"], json.loads(r["body"]))
        for r in data["rooms"]:
            db.q("INSERT INTO luciano_rooms VALUES(?,?,0,0)", r["cid"], r["title"])
        for r in data["runs"]:
            db.q("INSERT INTO luciano_runs VALUES(?,?,?,1)", r["slot"], r["batch"], r["note"])
        records = []
        for r in data["jobs"]:
            status = {"wait": "skip", "sending": "unknown"}.get(r["state"], r["state"])
            records.append((r["slot"], r["cid"], r["n"], status, r["mid"], r["detail"], r["ready"]))
        if records:
            sql = "INSERT INTO luciano_jobs VALUES(?,?,?,?,?,?,?)"
            with closing(db.conn.cursor()) as cursor:
                cursor.executemany(sql.replace("?", "%s") if db.pg else sql, records)


BACK = [button("‹  Главная", "home")]


def navigation(page, pages, key):
    if pages <= 1:
        return []
    row = []
    if page > 1:
        row.append(button("« 1", key(0)))
    if page:
        row.append(button("‹ Назад", key(page - 1)))
    if page + 1 < pages:
        row.append(button("Далее ›", key(page + 1)))
    if page + 2 < pages:
        row.append(button(f"{pages} »", key(pages - 1)))
    return [row]


class Bot:
    def __init__(self, db, api, owner, me):
        self.db, self.api, self.owner, self.me = db, api, owner, me
        self.form = None
        self.heartbeat = self.polled = time.monotonic()
        self.clock = None
        self.copying = False
        self.photo_mid = None
        self.commands_ready = False

    async def owner_menu(self):
        """Настройки команд относятся только к личному чату владельца."""
        if self.commands_ready:
            return
        try:
            await self.api(
                "setMyCommands",
                scope={"type": "chat", "chat_id": self.owner},
                commands=[{"command": cmd, "description": desc} for cmd, desc in OWNER_COMMANDS],
            )
            self.commands_ready = True
        except Failure as err:
            log.warning(
                "Не удалось обновить список команд LUCIANO (%s). Пульт доступен через /menu.", err.code
            )

    async def tell(self, text, rows=None, cid=None, mid=None):
        data = {"chat_id": cid or self.owner, "text": text, "link_preview_options": {"is_disabled": True}}
        if rows:
            data["reply_markup"] = {"inline_keyboard": rows}
        if mid:
            try:
                if mid == self.photo_mid:
                    if len(text.encode("utf-16-le")) > 2010:
                        return await self.api("sendMessage", **data)
                    return await self.api(
                        "editMessageCaption",
                        message_id=mid,
                        chat_id=self.owner,
                        caption=text,
                        reply_markup=data.get("reply_markup", {}),
                    )
                return await self.api("editMessageText", message_id=mid, **data)
            except Failure as e:
                if "not modified" in e.detail:
                    return
                if e.code != 400:
                    raise
        return await self.api("sendMessage", **data)

    async def publish(self, cid, p):
        return await self.api(p["method"], chat_id=cid, **p["params"])

    def summary(self, period=86400):
        rows = self.db.all(
            "SELECT state,COUNT(*) AS total FROM luciano_jobs WHERE slot>? GROUP BY state", now() - period
        )
        return Counter({r["state"]: r["total"] for r in rows})

    def dashboard(self):
        due = self.db.settings()["due"]
        active = self.db.active_count()
        posts = self.db.posts()
        count = len(posts)
        slots = " ".join("●" if str(i) in posts else "○" for i in range(1, 5))
        totals = self.summary()
        state = "🟢 По расписанию" if due and active else "🟠 Нет чатов" if due else "⏸ На паузе"
        hint = (
            f"Следующий цикл  ·  {stamp(due)}"
            if due and active
            else "Заполни четыре позиции в «Постах»."
            if count < 4
            else "Пришли ID своей группы в личку или выбери её в «Чатах»."
            if not active
            else "Проверь посты и подтверди запуск."
        )
        problems = totals["fail"] + totals["unknown"] + totals["skip"]
        body = (
            f"{BRAND}\n{state}  ·  @{self.me['username']}\n\n"
            f"Посты   {slots}   {count}/4     ·     Чаты   {active}\n"
            f"Каждые 2 часа  ·  Алматы\n{hint}\n\n"
            f"За 24 ч  ·  Опубликовано {totals['sent']}  ·  Проблем {problems}"
        )
        return body, [
            [button("📝  Посты", "posts"), button("💬  Чаты", "rooms:0")],
            [button("▶  Предпросмотр", "preview"), button("◷  Таймер", "clock")],
            [button("📊  Отчёты", "reports"), button("⚙  Проверка", "diag")],
            [button("🗄  Копии", "backup"), button("Как начать", "help")],
            [button("Остановить рассылку", "pause") if due else button("Запустить рассылку", "start")],
        ]

    def healthy(self):
        t = time.monotonic()
        return t - self.heartbeat < 30 and t - self.polled < 90 and self.db.one("SELECT 1 AS ok")["ok"] == 1

    async def group_access(self, cid, posts):
        """Одна проверка для добавления, диагностики и отправки. Без пробного поста."""
        chat = await self.api("getChat", chat_id=cid)
        if not isinstance(chat, dict) or chat.get("id") != cid:
            raise Failure(0)
        if chat.get("type") not in ("group", "supergroup"):
            raise GroupDenied("Нужен ID группы или супергруппы.")
        member = await self.api("getChatMember", chat_id=cid, user_id=self.me["id"])
        if (
            not isinstance(member, dict)
            or not isinstance(member.get("user"), dict)
            or member["user"].get("id") != self.me["id"]
        ):
            raise Failure(0)
        check_send_rights(member, chat.get("permissions"), posts)
        title = chat.get("title") or str(cid)
        # Назначение самого бота администратором уже подтверждает доступ.
        # ADMIN_ID управляет личной панелью и может отличаться от админа группы.
        if member["status"] in ADMIN_ROLES:
            return title, 0
        # Если у бота только право писать, требуется администратор группы в панели.
        await self.verify_group_manager(cid)
        return title, chat.get("slow_mode_delay", 0)

    async def verify_group_manager(self, cid):
        try:
            admins = await self.api("getChatAdministrators", chat_id=cid)
        except Failure as error:
            if error.code not in (400, 403):
                raise
            admins = None
        if is_group_admin(admins, self.owner):
            return
        # Отсутствие ID в списке само по себе не доказывает отсутствие прав.
        try:
            owner = await self.api("getChatMember", chat_id=cid, user_id=self.owner)
        except Failure as error:
            if error.code in (400, 403):
                raise AdminCheckUnavailable(0) from error
            raise
        if is_group_admin([owner], self.owner):
            return
        if (
            not isinstance(owner, dict)
            or not isinstance(owner.get("user"), dict)
            or owner["user"].get("id") != self.owner
            or owner.get("status") not in ("member", "restricted", "left", "kicked")
        ):
            raise AdminCheckUnavailable(0)
        raise GroupDenied(
            f"Telegram не подтвердил роль администратора ни для @{self.me['username']}, "
            f"ни для аккаунта {self.owner}. Проверь, какой бот добавлен в группу."
        )

    async def diagnostics(self, check=False, group_page=None):
        t = time.monotonic()
        monitor = self.db.one("SELECT * FROM luciano_monitor WHERE id=1")
        lines = [
            BRAND + "   /   Проверка",
            f"@{self.me['username']}  ·  ID {self.me['id']}",
            "",
            "База   ·   " + ("PostgreSQL" if self.db.pg else "SQLite") + "  ✓",
            "Планировщик   ·   " + ("работает" if t - self.heartbeat < 30 else "задержка"),
            f"Telegram   ·   ответ {int(t - self.polled)} с назад",
            "Последняя копия   ·   " + (stamp(monitor["saved"]) if monitor["saved"] else "ещё нет"),
        ]
        if monitor["issue"]:
            lines.append("Копия   ·   " + monitor["issue"])
        m = self.summary()
        lines.extend(
            [
                "",
                "За последние 24 часа",
                f"✓  {m['sent']} опубликовано     ×  {m['fail']} ошибок",
                f"Пропуски   {m['skip']}     Без ответа   {m['unknown']}",
            ]
        )
        last = self.db.one("SELECT slot,note FROM luciano_runs ORDER BY slot DESC LIMIT 1")
        if last:
            lines.append("Последний цикл   ·   " + stamp(last["slot"]))
            if last["note"]:
                lines.append(last["note"])
        if check:
            posts = self.db.posts()

            async def inspect(r):
                prefix = "\n" + r["title"][:30] + "   ·   "
                try:
                    _, delay = await self.group_access(r["cid"], posts)
                    return prefix + "доступ есть ✓" + (f" · медленный режим {delay} с" if delay else "")
                except GroupDenied as error:
                    return prefix + str(error)
                except Failure as error:
                    return prefix + access_failure(error)

            if group_page is None:
                group_page = self.db.directory(selected=True, size=CHECK_PAGE)
            rooms, total, _, page, pages = group_page
            lines.append(
                f"\nПрава · Выбрано {total} · Страница {page + 1} из {pages}"
                if rooms
                else "\nНет выбранных групп."
            )
            if rooms:
                lines.extend(await asyncio.gather(*(inspect(r) for r in rooms)))
        return "\n".join(lines)

    async def backup(self):
        if self.copying:
            raise ValueError("Копия уже создаётся.")
        if vault() is None:
            raise ValueError("Проверь зависимости и длину BACKUP_KEY, если он задан.")
        self.copying = True
        try:
            info = archive(self.db)
            blob = await asyncio.to_thread(encode_copy, info)
            when = datetime.fromtimestamp(info["created"], ZONE).strftime("%Y%m%d-%H%M")
            await self.api(
                "sendDocument",
                chat_id=self.owner,
                document=blob,
                caption=BRAND
                + "\nКопия от "
                + stamp(info["created"])
                + " по Алматы. Сохрани файл и ключ отдельно.",
                filename=f"{BRAND}-{when}.{EDITION}",
            )
            self.db.q("UPDATE luciano_monitor SET saved=?,issue='' WHERE id=1", now())
        finally:
            self.copying = False

    async def maintenance(self):
        retry = 0
        while True:
            await asyncio.sleep(15)
            if time.monotonic() - self.heartbeat > 45 or time.monotonic() - self.polled > 180:
                log.warning("Нет ответа от планировщика или Telegram. Перезапуск.")
                raise Failure(0)
            status = self.db.one("SELECT * FROM luciano_monitor WHERE id=1")
            t = now()
            today = (t + 18000) // 86400 * 86400 - 18000
            target = today + 3 * 3600 + 15 * 60
            if (
                status["auto_copy"]
                and t >= target
                and status["saved"] < target
                and t >= retry
                and not self.copying
                and next_slot(t) - t > 120
                and next_slot(t) - t < PERIOD - 120
            ):
                try:
                    await self.backup()
                except (ValueError, Failure) as e:
                    retry = t + 1800
                    self.db.q(
                        "UPDATE luciano_monitor SET issue=? WHERE id=1",
                        "Не доставлена. Повтор через 30 минут.",
                    )
                    log.warning("Недоступна автокопия (%s)", type(e).__name__)
                    if not status["issue"]:
                        with suppress(Failure):
                            await self.tell("Не удалось создать или доставить копию. Проверь /backup.")

    async def receive_copy(self, msg):
        doc = msg.get("document", {})
        label = backup_label(doc.get("file_name"))
        if (
            not label
            or not 0 < doc.get("file_size", 0) <= 15000000
            or vault(label) is None
        ):
            return await self.tell("Пришли копию LUCIANO до 15 МБ с исходным именем. Проверь ключ. Отмена — /cancel.")
        try:
            blob = await self.api.download(doc["file_id"])
            data = await asyncio.to_thread(read_copy, blob, self.me["id"], self.owner, label)
        except (Failure, ValueError) as e:
            return await self.tell(str(e) if isinstance(e, ValueError) else "Не удалось загрузить копию.")
        nonce = secrets.token_hex(6)
        self.form = ("apply", now() + 300, nonce, data)
        return await self.tell(
            f"Копия от {stamp(data['created'])}\nПосты   {len(data['posts'])}     Группы   {len(data['rooms'])}"
            "\n\nВосстановить в пустую базу? Рассылка останется на паузе. Для подключения снова пришли ID групп в личку.",
            [[button("Восстановить", "apply:" + nonce)], BACK],
        )

    async def connect_one(self, cid, posts):
        try:
            title, _ = await self.group_access(cid, posts)
        except GroupDenied as error:
            self.db.consent(cid, "", False)
            return False, f"✗  {cid}\n{error}"
        except Failure as error:
            if error.code in (400, 403):
                self.db.consent(cid, "", False)
            return False, f"⚠  {cid}\n{access_failure(error)}"

        previous = self.db.room(cid)
        self.db.connect_group(cid, title)
        label = "Группа уже подключена" if previous and previous["selected"] else "Группа подключена"
        return True, f"✓  {label}\n{title[:80]}\nID  {cid}"

    async def add_chat(self, raw, mid=None):
        return await self.connect_ids(group_ids(raw), mid)

    async def connect_ids(self, ids, mid=None):
        self.form = self.clock = None
        back = [button("‹  Чаты", "rooms:0")]
        if not ids:
            self.form = ("chatid",)
            return await self.tell(
                "Пришли отрицательный ID группы, например -1001234567890. Можно несколько, по одному на строку.",
                [back], mid=mid,
            )
        # Для коротких списков сразу выдаём результат по каждому ID.
        # Длинные списки проверяем страницами, не создавая неограниченное число запросов.
        current, pending = ids[:ROOM_PAGE], ids[ROOM_PAGE:]
        posts = self.db.posts()
        results = await asyncio.gather(*(self.connect_one(cid, posts) for cid in current))
        rows = []
        if pending:
            nonce = secrets.token_hex(8)
            self.form = ("nextchat", now() + 300, nonce, pending)
            rows.append([button(f"Проверить дальше · осталось {len(pending)}", "nextchat:" + nonce)])
        lines = [result for _, result in results]
        if any(ok for ok, _ in results):
            due = self.db.settings()["due"]
            if len(posts) < 4:
                lines.append(f"Заполнено постов · {len(posts)}/4. Для рассылки нужны все четыре.")
                rows.append([button("Заполнить посты", "posts")])
            elif due:
                lines.append(f"Следующая рассылка · {stamp(due)} по Алматы.")
            else:
                lines.append("Рассылка на паузе. Запуск действует для всех выбранных групп.")
                rows.append([button("Запустить рассылку", "start")])
        lines.append("Другие ID можно прислать сразу в этот чат.")
        return await self.tell("\n\n".join(lines), rows + [back], mid=mid)

    async def group(self, msg, cmd):
        if cmd not in ("/disable", "/status"):
            return
        cid = msg["chat"]["id"]
        uid = msg.get("from", {}).get("id")
        if msg.get("sender_chat") or not uid:
            return await self.tell(
                "Для настройки отправь команду от личного аккаунта администратора.", cid=cid
            )
        admins = await self.api("getChatAdministrators", chat_id=cid)
        if not is_group_admin(admins, uid):
            return
        room = self.db.room(cid)
        if cmd == "/status":
            if not room or not room["consent"] or not room["selected"]:
                state = "Выключено"
            elif not self.db.settings()["due"]:
                state = "На паузе"
            else:
                state = "Включено"
            return await self.tell(
                f"{BRAND}\n{state}. По 4 поста каждые 2 часа. Отключить — /disable.", cid=cid
            )
        if not room or not room["consent"]:
            return await self.tell("Рассылка уже отключена.", cid=cid)
        self.db.consent(cid, "", False)
        with suppress(Failure):
            await self.tell(
                f"Публикации отключены администратором группы.\n{room['title']}\nID  {cid}",
                [[button("Чаты", "rooms:0")]],
            )
        await self.tell(BRAND + "\nРассылка отключена.", cid=cid)

    async def edit_links(self, n, post, append=False, mid=None):
        nonce = secrets.token_hex(6)
        self.form = ("links", n, nonce, post, append)
        current = keyboard(post)
        label = "Добавить ещё" if append else "Кнопки"
        prompt = (
            f"{BRAND}   /   Пост {n}   ·   {label}\n\n"
            "Пришли одним сообщением, по одной кнопке на строку.\n\n"
            "Канал | https://t.me/username\n"
            "Сайт | https://example.com\n\n"
            "Для двух кнопок в одном ряду раздели их через ||. "
            "Можно переслать пост с кнопками, чтобы взять только их."
        )
        rows = []
        if current:
            prompt += "\n\n" + (
                "Добавлю новые строки в конец."
                if append
                else "Новый список заменит текущий после подтверждения."
            )
            labels = "\n".join(
                "  ||  ".join(b["text"] + " | " + (b.get("url") or "копирование текста") for b in row)
                for row in current
            )
            prompt += "\n\nСейчас\n" + labels[:1000] + ("…" if len(labels) > 1000 else "")
            rows.append(
                [
                    button(
                        "Заменить все" if append else "＋ Добавить ещё",
                        ("replace:" if append else "append:") + nonce,
                    ),
                    button("Убрать все", "clearlinks:" + nonce),
                ]
            )
        rows.append([button("‹  К предпросмотру", "draft:" + nonce), button("Отмена", "posts")])
        return await self.tell(prompt, rows, mid=mid)

    async def preview_draft(self, n, post, warnings=None):
        warnings = list(warnings or [])
        fallback = False
        try:
            result = await self.publish(self.owner, post)
            fallback = emoji_ids(post["params"]) != emoji_ids(result)
        except Failure as err:
            if err.code != 400 or not emoji_ids(post["params"]):
                return await self.preview_failed(n, post, err)
            fallback = True
        if fallback:
            post = standard_post(post)
            try:
                result = await self.publish(self.owner, post)
            except Failure as err:
                return await self.preview_failed(n, post, err)
            warnings.append("Telegram не сохранил Premium-эмодзи. Проверь вариант с обычными символами.")
        rows = keyboard(post)
        if rows and not keyboard_matches(post, result):
            return await self.preview_failed(n, post, Failure(400, detail="reply markup"))
        nonce = secrets.token_hex(6)
        self.form = ("save", n, nonce, post)
        count = sum(map(len, rows))
        existing = self.db.posts().get(str(n))
        can_reuse = not count and existing and keyboard(existing)
        if can_reuse:
            warnings.append(
                "У старого поста есть кнопки. Чтобы перенести их, нажми «Вернуть прежние кнопки»."
            )
        title = f"Пост {n}   /   Предпросмотр выше.\nКнопок под постом — {count}."
        if not count:
            title += " Если они нужны, нажми «Кнопки»."
        if warnings:
            title += "\n\n" + "\n".join(warnings)
        save = "Сохранить без Premium" if fallback else "Сохранить"
        if can_reuse:
            save = "Сохранить без кнопок"
        controls = [[button(save, "save:" + nonce), button("🔗 Кнопки", "linkedit:" + nonce)]]
        if can_reuse:
            controls.append([button("Вернуть прежние кнопки", "reuse:" + nonce)])
        controls.append([button("Изменить пост", f"edit:{n}"), button("Отмена", "posts")])
        await self.tell(title + "\n\nСохранить для следующего цикла?", controls)

    async def preview_failed(self, n, post, err):
        if keyboard(post) and err.code == 400:
            await self.tell(
                "Telegram не подтвердил предпросмотр с кнопками. Проверь адреса и количество кнопок. "
                "Сохранённый пост не изменён."
            )
            return await self.edit_links(n, post)
        return await self.tell(
            "Предпросмотр недоступен. Сохранённый пост не изменён. Повтори попытку.",
            [[button("К постам", "posts")]],
        )

    async def room_menu(self, page=0, search="", mid=None):
        part, total, chosen, page, pages = self.db.directory(page, search)
        nonce = secrets.token_hex(5)
        suffix = ":" + nonce if search else ""
        self.form = ("filtered", search, nonce) if search else None
        title = (
            f"Найдено · {total}     Выбрано из них · {chosen}"
            if search
            else f"Всего · {total}     Выбрано · {chosen}"
        )
        text = f"{BRAND}   /   Чаты\n\n{title}     Страница {page + 1} из {pages}\n\n"
        if search:
            text += f"Поиск по названию или ID · {search[:80]}\n"
        if total:
            text += "✓  Группа выбрана для рассылки. Нажми на название, чтобы изменить выбор."
        else:
            text += "Совпадений нет." if search else "Пока нет подключённых групп."
        text += "\n\nПришли ID групп сюда, по одному на строку. Я подключу группы, в которых есть права на публикацию."
        rows = [[button("＋  Добавить по ID", "addchat"), button("🔎  Найти", "findroom")]]
        rows += [
            [
                button(
                    ("✓ " if r["selected"] else "○ ") + r["title"][:27] + f" · {str(r['cid'])[-5:]}",
                    f"pick:{r['cid']}:{1 - r['selected']}:{page}{suffix}",
                )
            ]
            for r in part
        ]
        rows += navigation(page, pages, lambda p: f"rooms:{p}{suffix}")
        rows += [[button("Все группы", "rooms:0") if search else button("Обновить", f"rooms:{page}")], BACK]
        return await self.tell(text, rows, mid=mid)

    async def start_menu(self, posts, rooms, mid, page=0):
        page, pages = page_bounds(len(rooms), page, CHECK_PAGE)
        nonce = secrets.token_hex(6)
        self.form = ("go", (posts, rooms), nonce)
        names = "\n".join(
            f"{r['title'][:45]}  ·  {r['cid']}" for r in rooms[page * CHECK_PAGE : (page + 1) * CHECK_PAGE]
        )
        text = (
            f"{BRAND}   /   Запуск\n\nЗапустить рассылку в выбранные группы?\n"
            "По 4 поста каждые 2 часа, всего 48 в сутки на группу. Первый цикл  ·  "
            + stamp(next_slot(now()))
            + " по Алматы.\n\n"
            + f"Групп · {len(rooms)}     Страница {page + 1} из {pages}\n\n{names}"
        )
        rows = navigation(page, pages, lambda p: f"targets:{nonce}:{p}")
        rows += [[button(f"Подтвердить запуск · {len(rooms)}", "go:" + nonce)], BACK]
        return await self.tell(text, rows, mid=mid)

    def report_card(self, slot, page=0):
        text, page, pages = self.db.report_page(slot, page)
        rows = navigation(page, pages, lambda p: f"run:{slot}:{p}")
        return text, rows + [[button("‹  Отчёты", "reports")], BACK]

    async def handle(self, update):
        if "my_chat_member" in update:
            change = update["my_chat_member"]
            new = change["new_chat_member"]
            cid = change["chat"]["id"]
            room = self.db.room(cid)
            if room and room["consent"] and new.get("status") in ("left", "kicked", "restricted"):
                try:
                    check_send_rights(new, None, self.db.posts())
                except GroupDenied as error:
                    self.db.consent(cid, "", False)
                    await self.tell(f"Публикации в группе {cid} отключены. {error}")
            return
        cb = update.get("callback_query")
        msg = cb.get("message", {}) if cb else update.get("message", {})
        chat = msg.get("chat", {})
        uid = (cb or msg).get("from", {}).get("id")
        text = msg.get("text", "").strip()
        cmd = text.split()[0] if text.startswith("/") else ""
        name, _, target = cmd.partition("@")
        if target and target.lower() != self.me["username"].lower():
            return
        if not cb and chat.get("type") in ("group", "supergroup"):
            return await self.group(msg, name.lower())
        allowed = uid == self.owner == chat.get("id") and chat.get("type") == "private"
        if cb:
            with suppress(Failure):
                await self.api(
                    "answerCallbackQuery",
                    callback_query_id=cb["id"],
                    text="" if allowed else "Только владелец",
                )
        if not allowed:
            if not cb and chat.get("type") == "private" and name.lower() == "/start":
                log.info("Запрос /start с аккаунта, который не совпадает с ADMIN_ID. Доступ закрыт.")
            return
        self.photo_mid = msg["message_id"] if cb and msg.get("photo") else None
        if cb:
            return await self.screen(cb.get("data", ""), msg["message_id"])
        if name.lower() == "/start":
            await self.screen("home")
            await self.owner_menu()
            return
        if name.lower() == "/addchat":
            arg = text[len(cmd) :].strip()
            return await self.add_chat(arg) if arg else await self.screen("addchat")
        if name.lower() == "/chats" and cmd != text:
            self.clock = None
            return await self.room_menu(search=text[len(cmd) :].strip())
        commands = {
            "/cancel": "home",
            "/menu": "home",
            "/posts": "posts",
            "/chats": "rooms:0",
            "/preview": "preview",
            "/pause": "pause",
            "/timer": "clock",
            "/check": "check",
            "/backup": "backup",
            "/restore": "restore",
            "/help": "help",
            "/reports": "reports",
            "/run": "start",
        }
        if name.lower() in commands and cmd == text:
            return await self.screen(commands[name.lower()])
        if self.form and self.form[0] == "chatid":
            return await self.add_chat(text)
        if self.form and self.form[0] == "findroom":
            if not text:
                return await self.tell("Пришли название или ID текстом.")
            return await self.room_menu(search=text)
        if self.form and self.form[0] == "restore":
            return await self.receive_copy(msg)
        if self.form and self.form[0] == "links":
            _, n, _nonce, post, append = self.form
            if msg.get("reply_markup"):
                new, skipped = public_keyboard(msg["reply_markup"])
                if not new or skipped:
                    return await self.tell(
                        "Не все кнопки доступны. Пришли список ссылок текстом или нажми /posts."
                    )
            elif msg.get("forward_origin"):
                return await self.tell(
                    "В пересылке нет кнопок. Пришли их текстом в формате Название | ссылка."
                )
            else:
                try:
                    new = link_rows(text)
                except ValueError as err:
                    return await self.tell(str(err) + "\n\nПример\nКанал | https://t.me/username")
            return await self.preview_draft(
                n, with_keyboard(post, (keyboard(post) if append else []) + new)
            )
        if not self.form or self.form[0] in ("filtered", "nextchat", "go"):
            if not msg.get("forward_origin") and (ids := group_ids(text)):
                return await self.connect_ids(ids)
        if not self.form or self.form[0] != "input":
            return await self.tell("Для подключения группы пришли её ID, например -1001234567890. Для поста выбери позицию в «Постах».")
        n = self.form[1]
        warnings = []
        try:
            post = parse(msg, warnings=warnings)
        except ValueError as e:
            return await self.tell(str(e))
        return await self.preview_draft(n, post, warnings)

    async def screen(self, key, mid=None):
        old = self.form
        action, _, token = key.partition(":")
        if action in ("linkedit", "append", "replace", "clearlinks", "draft", "reuse"):
            expected = "save" if action in ("linkedit", "reuse") else "links"
            if not old or old[0] != expected or token != old[2]:
                return await self.tell("Этот черновик закрыт. Открой /posts.")
            n, post = old[1], old[3]
            if action == "reuse":
                saved = self.db.posts().get(str(n))
                if not saved or not keyboard(saved) or keyboard(post):
                    return await self.tell("Кнопки недоступны. Открой /posts.")
                return await self.preview_draft(n, with_keyboard(post, keyboard(saved)))
            if action in ("draft", "clearlinks"):
                return await self.preview_draft(n, post if action == "draft" else with_keyboard(post, []))
            return await self.edit_links(n, post, append=action == "append", mid=mid)
        if action == "targets":
            nonce, _, number = token.partition(":")
            if not old or old[0] != "go" or nonce != old[2] or not number.isdigit():
                return await self.tell("Список устарел. Открой /run.")
            return await self.start_menu(*old[1], mid, int(number))
        if action == "nextchat":
            if (
                not old
                or old[0] != "nextchat"
                or token != old[2]
                or not old[-1]
                or now() >= old[1]
            ):
                return await self.tell("Список устарел. Открой /addchat снова.")
            pending = old[-1]
            return await self.connect_ids(pending, mid)
        if action in ("addok", "recheck"):
            return await self.tell("Эта кнопка устарела. Просто пришли ID группы в личку.")
        if key.startswith(("save:", "go:", "apply:")) and (
            not old or old[0] != key.split(":")[0] or old[2] != key.split(":")[1]
        ):
            return await self.tell("Кнопка устарела. Используй /menu.")
        self.form = None
        self.clock = None
        db = self.db
        rows = [BACK]
        if action in ("diag", "check"):
            part = (
                db.directory(int(token or 0), selected=True, size=CHECK_PAGE) if action == "check" else None
            )
            text = await self.diagnostics(action == "check", part)
            rows = navigation(part[3], part[4], lambda p: f"check:{p}") if part else []
            rows += [
                [
                    button(
                        "Проверить снова" if part else "Проверить права в чатах", key if part else "check"
                    )
                ],
                [button("Отчёты", "reports"), button("Копии", "backup")],
                BACK,
            ]
        elif key in ("backup", "makecopy", "auto:on", "auto:off"):
            if vault() is None:
                return await self.tell(
                    "Установи зависимости из новой версии и проверь BACKUP_KEY. Нужны минимум 32 символа, если он задан.",
                    [BACK],
                )
            if key.startswith("auto:"):
                db.q("UPDATE luciano_monitor SET auto_copy=? WHERE id=1", int(key == "auto:on"))
            if key == "makecopy":
                try:
                    await self.backup()
                except (Failure, ValueError) as e:
                    return await self.tell(
                        str(e) if isinstance(e, ValueError) else "Файл не доставлен. Повтори позже.", [BACK]
                    )
            status = db.one("SELECT * FROM luciano_monitor WHERE id=1")
            auto = status["auto_copy"]
            keytype = "BACKUP_KEY" if os.getenv("BACKUP_KEY", "").strip() else "токен бота"
            text = (
                BRAND
                + "   /   Копии\n\nПоследняя отправка   ·   "
                + (stamp(status["saved"]) if status["saved"] else "пока нет")
                + "\nАвтокопия   ·   "
                + ("03:15 по Алматы" if auto else "выключена")
                + "\n\nЗашифрованный файл с постами, чатами и историей приходит только тебе в личку. "
                f"Для восстановления нужен тот же ключ ({keytype}). Сохрани его отдельно."
            )
            rows = [
                [button("Получить копию сейчас", "makecopy")],
                [
                    button("Отключить автокопии", "auto:off")
                    if auto
                    else button("Получать ежедневно в 03:15", "auto:on")
                ],
                [button("Восстановить из файла", "restore")],
                BACK,
            ]
        elif key == "restore":
            if (
                db.settings()["due"]
                or db.posts()
                or db.rooms()
                or db.one("SELECT slot FROM luciano_runs LIMIT 1")
            ):
                return await self.tell(
                    "Восстановление доступно только в пустую базу на паузе. Текущие данные защищены.",
                    [BACK],
                )
            self.form = ("restore",)
            text = "Пришли файл .luciano или прежнюю копию с исходным именем. После проверки потребуется подтверждение."
        elif key.startswith("apply:"):
            if now() > old[1]:
                return await self.tell("Подтверждение истекло. Открой /restore.", [BACK])
            try:
                restore_empty(db, old[3])
            except ValueError as e:
                return await self.tell(str(e), [BACK])
            text = "✓ Данные восстановлены. Рассылка на паузе. Снова пришли ID групп в личку и проверь предпросмотр."
        elif key == "posts":
            posts = db.posts()
            kinds = {
                "sendPhoto": "Фото",
                "sendMessage": "Текст",
                "sendVideo": "Видео",
                "sendAnimation": "GIF",
            }
            text = BRAND + "   /   Посты     " + str(len(posts)) + " из 4\n"
            for n, p in posts.items():
                data = p["params"]
                excerpt = " ".join((data.get("text") or data.get("caption") or "Без подписи").split())
                text += (
                    f"\n{n}   {kinds[p['method']]}   ·   "
                    + excerpt[:47]
                    + ("…" if len(excerpt) > 47 else "")
                )
            text += (
                "\n\nСлева — замена поста, справа — его кнопки. Изменения действуют со следующего цикла."
            )
            rows = []
            for n in range(1, 5):
                p = posts.get(str(n))
                row = [button(f"{n}   ·   " + (kinds[p["method"]] if p else "Добавить"), f"edit:{n}")]
                if p:
                    row.append(button(f"🔗 Кнопки · {sum(map(len, keyboard(p)))}", f"links:{n}"))
                rows.append(row)
            rows += [[button("Посмотреть все", "preview")], BACK]
        elif key in ("links:1", "links:2", "links:3", "links:4"):
            p = db.posts().get(key[-1])
            if not p:
                return await self.tell("Сначала загрузи пост в /posts.")
            return await self.edit_links(int(key[-1]), p, mid=mid)
        elif key in ("edit:1", "edit:2", "edit:3", "edit:4"):
            n = int(key[-1])
            self.form = ("input", n)
            text = f"{BRAND}   /   Пост {n}\n\nПришли текст, фото, видео или GIF с подписью. Кнопки со ссылками можно добавить после предпросмотра."
            rows = [[button("Отмена", "posts")]]
        elif key.startswith("save:"):
            db.save(old[1], old[3])
            text = f"✓  Пост {old[1]} сохранён. Заполнено {len(db.posts())} из 4."
            rows = [[button("К постам", "posts"), button("Предпросмотр", "preview")], BACK]
        elif key == "preview":
            posts = db.posts()
            issues = []
            for n, post in posts.items():
                try:
                    result = await self.publish(self.owner, post)
                    if not keyboard_matches(post, result):
                        issues.append(f"Пост {n} · Telegram не подтвердил кнопки. Проверь /posts.")
                except Failure:
                    return await self.tell(f"Не удалось показать пост {n}. Проверь его в /posts.", [BACK])
                await asyncio.sleep(GAP)
            return await self.tell(
                "\n".join([f"Предпросмотр   ·   {len(posts)} / 4\nПубликаций в чаты не было.", *issues]),
                [[button("Изменить", "posts")], BACK],
            )
        elif key == "addchat":
            self.form = ("chatid",)
            text = (
                BRAND
                + "   /   Добавить по ID\n\nПришли ID групп, по одному на строку. Например, -1001234567890."
                f"\n\nЕсли @{self.me['username']} уже администратор, группа подключится сразу. "
                "Если бот обычный участник, нужны твои права администратора и право бота публиковать посты."
            )
            rows = [[button("‹  Чаты", "rooms:0")]]
        elif key == "findroom":
            self.form = ("findroom",)
            text = BRAND + "   /   Поиск\n\nПришли название группы, её ID или часть номера."
            rows = [[button("‹  Чаты", "rooms:0")]]
        elif action in ("rooms", "pick"):
            parts = token.split(":")
            pick = action == "pick"
            if pick:
                cid, flag = parts[:2]
                parts = parts[2:]
            page = int(parts[0])
            search = ""
            if len(parts) > 1:
                if not old or old[0] != "filtered" or parts[1] != old[2]:
                    return await self.tell("Поиск закрыт. Открой /chats снова.")
                search = old[1]
            if pick:
                cid = int(cid)
                room = db.room(cid)
                if flag == "1" and room and room["consent"]:
                    try:
                        await self.group_access(cid, db.posts())
                    except GroupDenied as error:
                        db.consent(cid, "", False)
                        return await self.tell(str(error), [[button("‹  Чаты", "rooms:0")]], mid=mid)
                    except Failure as error:
                        return await self.tell(access_failure(error), [[button("‹  Чаты", "rooms:0")]], mid=mid)
                db.select(cid, flag == "1")
            return await self.room_menu(page, search, mid)
        elif key == "start":
            if db.settings()["due"]:
                return await self.screen("home", mid)
            posts, rooms = db.posts(), db.active()
            if len(posts) != 4 or not rooms:
                return await self.tell(
                    "Нужны четыре поста и хотя бы один разрешённый чат с галочкой.",
                    [[button("Посты", "posts"), button("Чаты", "rooms:0")], BACK],
                    mid=mid,
                )
            return await self.start_menu(posts, rooms, mid)
        elif key.startswith("go:"):
            if old[1] != (db.posts(), db.active()) or not db.start(now()):
                return await self.tell("Настройки изменились. Проверь /menu.")
            return await self.screen("home", mid)
        elif key == "pause":
            db.pause()
            text = "На паузе. Уже начатый запрос может завершиться. Опубликованные сообщения остаются."
        elif key == "clock":
            if mid == self.photo_mid:
                mid = None
            due = db.settings()["due"]
            text = self.timer_text(due)
            rows = [[button("Обновить", "clock")], BACK]
            sent = await self.tell(text, rows, mid=mid)
            if due:
                self.clock = (mid or sent["message_id"], now() + 300)
            return
        elif key == "reports":
            runs = db.all("SELECT slot FROM luciano_runs ORDER BY slot DESC LIMIT 10")
            text = BRAND + ("   /   Последние 10 циклов" if runs else "\nПока нет публикаций.")
            rows = [[button(stamp(r["slot"]), f"run:{r['slot']}")] for r in runs] + [BACK]
        elif key.startswith("run:"):
            slot, _, number = token.partition(":")
            text, rows = self.report_card(int(slot), int(number or 0))
        elif key == "help":
            text = (
                BRAND + "   /   Как начать\n\n1. В /posts заполни четыре позиции и сохрани каждый пост.\n"
                "2. Пришли в личку ID группы, где бот администратор. Если администратор только ты, у бота должно быть право отправлять все посты.\n"
                "3. Проверь «Предпросмотр». Если рассылка на паузе, нажми «Запустить рассылку» и подтверди список.\n\n"
                "Публикации в 00, 02, 04 … 22 по Алматы. /pause ставит всё на паузу. "
                "Отключить одну группу можно в ней через /disable.\n\n"
                "Отчёт   ✓ опубликован   × ошибка   – пропуск   ? нет подтверждения   · ожидание"
            )
        else:
            text, rows = self.dashboard()
            if mid is None and hasattr(self.api, "cover"):
                try:
                    return await self.api.cover(self.owner, text, rows)
                except OSError:
                    log.warning("Нет обложки LUCIANO. Открываю текстовую панель.")
                except Failure as e:
                    if e.code != 400:
                        raise
        await self.tell(text, rows, mid=mid)

    def timer_text(self, due):
        return BRAND + (
            "   /   Алматы\n\n"
            + stamp(due)
            + "\nДо публикации   "
            + countdown(due - now())
            + "\n\nОбновляется раз в 5 секунд в течение 5 минут."
            if due
            else "\nРасписание на паузе."
        )

    async def deliver(self, slot, cid):
        db = self.db
        posts = json.loads(db.one("SELECT batch FROM luciano_runs WHERE slot=?", slot)["batch"])
        while True:
            job = db.one(
                "SELECT * FROM luciano_jobs WHERE slot=? AND cid=? AND state='wait' ORDER BY n LIMIT 1",
                slot,
                cid,
            )
            t = now()
            if not job or t >= slot + GRACE:
                return
            if job["ready"] > t:
                await asyncio.sleep(min(5, job["ready"] - t))
                continue
            # Пока Telegram отвечает, чат могут отключить. Поэтому сначала
            # проверяем права, затем атомарно проверяем выбор и занимаем задание.
            try:
                await self.group_access(cid, posts)
            except GroupDenied as error:
                db.skip_group(slot, cid, str(error), revoke=True)
                return
            except Failure as error:
                db.skip_group(slot, cid, access_failure(error), revoke=error.code in (400, 403))
                return
            t = now()
            if t >= slot + GRACE:
                return
            n = job["n"]
            changed = db.q(
                """UPDATE luciano_jobs SET state='sending',detail=''
                WHERE slot=? AND cid=? AND n=? AND state='wait'
                AND EXISTS(SELECT 1 FROM luciano_rooms WHERE cid=? AND selected=1 AND consent=1)
                AND EXISTS(SELECT 1 FROM luciano_settings WHERE due>0)""",
                slot,
                cid,
                n,
                cid,
            )
            if not changed.rowcount:
                return
            state, detail, mid, ready = "sent", "", None, t
            revoked = False
            try:
                result = await self.publish(cid, posts[str(n)])
                mid = result.get("message_id")
                if not mid:
                    state, detail = "unknown", "Telegram не вернул ID"
                elif not keyboard_matches(posts[str(n)], result):
                    detail = f"№{n} · Telegram не подтвердил кнопки. Проверь пост в группе."
                elif emoji_ids(posts[str(n)]["params"]) != emoji_ids(result):
                    detail = f"№{n} · изменены Premium-эмодзи"
            except Failure as e:
                if e.code in (429, -1):
                    state, detail, ready = "wait", "Ожидание повтора", now() + max(2, e.retry) + 1
                elif e.code == 0 or e.code >= 500:
                    state, detail = "unknown", f"№{n} · нет подтверждения Telegram"
                else:
                    state, detail = "fail", f"№{n} · " + diagnose_error(e.code, e.detail)
                    revoked = e.code == 403 or any(
                        x in e.detail.lower()
                        for x in (
                            "not enough rights",
                            "chat not found",
                            "bot was kicked",
                            "bot is not a member",
                        )
                    )
            with db.tx():
                r = db.room(cid)
                if state == "wait" and (not r["selected"] or not r["consent"] or not db.settings()["due"]):
                    state, detail = "skip", "Отключено"
                db.q(
                    """UPDATE luciano_jobs SET state=?,mid=?,detail=?,ready=?
                        WHERE slot=? AND cid=? AND n=?""",
                    state,
                    mid,
                    detail,
                    ready,
                    slot,
                    cid,
                    n,
                )
                if revoked:
                    db.q("UPDATE luciano_rooms SET consent=0,selected=0 WHERE cid=?", cid)
                    db.cancel(cid)
            if revoked:
                return
            await asyncio.sleep(GAP)

    async def scheduler(self):
        work = {}
        try:
            while True:
                for key, task in list(work.items()):
                    if task.done():
                        task.result()
                        del work[key]
                t = now()
                self.db.tick(t)
                if len(work) < WORKERS:
                    # LIMIT управляет числом параллельных задач, все остальные остаются в БД.
                    for r in self.db.all(
                        """SELECT DISTINCT slot,cid FROM luciano_jobs WHERE state='wait'
                                            ORDER BY slot,cid LIMIT ?""",
                        WORKERS,
                    ):
                        key = (r["slot"], r["cid"])
                        if key not in work:
                            work[key] = asyncio.create_task(self.deliver(*key))
                            if len(work) >= WORKERS:
                                break
                self.heartbeat = time.monotonic()
                await asyncio.sleep(max(0.03, 1.005 - time.time() % 1))
        finally:
            for task in work.values():
                task.cancel()
            await asyncio.gather(*work.values(), return_exceptions=True)

    async def reports(self):
        while True:
            item = self.db.one("""SELECT slot FROM luciano_runs r WHERE reported=0 AND NOT EXISTS(
                SELECT 1 FROM luciano_jobs j WHERE j.slot=r.slot AND j.state IN ('wait','sending'))
                ORDER BY slot LIMIT 1""")
            if item:
                slot = item["slot"]
                try:
                    await self.tell(*self.report_card(slot))
                    self.db.q("UPDATE luciano_runs SET reported=1 WHERE slot=?", slot)
                except Failure as e:
                    log.warning("Отчёт не доставлен, код %s", e.code)
                    await asyncio.sleep(max(30, e.retry))
            await asyncio.sleep(4)

    async def timer(self):
        while True:
            await asyncio.sleep(5)
            if self.clock:
                mid, expires = self.clock
                due = self.db.settings()["due"]
                text = self.timer_text(due)
                if now() >= expires or not due:
                    self.clock = None
                    text = "Обновление приостановлено. Нажми «Обновить»." if due else text
                try:
                    await self.api(
                        "editMessageText",
                        chat_id=self.owner,
                        message_id=mid,
                        text=text,
                        reply_markup={"inline_keyboard": [[button("Обновить", "clock")], BACK]},
                    )
                except Failure:
                    self.clock = None

    async def poll(self, started):
        offset = self.db.settings()["cursor_id"]
        while True:
            try:
                updates = await self.api(
                    "getUpdates",
                    offset=offset,
                    timeout=22 if started.is_set() else 0,
                    allowed_updates=["message", "callback_query", "my_chat_member"],
                )
                self.polled = time.monotonic()
                for u in updates:
                    try:
                        await self.handle(u)
                    except Failure as e:
                        log.warning("Telegram не принял действие, код %s", e.code)
                    except (ValueError, KeyError, TypeError, IndexError) as e:
                        log.warning("Неизвестное обновление %s", type(e).__name__)
                    offset = u["update_id"] + 1
                    self.db.q("UPDATE luciano_settings SET cursor_id=? WHERE id=1", offset)
                    self.polled = time.monotonic()
                if not started.is_set() and len(updates) < 100:
                    started.set()
            except Failure as e:
                if e.code == 409:
                    raise RuntimeError(
                        "Telegram 409. Оставь только один сервис с этим BOT_TOKEN и одну реплику."
                    ) from None
                if e.code in (401, 404):
                    raise RuntimeError(
                        "Telegram отклонил BOT_TOKEN. Проверь токен LUCIANO в Variables."
                    ) from None
                log.warning("Нет связи с Telegram, код %s", e.code)
                await asyncio.sleep(max(3, e.retry))


def configuration():
    token = os.getenv("BOT_TOKEN", "").strip()
    admin = os.getenv("ADMIN_ID", "").strip()
    url = os.getenv("DATABASE_URL", "").strip()
    if not re.fullmatch(r"[1-9][0-9]{0,18}:[A-Za-z0-9_-]+", token):
        raise RuntimeError("Проверь BOT_TOKEN. Вставь полный токен LUCIANO из BotFather без кавычек.")
    if not re.fullmatch(r"[1-9][0-9]{0,15}", admin) or int(admin) >= 2**52:
        raise RuntimeError("ADMIN_ID должен содержать твой личный числовой Telegram ID.")
    if int(admin) == int(token.partition(":")[0]):
        raise RuntimeError("В ADMIN_ID указан ID бота. Введи свой личный Telegram ID.")
    if not (
        url.startswith(("postgres://", "postgresql://"))
        or (url.startswith("sqlite:///") and not os.getenv("RAILWAY_SERVICE_ID"))
    ):
        raise RuntimeError("Задай DATABASE_URL через ссылку на переменную PostgreSQL в Variables.")
    return token, int(admin), url


async def main():
    token, owner, url = configuration()
    async with aiohttp.ClientSession() as http:
        api = Telegram(http, token)
        try:
            me = await api("getMe")
            webhook = await api("getWebhookInfo")
        except Failure as e:
            if e.code in (401, 404):
                raise RuntimeError(
                    "Telegram отклонил BOT_TOKEN. Проверь токен LUCIANO в Variables."
                ) from None
            raise
        if webhook.get("url"):
            raise RuntimeError(
                "У бота уже работает webhook. Укажи BOT_TOKEN отдельного бота LUCIANO без webhook."
            )
        while True:
            try:
                db = DB(url, me["id"], owner)
                break
            except BusyDB:
                log.info("Очередь @%s занята. Жду завершения предыдущего процесса.", me["username"])
                await asyncio.sleep(4)
        bot = Bot(db, api, owner, me)
        stop = asyncio.Event()
        started = asyncio.Event()

        async def health(_):
            try:
                ok = started.is_set() and bot.healthy()
            except Exception:  # noqa: BLE001 — endpoint never exposes database details
                ok = False
            return web.json_response({"ok": ok}, status=200 if ok else 503)

        server = web.Application()
        server.router.add_get("/health", health)
        runner = web.AppRunner(server, access_log=None)
        tasks = []
        try:
            await runner.setup()
            await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", "8080"))).start()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                with suppress(NotImplementedError):
                    loop.add_signal_handler(sig, stop.set)

            async def after_updates():
                await started.wait()
                log.info(
                    "LUCIANO запущен. Бот @%s, ID %s. Расписание %s. Время Алматы.",
                    me["username"],
                    me["id"],
                    "включено" if db.settings()["due"] else "на паузе",
                )
                await bot.scheduler()

            tasks = [
                asyncio.create_task(c)
                for c in (
                    bot.poll(started),
                    after_updates(),
                    bot.reports(),
                    bot.timer(),
                    bot.maintenance(),
                    stop.wait(),
                )
            ]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await runner.cleanup()
            finally:
                db.conn.close()
                for sig in (signal.SIGTERM, signal.SIGINT):
                    with suppress(NotImplementedError):
                        asyncio.get_running_loop().remove_signal_handler(sig)


async def supervise():
    delay = 3
    while True:
        since = time.monotonic()
        try:
            await main()
            return
        except Exception as e:
            temporary = isinstance(e, Failure) or (
                type(e).__module__.startswith("psycopg")
                and any(c.__name__ in {"OperationalError", "InterfaceError"} for c in type(e).__mro__)
            )
            if not temporary:
                raise
            if time.monotonic() - since > 120:
                delay = 3
            wait = max(delay, getattr(e, "retry", 0))
            log.warning("Связь потеряна (%s). Новый запуск через %s с", type(e).__name__, wait)
            for sig in (signal.SIGTERM, signal.SIGINT):
                with suppress(NotImplementedError):
                    asyncio.get_running_loop().remove_signal_handler(sig)
            await asyncio.sleep(wait)
            delay = min(delay * 2, 45)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        asyncio.run(supervise())
    except RuntimeError as e:
        raise SystemExit(str(e)) from None
    except Exception as e:  # noqa: BLE001 — keep connection strings out of logs
        log.error(
            "Запуск прерван (%s). Проверь DATABASE_URL, ADMIN_ID, BOT_TOKEN и соединение.", type(e).__name__
        )
        raise SystemExit(1) from None
