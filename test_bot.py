"""Тесты без реального токена и без внешних отправок."""

import asyncio
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from bot import (
    DB,
    GRACE,
    PERIOD,
    ZONE,
    Bot,
    Failure,
    countdown,
    emoji_ids,
    next_slot,
    parse,
)

ME = {"id": 77, "username": "test_bot"}
OWNER = 111
CHAT = -10012345678
TIME = int(datetime(2026, 12, 31, 23, 59, 59, tzinfo=ZONE).timestamp())
SLOT = TIME + 1
POSTS = [
    {"text": "Привет!", "entities": [{"type": "bold", "offset": 0, "length": 6}]},
    {"photo": [{"file_id": "tiny"}, {"file_id": "big"}], "caption": "Фото"},
    {
        "video": {"file_id": "v"},
        "caption": "🔥",
        "caption_entities": [{"offset": 0, "length": 2, "type": "custom_emoji", "custom_emoji_id": "1234"}],
    },
    {"animation": {"file_id": "gif"}, "document": {"file_id": "gif"}},
]


def msg(text="", uid=OWNER, cid=OWNER, **extra):
    return {
        "message": {
            "from": {"id": uid},
            "chat": {"type": "private" if cid == uid else "supergroup", "id": cid, "title": "Чат"},
            "text": text,
            "message_id": 7,
            **extra,
        }
    }


def cb(key, uid=OWNER):
    return {
        "callback_query": {
            "from": {"id": uid},
            "id": "callback",
            "data": key,
            "message": msg(uid=uid, cid=uid)["message"],
        }
    }


class Fake:
    def __init__(self):
        self.calls = []
        self.errors = []
        self.hook = None
        self.strip = False

    async def __call__(self, method, **kwargs):
        self.calls.append((method, kwargs))
        if method == "getChatAdministrators":
            return [{"status": "administrator", "user": {"id": 123}}]
        if kwargs.get("chat_id") == CHAT:
            if self.hook:
                self.hook()
            if self.errors:
                raise self.errors.pop(0)
        if self.strip:
            kwargs.pop("caption_entities", None)
        return dict(kwargs, message_id=len(self.calls))

    def group(self, cid=CHAT):
        return [(m, k) for m, k in self.calls if k.get("chat_id") == cid]


class Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.gap = patch("bot.GAP", 0)
        self.gap.start()
        self.addCleanup(self.gap.stop)
        self.clock = patch("bot.now", return_value=SLOT)
        self.time = self.clock.start()
        self.addCleanup(self.clock.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = "sqlite:///" + str(Path(self.tmp.name) / "tests.db")
        self.api = Fake()
        self.open()

    def open(self):
        self.db = DB(self.path, 77, OWNER)
        self.bot = Bot(self.db, self.api, OWNER, ME)
        self.addCleanup(self.db.conn.close)

    def setup_run(self, rooms=1):
        for n, p in enumerate(POSTS, 1):
            self.db.save(n, parse(p))
        for i in range(rooms):
            self.db.consent(CHAT - i, str(i), True)
            self.db.select(CHAT - i, True)
        self.assertTrue(self.db.start(TIME))

    def states(self, slot=SLOT):
        return [
            x["state"] for x in self.db.all("SELECT state FROM pulse_jobs WHERE slot=? ORDER BY n", slot)
        ]

    def test_midnight(self):
        self.assertEqual(next_slot(TIME), SLOT)
        self.assertEqual(next_slot(SLOT), SLOT + 7200)
        self.assertEqual(countdown(7200), "02:00:00")
        self.assertEqual(datetime.fromtimestamp(SLOT, ZONE).year, 2027)

    def test_formats(self):
        parsed = [parse(p) for p in POSTS]
        self.assertEqual(
            [p["method"] for p in parsed], ["sendMessage", "sendPhoto", "sendVideo", "sendAnimation"]
        )
        self.assertEqual(parsed[1]["params"]["photo"], "big")
        self.assertEqual(emoji_ids(parsed[2]["params"]), [(0, "1234")])
        self.assertEqual(parsed[0]["params"]["entities"], POSTS[0]["entities"])
        for p in ({"media_group_id": "x", "photo": [{}]}, {"text": "1", "has_protected_content": True}, {}):
            with self.assertRaises(ValueError):
                parse(p)

    async def test_only_owner(self):
        await self.bot.handle(msg("/start", 123, 123))
        self.assertFalse(self.api.calls)
        await self.bot.handle(cb("edit:1", 123))
        self.assertIsNone(self.bot.form)
        await self.bot.handle(msg("/enable", uid=333, cid=CHAT))
        self.assertFalse(self.db.rooms())

    async def test_consent(self):
        await self.bot.handle(msg("/enable@test_bot", uid=123, cid=CHAT))
        self.assertTrue(self.db.room(CHAT)["consent"])
        self.assertFalse(self.db.active())
        await self.bot.handle(cb(f"pick:{CHAT}:1:0"))
        self.assertTrue(self.db.active())
        await self.bot.handle(msg("/disable", uid=123, cid=CHAT))
        await self.bot.handle(cb(f"pick:{CHAT}:1:0"))
        self.assertFalse(self.db.active())
        await self.bot.handle(msg("/enable", uid=123, cid=CHAT))
        self.assertFalse(self.db.active())

    async def test_upload(self):
        await self.bot.handle(cb("edit:3"))
        await self.bot.handle(msg(**POSTS[2]))
        self.assertNotIn("3", self.db.posts())
        key = "save:" + self.bot.form[2]
        await self.bot.handle(cb(key))
        await self.bot.handle(cb(key))
        self.assertEqual(self.db.posts(), {"3": parse(POSTS[2])})
        self.api.strip = True
        await self.bot.handle(cb("edit:2"))
        await self.bot.handle(msg(**POSTS[2]))
        self.assertEqual(self.bot.form[0], "save")
        self.assertNotIn("2", self.db.posts())
        self.assertEqual(emoji_ids(self.bot.form[3]["params"]), [])
        self.assertIn("Premium", self.api.calls[-1][1]["text"])

    async def test_preview(self):
        self.setup_run()
        await self.bot.handle(msg("/preview"))
        self.assertEqual(
            [m for m, k in self.api.calls][:4], ["sendMessage", "sendPhoto", "sendVideo", "sendAnimation"]
        )
        self.assertFalse(self.api.group())

    async def test_start_confirm(self):
        self.assertFalse(self.db.start(TIME))
        self.setup_run()
        self.db.pause()
        await self.bot.handle(msg("/run"))
        nonce = self.bot.form[2]
        self.db.select(CHAT, False)
        await self.bot.handle(cb("go:" + nonce))
        self.assertFalse(self.db.settings()["due"])
        self.db.select(CHAT, True)
        await self.bot.handle(msg("/run"))
        await self.bot.handle(cb("go:" + self.bot.form[2]))
        self.assertEqual(self.db.settings()["due"], SLOT + PERIOD)
        await self.bot.handle(msg("/timer"))
        self.assertIn("02:00:00", self.api.calls[-1][1]["text"])

    async def test_whole_day(self):
        self.setup_run(5)
        for i in range(12):
            t = SLOT + i * PERIOD
            self.time.return_value = t
            self.db.tick(t)
            self.db.tick(t)
            await asyncio.gather(*(self.bot.deliver(t, CHAT - j) for j in range(5)))
            self.assertEqual(self.states(t), ["sent"] * 20)
            await self.bot.deliver(t, CHAT)
        for i in range(5):
            self.assertEqual(len(self.api.group(CHAT - i)), 48)
        self.assertEqual(self.db.settings()["due"], SLOT + 86400)

    async def test_recovery(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.db.q("UPDATE pulse_jobs SET state='sent' WHERE n=1")
        self.db.q("UPDATE pulse_jobs SET state='sending' WHERE n=2")
        self.db.conn.close()
        self.open()
        self.db.tick(SLOT + 20)
        await self.bot.deliver(SLOT, CHAT)
        self.assertEqual(self.states(), ["sent", "unknown", "sent", "sent"])
        self.assertEqual(len(self.api.group()), 2)
        self.assertIn("Нет подтверждения", self.db.report(SLOT))

    async def test_late(self):
        self.setup_run()
        self.db.tick(SLOT + GRACE)
        self.assertFalse(self.states())
        self.assertIn("истекло", self.db.report(SLOT))
        t = SLOT + PERIOD * 4 + 8
        self.time.return_value = t
        self.db.tick(t)
        self.assertIn("Пропущено", self.db.report(SLOT + PERIOD))
        await self.bot.deliver(t - 8, CHAT)
        self.assertEqual(len(self.api.group()), 4)

    async def test_order_and_change(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.db.save(1, parse({"text": "NEW"}))
        await self.bot.deliver(SLOT, CHAT)
        self.assertEqual(self.api.group()[0][1]["text"], "Привет!")
        self.time.return_value = SLOT + PERIOD
        self.db.tick(SLOT + PERIOD)
        await self.bot.deliver(SLOT + PERIOD, CHAT)
        self.assertEqual(self.api.group()[4][1]["text"], "NEW")

    async def test_ambiguous_and_forbidden(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.errors = [Failure(0), Failure(403)]
        await self.bot.deliver(SLOT, CHAT)
        self.assertEqual(self.states(), ["unknown", "fail", "skip", "skip"])
        self.assertFalse(self.db.active())

    async def test_midbatch_consent(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.hook = lambda: self.db.consent(CHAT, "", False)
        await self.bot.deliver(SLOT, CHAT)
        self.assertEqual(self.states(), ["sent", "skip", "skip", "skip"])

    async def test_pause(self):
        self.setup_run()
        self.db.tick(SLOT)
        await self.bot.handle(msg("/pause"))
        self.db.tick(SLOT + PERIOD)
        self.assertFalse(self.db.settings()["due"])
        self.assertEqual(self.states(), ["skip"] * 4)
        self.assertEqual(self.states(SLOT + PERIOD), [])

    async def test_rate_limit(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.errors = [Failure(429, 5)]

        async def fakewait(seconds):
            self.time.return_value += seconds

        with patch("bot.asyncio.sleep", new=fakewait):
            await self.bot.deliver(SLOT, CHAT)
        self.assertEqual(self.states(), ["sent"] * 4)
        self.assertGreaterEqual(self.time.return_value, SLOT + 5)

    async def test_scheduler(self):
        self.setup_run(3)
        task = asyncio.create_task(self.bot.scheduler())
        for _ in range(20):
            await asyncio.sleep(0)
            if self.states() == ["sent"] * 12:
                break
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(self.states(), ["sent"] * 12)

    async def test_binding(self):
        with self.assertRaises(RuntimeError):
            DB(self.path, ME["id"], 222)

    async def test_reconnect(self):
        self.setup_run()
        self.db.tick(SLOT)
        self.api.errors = [Failure(-1, 8)]

        async def fakewait(seconds):
            self.time.return_value += seconds

        with patch("bot.asyncio.sleep", new=fakewait):
            await self.bot.deliver(SLOT, CHAT)
        self.assertEqual(self.states(), ["sent"] * 4)
        self.assertGreaterEqual(self.time.return_value, SLOT + 8)

    async def test_bot_removed(self):
        self.setup_run()
        await self.bot.handle(
            {"my_chat_member": {"chat": {"id": CHAT}, "new_chat_member": {"status": "kicked"}}}
        )
        self.assertFalse(self.db.active())
        self.assertFalse(self.db.room(CHAT)["consent"])

    async def test_redeploy(self):
        self.setup_run(5)
        self.db.conn.close()
        self.open()
        self.assertEqual(len(self.db.active()), 5)
        self.assertEqual(self.db.posts()["2"], parse(POSTS[1]))
        self.assertEqual(self.db.settings()["due"], SLOT)
        self.db.tick(SLOT)
        self.assertEqual(self.states(), ["wait"] * 20)

    async def test_normal_fallback_with_formatting(self):
        from bot import standard_post

        p = parse(
            {
                "text": "🔥 abc",
                "entities": [
                    {"type": "custom_emoji", "custom_emoji_id": "778", "offset": 0, "length": 2},
                    {"type": "bold", "offset": 3, "length": 3},
                ],
            }
        )
        q = standard_post(p)
        self.assertEqual(q["params"]["text"], "🔥 abc")
        self.assertEqual(q["params"]["entities"], p["params"]["entities"][1:])
        self.assertEqual(len(p["params"]["entities"]), 2)

    async def test_old_slot_untouched_until_confirmed(self):
        self.setup_run()
        self.api.strip = True
        await self.bot.handle(cb("edit:1"))
        await self.bot.handle(msg(**POSTS[2]))
        self.assertEqual(self.db.posts()["1"], parse(POSTS[0]))
        await self.bot.handle(cb("save:" + self.bot.form[2]))
        self.assertEqual(self.db.posts()["1"]["params"], {"video": "v", "caption": "🔥"})

    async def test_premium_rejection(self):
        from unittest.mock import AsyncMock

        self.bot.publish = AsyncMock(side_effect=[Failure(400), {"caption": "🔥"}])
        await self.bot.handle(cb("edit:1"))
        await self.bot.handle(msg(**POSTS[2]))
        self.assertEqual(self.bot.form[0], "save")
        self.assertFalse(self.db.posts())

    async def test_new_dashboard(self):
        await self.bot.handle(msg("/start"))
        data = self.api.calls[0][1]
        self.assertIn("PULSE", data["text"])
        self.assertIn("LUCIANO", data["text"])
        self.assertIn("@test_bot", data["text"])
        self.assertEqual(self.api.calls[-1][0], "setMyCommands")
        self.assertEqual(self.api.calls[-1][1]["scope"], {"type": "chat", "chat_id": OWNER})
        self.assertIn("backup", str(data["reply_markup"]))
        query = cb("diag")
        query["callback_query"]["message"]["photo"] = [{}]
        await self.bot.handle(query)
        self.assertEqual(self.api.calls[-1][0], "editMessageCaption")
        self.assertIn("Планировщик", self.api.calls[-1][1]["caption"])
        self.assertTrue(self.bot.healthy())
        self.bot.polled -= 100
        self.assertFalse(self.bot.healthy())

    async def test_monitor(self):
        self.setup_run()
        from unittest.mock import AsyncMock

        self.bot.api = AsyncMock(
            side_effect=[{"status": "member"}, {"permissions": {"can_send_messages": True}}]
        )
        data = await self.bot.diagnostics(True)
        self.assertIn("запрещено", data)
        self.assertIn("видео", data)
        self.assertEqual(self.bot.api.await_count, 2)

    @patch.dict("os.environ", BACKUP_KEY="x" * 42)
    async def test_encrypted_restore(self):
        from bot import read_copy, restore_empty

        self.setup_run()
        self.db.tick(SLOT)
        await self.bot.backup()
        method, params = self.api.calls[-1]
        self.assertEqual((method, params["chat_id"]), ("sendDocument", OWNER))
        blob = params["document"]
        self.assertNotIn(b"sendVideo", blob)
        info = read_copy(blob, 77, OWNER)
        for bad, bid in ((blob, 78), (blob[1:], 77)):
            with self.assertRaises(ValueError):
                read_copy(bad, bid, OWNER)
        with self.assertRaises(ValueError):
            restore_empty(self.db, info)
        clean = DB("sqlite:///:memory:", 77, OWNER)
        self.addCleanup(clean.conn.close)
        restore_empty(clean, info)
        self.assertEqual(clean.posts(), self.db.posts())
        self.assertFalse(clean.settings()["due"])
        self.assertFalse(clean.active())
        self.assertEqual(
            clean.one("SELECT count(*) AS total FROM pulse_jobs WHERE state='skip'")["total"], 4
        )

    @patch.dict("os.environ", BACKUP_KEY="x" * 42)
    async def test_restore_confirmation(self):
        from unittest.mock import AsyncMock

        from bot import archive, encode_copy

        db = DB("sqlite:///:memory:", 77, OWNER)
        self.addCleanup(db.conn.close)
        db.save(1, parse(POSTS[0]))
        blob = encode_copy(archive(db))
        self.api.download = AsyncMock(return_value=blob)
        await self.bot.handle(msg("/restore"))
        await self.bot.handle(
            msg(document={"file_id": "id", "file_name": "abc.pulse", "file_size": len(blob)})
        )
        self.assertFalse(self.db.posts())
        await self.bot.handle(cb("apply:" + self.bot.form[2]))
        self.assertEqual(self.db.posts(), db.posts())

    @patch.dict("os.environ", BACKUP_KEY="x" * 42)
    async def test_auto_guard(self):
        await self.bot.handle(cb("auto:on", uid=123))
        self.assertEqual(self.db.one("SELECT auto_copy FROM pulse_monitor")["auto_copy"], 0)
        await self.bot.handle(cb("auto:on"))
        self.assertEqual(self.db.one("SELECT auto_copy FROM pulse_monitor")["auto_copy"], 1)

    async def test_multipart_cover(self):
        from aiohttp import ClientSession, web
        from aiohttp.test_utils import TestServer
        from bot import Telegram

        payloads = []

        async def upload(req):
            if req.content_type == "multipart/form-data":
                fields = await req.post()
                self.assertEqual(fields["photo"].content_type, "image/png")
                payloads.append(fields["photo"].file.read(8))
            else:
                payloads.append((await req.json())["photo"])
            return web.json_response({"ok": True, "result": {"photo": [{"file_id": "cached"}]}})

        app = web.Application()
        app.router.add_post("/sendPhoto", upload)

        async def commands(req):
            self.assertEqual((await req.json())["scope"], {"type": "chat", "chat_id": OWNER})
            return web.json_response({"ok": True, "result": True})

        app.router.add_post("/setMyCommands", commands)
        async with TestServer(app) as server, ClientSession() as session:
            api = Telegram(session, "77:mock")
            api.url = str(server.make_url("/"))
            self.bot.api = api
            await self.bot.handle(msg("/start"))
            await self.bot.handle(msg("/menu"))
        self.assertEqual(payloads, [b"\x89PNG\r\n\x1a\n", "cached"])

    def lookup(self, admin=True):
        self.chat = {"type": "supergroup", "title": "Группа", "id": CHAT}
        self.member = {"status": "member"}

        async def api(method, **kw):
            if method == "getChat":
                self.assertEqual(kw["chat_id"], CHAT)
                return self.chat
            if method == "getChatMember":
                self.assertEqual(kw["user_id"], ME["id"])
                return self.member
            if method == "getChatAdministrators" and admin:
                return [{"status": "creator", "user": {"id": OWNER}}]
            return await self.api(method, **kw)

        self.bot.api = api

    def action(self):
        return self.api.calls[-1][1]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]

    async def test_add_by_id(self):
        self.lookup()
        await self.bot.handle(msg("/chats"))
        self.assertEqual(self.action(), "addchat")
        await self.bot.handle(cb("addchat"))
        await self.bot.handle(msg("10012345678"))
        self.assertEqual(self.bot.form, ("chatid",))
        await self.bot.handle(msg(str(CHAT)))
        key = self.action()
        self.assertFalse(self.db.room(CHAT))
        await self.bot.handle(cb(key, uid=123))
        self.assertFalse(self.db.room(CHAT))
        await self.bot.handle(cb(key))
        self.assertEqual(self.db.active()[0]["cid"], CHAT)
        self.assertFalse(self.db.settings()["due"])
        await self.bot.handle(msg(f"/addchat {CHAT}"))
        self.assertIn("уже выбрана", self.api.calls[-1][1]["text"])
        self.assertFalse(self.api.group())
        self.assertEqual(len(self.db.rooms()), 1)
        self.db.consent(CHAT, "", False)
        await self.bot.handle(cb(key))
        self.assertFalse(self.db.active())

    async def test_group_approval(self):
        self.lookup(False)
        await self.bot.handle(msg(f"/addchat {CHAT}"))
        self.assertTrue(self.action().startswith("recheck:"))
        key = self.action()
        await self.bot.handle(msg("/enable@test_bot", uid=123, cid=CHAT))
        await self.bot.handle(cb(key))
        self.assertTrue(self.action().startswith("addok:"))
        await self.bot.handle(cb(self.action()))
        self.assertTrue(self.db.active())
        await self.bot.handle(msg("/disable", uid=123, cid=CHAT))
        self.assertFalse(self.db.active())

    async def test_revoke_before_confirm(self):
        self.lookup(False)
        self.db.consent(CHAT, "Test", True)
        await self.bot.handle(msg(f"/addchat {CHAT}"))
        key = self.action()
        self.db.consent(CHAT, "", False)
        await self.bot.handle(cb(key))
        self.assertFalse(self.db.active())
        self.assertTrue(self.action().startswith("recheck:"))

    async def test_validation(self):
        self.lookup()
        for kind, status in [("channel", "member"), ("supergroup", "left"), ("supergroup", "restricted")]:
            self.chat["type"] = kind
            self.member["status"] = status
            await self.bot.handle(msg(f"/addchat {CHAT}"))
            self.assertEqual(self.action(), "addchat")
        self.assertFalse(self.db.room(CHAT))

    async def test_rename_and_expiry(self):
        self.lookup()
        await self.bot.handle(msg(f"/addchat {CHAT}"))
        key = self.action()
        self.chat["title"] = "Другая"
        await self.bot.handle(cb(key))
        self.assertNotEqual(self.action(), key)
        self.time.return_value += 301
        await self.bot.handle(cb(self.action()))
        self.assertFalse(self.db.room(CHAT))

    def markup(self):
        return {
            "inline_keyboard": [
                [
                    {"text": "Пример", "url": "https://example.com/a?x=a%20b&y=3#id", "style": "success"},
                    {"text": "Канал", "url": "https://t.me/+EXAMPLE-test"},
                ],
                [{"text": "Бот", "url": "https://t.me/test_bot?start=test_ABC-2"}],
                [{"text": "Копировать", "copy_text": {"text": "TEST"}}],
            ]
        }

    async def test_forward_all_media_preview_redeploy_and_deliver(self):
        self.setup_run(3)
        for n, p in enumerate(POSTS, 1):
            await self.bot.handle(cb(f"edit:{n}"))
            await self.bot.handle(msg(**p, reply_markup=self.markup(), forward_origin={"type": "channel"}))
            self.assertEqual(self.api.calls[-2][1]["reply_markup"], self.markup())
            self.assertNotIn("reply_markup", self.db.posts()[str(n)]["params"])
            await self.bot.handle(cb(self.action()))
            self.assertEqual(self.db.posts()[str(n)]["params"]["reply_markup"], self.markup())
        self.db.conn.close()
        self.open()
        self.api.calls.clear()
        await self.bot.handle(msg("/preview"))
        self.assertEqual([x["reply_markup"] for _, x in self.api.calls[:4]], [self.markup()] * 4)
        self.assertFalse(self.api.group())
        self.db.tick(SLOT)
        self.db.save(1, parse({"text": "Обновлено"}))
        for i in range(3):
            await self.bot.deliver(SLOT, CHAT - i)
            self.assertEqual([x["reply_markup"] for _, x in self.api.group(CHAT - i)], [self.markup()] * 4)
        self.assertEqual(self.states(), ["sent"] * 12)

    async def test_manual_links_owner_confirm_and_stale(self):
        self.setup_run()
        await self.bot.handle(cb("links:1", uid=444))
        self.assertFalse(self.bot.form)
        await self.bot.handle(msg("/posts"))
        await self.bot.handle(cb("links:1"))
        await self.bot.handle(msg("Бот | @test_bot || Сайт | https://example.com\nЧат | t.me/+EXAMPLE"))
        buttons = self.api.calls[-2][1]["reply_markup"]["inline_keyboard"]
        self.assertEqual([len(x) for x in buttons], [2, 1])
        self.assertEqual(buttons[0][0]["url"], "https://t.me/test_bot")
        self.assertEqual(buttons[1][0]["url"], "https://t.me/+EXAMPLE")
        self.assertEqual(self.db.posts()["1"], parse(POSTS[0]))
        stale = self.action()
        await self.bot.handle(cb("linkedit:" + self.bot.form[2]))
        await self.bot.handle(cb("append:" + self.bot.form[2]))
        await self.bot.handle(msg("Подробности | https://example.com/news"))
        save = self.action()
        await self.bot.handle(cb(stale))
        await self.bot.handle(cb(save, uid=123))
        self.assertEqual(self.db.posts()["1"], parse(POSTS[0]))
        await self.bot.handle(cb(save))
        params = self.db.posts()["1"]["params"]
        self.assertEqual(params["entities"], POSTS[0]["entities"])
        self.assertEqual(len(params["reply_markup"]["inline_keyboard"]), 3)
        self.assertEqual(self.db.settings()["due"], SLOT)
        await self.bot.handle(cb("links:1"))
        await self.bot.handle(cb("clearlinks:" + self.bot.form[2]))
        self.assertEqual(self.db.posts()["1"]["params"], params)
        await self.bot.handle(cb(self.action()))
        self.assertEqual(self.db.posts()["1"], parse(POSTS[0]))

    async def test_link_draft_and_cancel(self):
        await self.bot.handle(cb("edit:3"))
        await self.bot.handle(msg(**POSTS[3]))
        await self.bot.handle(cb("linkedit:" + self.bot.form[2]))
        await self.bot.handle(msg("Тест | https://example.com"))
        self.assertEqual(self.api.calls[-2][1]["animation"], "gif")
        save = self.action()
        await self.bot.handle(msg("/cancel"))
        await self.bot.handle(cb(save))
        self.assertFalse(self.db.posts())

    async def test_forward_keyboard_only(self):
        self.setup_run()
        await self.bot.handle(cb("links:2"))
        await self.bot.handle(msg("Другой текст", reply_markup=self.markup()))
        await self.bot.handle(cb(self.action()))
        params = self.db.posts()["2"]["params"]
        self.assertEqual(params["reply_markup"], self.markup())
        self.assertEqual(params["photo"], "big")
        self.assertEqual(params["caption"], "Фото")
        self.assertNotIn("text", params)

    async def test_never_copy_other_bots_callbacks(self):
        markup = self.markup()
        markup["inline_keyboard"].append(
            [
                {"text": "x", "callback_data": "pause"},
                {"text": "y", "web_app": {"url": "https://example.com"}},
                {"text": "z", "url": "javascript:alert(1)"},
                {"text": "q", "pay": True},
            ]
        )
        await self.bot.handle(cb("edit:1"))
        await self.bot.handle(msg("Образец", reply_markup=markup))
        self.assertEqual(self.api.calls[-2][1]["reply_markup"], self.markup())
        self.assertIn("Не перенесено кнопок — 4", self.api.calls[-1][1]["text"])
        self.assertFalse(self.db.posts())

    async def test_reject_broken_addresses(self):
        self.setup_run()
        await self.bot.handle(cb("links:2"))
        for href in [
            "нет",
            "javascript:x",
            "https://",
            "https://example.com:bad",
            "https://user:pass@example.com",
            "http://[xyz",
            "tg://settings",
            "https://bad addr",
            "https://test.com\nне ссылка",
        ]:
            await self.bot.handle(msg("Тест | " + href))
            self.assertEqual(self.bot.form[0], "links")
            self.assertEqual(self.db.posts()["2"], parse(POSTS[1]))
        self.assertFalse(self.api.group())

    async def test_missing_buttons_prevent_save_and_report_without_duplicate(self):
        self.setup_run()
        from unittest.mock import AsyncMock

        self.bot.publish = AsyncMock(return_value={"message_id": 19})
        await self.bot.handle(cb("links:1"))
        await self.bot.handle(msg("Канал | https://example.com"))
        self.assertEqual(self.bot.form[0], "links")
        self.assertEqual(self.db.posts()["1"], parse(POSTS[0]))
        self.db.save(1, parse({"text": "abc", "reply_markup": self.markup()}))
        self.db.tick(SLOT)
        await self.bot.deliver(SLOT, CHAT)
        await self.bot.deliver(SLOT, CHAT)
        self.assertEqual(self.bot.publish.await_count, 5)
        self.assertIn("не подтвердил кнопки", self.db.report(SLOT))

    async def test_buttons_survive_emoji_fallback(self):
        self.api.strip = True
        await self.bot.handle(cb("edit:3"))
        await self.bot.handle(msg(**POSTS[2], reply_markup=self.markup()))
        await self.bot.handle(cb(self.action()))
        params = self.db.posts()["3"]["params"]
        self.assertNotIn("caption_entities", params)
        self.assertEqual(params["reply_markup"], self.markup())

    @patch.dict("os.environ", BACKUP_KEY="x" * 42)
    async def test_keyboard_backup(self):
        import json

        from bot import archive, encode_copy, read_copy, restore_empty

        self.db.save(1, parse({"text": "OK", "reply_markup": self.markup()}))
        info = archive(self.db)
        clean = DB("sqlite:///:memory:", 77, OWNER)
        self.addCleanup(clean.conn.close)
        restore_empty(clean, read_copy(encode_copy(info), 77, OWNER))
        self.assertEqual(clean.posts(), self.db.posts())
        post = json.loads(info["posts"][0]["body"])
        post["params"]["reply_markup"]["inline_keyboard"][0].append(
            {"text": "test", "callback_data": "backup"}
        )
        info["posts"][0]["body"] = json.dumps(post)
        with self.assertRaises(ValueError):
            read_copy(encode_copy(info), 77, OWNER)

    async def test_wire_markup_in_group_and_text_links(self):
        from aiohttp import ClientSession, web
        from aiohttp.test_utils import TestServer
        from bot import Telegram, keyboard_matches

        received = []

        async def send(req):
            obj = await req.json()
            received.append(obj)
            return web.json_response({"ok": True, "result": dict(obj, message_id=87)})

        app = web.Application()
        app.router.add_post("/sendPhoto", send)
        source = dict(
            POSTS[1],
            caption_entities=[
                {"type": "text_link", "url": "https://example.com", "offset": 0, "length": 4}
            ],
            reply_markup=self.markup(),
        )
        async with TestServer(app) as server, ClientSession() as session:
            api = Telegram(session, "77:mock")
            api.url = str(server.make_url("/"))
            self.bot.api = api
            p = parse(source)
            result = await self.bot.publish(CHAT, p)
            self.assertTrue(keyboard_matches(p, result))
        self.assertEqual(received[0]["reply_markup"], self.markup())
        self.assertEqual(received[0]["caption_entities"], source["caption_entities"])
        self.assertEqual(received[0]["chat_id"], CHAT)

    def keys(self):
        rows = self.api.calls[-1][1]["reply_markup"]["inline_keyboard"]
        keys = [b["callback_data"] for row in rows for b in row]
        self.assertTrue(all(0 < len(k.encode()) <= 64 for k in keys))
        return keys

    def lookup_many(self, admin=True):
        async def api(method, **kw):
            if method == "getChat":
                cid = kw["chat_id"]
                return {"id": cid, "type": "supergroup", "title": f"Группа {cid}"}
            if method == "getChatMember":
                return {"status": "member"}
            if method == "getChatAdministrators" and admin:
                return [{"status": "creator", "user": {"id": OWNER}}]
            return await self.api(method, **kw)

        self.bot.api = api

    async def test_list_add_dedupe_skip_and_permissions(self):
        self.lookup_many(False)
        self.db.consent(CHAT - 1, "Тест", True)
        self.db.consent(CHAT - 2, "Тест", True)
        await self.bot.handle(msg(f"/addchat {CHAT}\n{CHAT - 1},{CHAT - 1}; {CHAT - 2}"))
        self.assertTrue(self.action().startswith("recheck:"))
        skip = next(k for k in self.keys() if k.startswith("nextchat:"))
        await self.bot.handle(cb(skip, uid=123))
        self.assertEqual(self.bot.form[0], "recheck")
        await self.bot.handle(cb(skip))
        self.assertTrue(self.action().startswith("addok:"))
        confirm = self.action()
        await self.bot.handle(cb(confirm))
        more = self.action()
        self.assertTrue(more.startswith("nextchat:"))
        await self.bot.handle(cb(more))
        self.assertIn(str(CHAT - 2), self.api.calls[-1][1]["text"])
        confirm2 = self.action()
        await self.bot.handle(cb(confirm))
        self.assertEqual(len(self.db.active()), 1)
        self.db.consent(CHAT - 2, "", False)
        await self.bot.handle(cb(confirm2))
        self.assertTrue(self.action().startswith("recheck:"))
        self.assertFalse(any(k.startswith("nextchat:") for k in self.keys()))
        self.assertEqual([x["cid"] for x in self.db.active()], [CHAT - 1])
        self.assertFalse(self.db.room(CHAT))

    async def test_large_id_list_confirmed_one_by_one(self):
        self.lookup_many()
        ids = [-1001234567890 - i for i in range(120)]
        await self.bot.handle(cb("addchat"))
        await self.bot.handle(msg("\n".join(map(str, ids))))
        for i, cid in enumerate(ids):
            self.assertIn(str(cid), self.api.calls[-1][1]["text"])
            self.assertTrue(self.action().startswith("addok:"))
            self.assertEqual(i, self.db.active_count())
            await self.bot.handle(cb(self.action()))
            if i + 1 < len(ids):
                self.assertTrue(self.action().startswith("nextchat:"))
                await self.bot.handle(cb(self.action()))
        self.assertEqual(self.db.active_count(), 120)
        self.assertFalse(self.db.settings()["due"])
        self.assertTrue(all(data.get("chat_id", OWNER) == OWNER for method, data in self.api.calls))
        self.db.conn.close()
        self.open()
        self.assertEqual(self.db.active_count(), 120)

    async def test_directory_stable_and_search(self):
        for i in range(25):
            self.db.consent(CHAT - i, f"Зал {i:02}", True)
        self.db.consent(CHAT - 30, "Зал 30", True)
        self.db.consent(CHAT - 30, "", False)
        self.db.consent(CHAT - 40, "100%_!", True)
        self.assertEqual(self.db.directory(0, "%_!")[1], 1)
        await self.bot.handle(cb("findroom"))
        await self.bot.handle(msg("зал"))
        self.assertIn("Найдено · 25", self.api.calls[-1][1]["text"])
        await self.bot.handle(cb(next(k for k in self.keys() if k.startswith("rooms:4:"))))
        picked = next(k for k in self.keys() if k.startswith("pick:"))
        self.assertIn(str(CHAT - 24), picked)
        await self.bot.handle(cb(picked))
        self.assertTrue(self.db.room(CHAT - 24)["selected"])
        self.assertIn("Страница 5 из 5", self.api.calls[-1][1]["text"])
        self.assertIn("Выбрано из них · 1", self.api.calls[-1][1]["text"])
        await self.bot.handle(msg(f"/chats {CHAT - 23}"))
        self.assertIn("Найдено · 1", self.api.calls[-1][1]["text"])
        await self.bot.handle(cb(picked))
        self.assertIn("закрыт", self.api.calls[-1][1]["text"])
        await self.bot.handle(cb("rooms:99999"))
        self.assertIn("Всего · 26", self.api.calls[-1][1]["text"])

    async def test_go_multiple_pages_revalidate(self):
        self.setup_run(37)
        self.db.pause()
        await self.bot.handle(msg("/run"))
        self.assertIn("Групп · 37", self.api.calls[-1][1]["text"])
        await self.bot.handle(
            cb(next(k for k in self.keys() if k.startswith("targets:") and k.endswith(":4")))
        )
        self.assertIn("Страница 5 из 5", self.api.calls[-1][1]["text"])
        self.db.consent(CHAT - 20, "", False)
        await self.bot.handle(cb(next(k for k in self.keys() if k.startswith("go:"))))
        self.assertFalse(self.db.settings()["due"])
        await self.bot.handle(msg("/run"))
        await self.bot.handle(cb(next(k for k in self.keys() if k.startswith("go:"))))
        self.assertTrue(self.db.settings()["due"])

    async def test_check_past_ten(self):
        from unittest.mock import AsyncMock

        self.setup_run(25)
        self.bot.api = AsyncMock(return_value={"status": "administrator"})
        await self.bot.handle(msg("/check"))
        await self.bot.handle(cb("check:3"))
        checked = [
            c.kwargs["chat_id"] for c in self.bot.api.await_args_list if c.args[0] == "getChatMember"
        ]
        self.assertEqual(len(checked), 9)
        self.assertIn(self.db.active()[-1]["cid"], checked)
        self.assertIn("Страница 4 из 4", self.bot.api.await_args_list[-1].kwargs["text"])

    async def test_queue_beyond_parallelism_and_revocation(self):
        self.setup_run(63)
        self.db.tick(SLOT)
        self.db.consent(CHAT, "", False)
        original = asyncio.sleep

        async def yield_now(_):
            await original(0)

        with patch("bot.asyncio.sleep", new=yield_now):
            task = asyncio.create_task(self.bot.scheduler())
            try:
                for _ in range(100):
                    await original(0)
                    if len(self.api.calls) == 248:
                        break
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertFalse(self.api.group(CHAT))
        self.assertEqual(self.states().count("sent"), 248)
        self.assertEqual(self.states().count("skip"), 4)
        for i in range(1, 63):
            self.assertEqual(
                [m for m, _ in self.api.group(CHAT - i)],
                ["sendMessage", "sendPhoto", "sendVideo", "sendAnimation"],
            )

    async def test_full_report_pages_1000(self):
        self.setup_run(1000)
        self.db.consent(CHAT - 1001, "Нет выбора", True)
        self.db.tick(SLOT)
        self.db.tick(SLOT)
        self.assertEqual(len(self.states()), 4000)
        self.db.q("UPDATE pulse_jobs SET state='sent'")
        self.db.q("UPDATE pulse_jobs SET state='fail',detail=? WHERE cid=?", "🔥" * 100, CHAT)
        await self.bot.handle(cb(f"run:{SLOT}"))
        self.assertIn("3996 из 4000", self.api.calls[-1][1]["text"])
        _, _, pages = self.db.report_page(SLOT, 0)
        seen = set()
        for page in range(pages):
            text, number, count = self.db.report_page(SLOT, page)
            self.assertEqual((number, count), (page, pages))
            self.assertLessEqual(len(text.encode("utf-16-le")), 8192)
            seen.update(int(s.split(" · ")[-1]) for s in text.splitlines() if " · -100" in s)
        self.assertEqual(seen, {CHAT - i for i in range(1000)})
        await self.bot.handle(cb(f"run:{SLOT}:{pages - 1}"))
        self.assertIn(str(CHAT), self.api.calls[-1][1]["text"])
