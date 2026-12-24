"""Тесты версии LUCIANO. Все запросы Telegram локальные или имитируются."""

import asyncio
import os
import unittest
from unittest.mock import AsyncMock, patch
from urllib.parse import urlsplit

import bot
from test_bot import CHAT, ME, OWNER, POSTS, SLOT, TIME, Fake, cb, msg


class Luciano(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = bot.DB("sqlite:///:memory:", ME["id"], OWNER)
        self.addCleanup(self.db.conn.close)
        self.api = Fake()
        self.app = bot.Bot(self.db, self.api, OWNER, ME)

    async def test_personal_menu_and_initial_pause(self):
        await self.app.handle(msg("/start", uid=456, cid=456))
        self.assertEqual(self.api.calls, [])
        await self.app.handle(msg("/start luciano"))
        await self.app.handle(msg("/start"))
        self.assertEqual(
            [name for name, _ in self.api.calls], ["sendMessage", "setMyCommands", "sendMessage"]
        )
        data = self.api.calls[1][1]
        self.assertEqual(data["scope"], {"type": "chat", "chat_id": OWNER})
        self.assertTrue(
            {"posts", "chats", "reports", "pause", "preview", "run"}
            <= {c["command"] for c in data["commands"]}
        )
        self.assertFalse(self.db.settings()["due"])
        self.assertFalse(self.db.active())
        self.assertFalse(self.api.group())

    async def test_reuse_previous_buttons_requires_review(self):
        saved = bot.parse(
            {
                "text": "Вчера",
                "reply_markup": {
                    "inline_keyboard": [
                        [{"text": "Канал", "url": "https://example.com/news", "style": "primary"}]
                    ]
                },
            }
        )
        self.db.save(3, saved)
        await self.app.handle(cb("edit:3"))
        await self.app.handle(msg(**POSTS[1]))
        nonce = self.app.form[2]
        self.assertIn("reuse:" + nonce, str(self.api.calls[-1]))
        await self.app.handle(cb("reuse:" + nonce, uid=222))
        self.assertFalse(bot.keyboard(self.app.form[3]))
        await self.app.handle(cb("reuse:" + nonce))
        self.assertEqual(bot.keyboard(self.app.form[3]), bot.keyboard(saved))
        self.assertEqual(self.app.form[3]["params"]["photo"], "big")
        self.assertEqual(self.db.posts()["3"], saved)
        await self.app.handle(cb("save:" + nonce))
        self.assertEqual(self.db.posts()["3"], saved)
        await self.app.handle(cb("save:" + self.app.form[2]))
        result = self.db.posts()["3"]
        self.assertEqual(bot.keyboard(result), bot.keyboard(saved))
        self.assertEqual(result["params"]["caption"], "Фото")
        self.assertFalse(self.api.group())

    async def test_group_without_supergroup_prefix(self):
        cid = -87654321

        async def lookup(name, **kw):
            if name == "getChat":
                return {"id": cid, "type": "group", "title": "Закрытая группа"}
            if name == "getChatMember":
                return {"status": "administrator"}
            if name == "getChatAdministrators":
                return [{"status": "creator", "user": {"id": OWNER}}]
            return await self.api(name, **kw)

        self.app.api = lookup
        await self.app.handle(msg(f"/addchat {cid}"))
        self.assertEqual(self.app.form[0], "addok")
        self.assertIsNone(self.db.room(cid))
        await self.app.handle(cb("addok:" + self.app.form[2]))
        self.assertEqual(self.db.active()[0]["cid"], cid)
        self.assertFalse(self.api.group(cid))

    async def test_missing_cover_fallback(self):
        self.api.cover = AsyncMock(side_effect=FileNotFoundError())
        with self.assertLogs(level="WARNING"):
            await self.app.handle(msg("/start"))
        method, body = self.api.calls[0]
        self.assertEqual((method, body["chat_id"]), ("sendMessage", OWNER))
        self.assertIn("LUCIANO", body["text"])
        self.assertTrue(body["reply_markup"]["inline_keyboard"])

    async def test_title_on_all_sections(self):
        with patch.dict(os.environ, BACKUP_KEY="x" * 38):
            for command in ("menu", "posts", "chats", "check", "help", "reports", "timer", "backup"):
                await self.app.handle(msg("/" + command))
                body = self.api.calls[-1][1]
                self.assertIn(bot.BRAND, body["text"], command)
                self.assertLessEqual(len(body["text"].encode("utf-16-le")), 2048)
                for row in body["reply_markup"]["inline_keyboard"]:
                    for item in row:
                        self.assertLessEqual(len(item["callback_data"].encode()), 64)
            self.assertFalse(self.api.group())

    @patch.dict(os.environ, BACKUP_KEY="z" * 42)
    def test_backup_edition_owner_and_identity(self):
        info = bot.archive(self.db)
        blob = bot.encode_copy(info)
        self.assertEqual(bot.read_copy(blob, ME["id"], OWNER)["edition"], "luciano")
        for bid, owner in [(ME["id"] + 1, OWNER), (ME["id"], OWNER + 1)]:
            with self.assertRaises(ValueError):
                bot.read_copy(blob, bid, owner)
        info.pop("edition")
        with self.assertRaises(ValueError):
            bot.read_copy(bot.encode_copy(info), ME["id"], OWNER)

    def test_config_hints_and_secrets(self):
        env = {
            "BOT_TOKEN": "77:example_test_only",
            "ADMIN_ID": str(OWNER),
            "DATABASE_URL": "postgresql://localhost/sample",
            "RAILWAY_SERVICE_ID": "test",
        }
        with patch.dict(os.environ, env):
            self.assertEqual(bot.configuration(), (env["BOT_TOKEN"], OWNER, env["DATABASE_URL"]))
            for key, bad in (
                ("BOT_TOKEN", "bad value"),
                ("ADMIN_ID", "@user"),
                ("ADMIN_ID", "77"),
                ("DATABASE_URL", "sqlite:///test.db"),
                ("DATABASE_URL", ""),
            ):
                with patch.dict(os.environ, {key: bad}):
                    with self.assertRaisesRegex(RuntimeError, key) as err:
                        bot.configuration()
                    self.assertNotIn(env["BOT_TOKEN"], str(err.exception))

    async def test_existing_webhook_is_not_overwritten(self):
        with (
            patch.dict(
                os.environ,
                BOT_TOKEN="77:just_for_testing",
                ADMIN_ID=str(OWNER),
                DATABASE_URL="postgresql://localhost/test",
            ),
            patch("bot.DB") as db,
            patch("bot.Telegram") as tg,
        ):
            tg.return_value = AsyncMock(side_effect=[ME, {"url": "https://example.com/active"}])
            with self.assertRaisesRegex(RuntimeError, "webhook"):
                await bot.main()
            db.assert_not_called()
            self.assertEqual(
                [c.args[0] for c in tg.return_value.await_args_list], ["getMe", "getWebhookInfo"]
            )

    async def test_no_data_leak_on_permission_error(self):
        self.app.api = AsyncMock(side_effect=bot.Failure(409))
        with self.assertRaisesRegex(RuntimeError, "409"):
            await self.app.poll(asyncio.Event())
        self.assertEqual(self.db.settings()["cursor_id"], 0)

    async def test_brand_cover_exact_png(self):
        p = bot.COVER_PATH.read_bytes()
        self.assertEqual(p[:8], b"\x89PNG\r\n\x1a\n")
        self.assertEqual((int.from_bytes(p[16:20]), int.from_bytes(p[20:24])), (640, 360))


# TEST_PG_URL is only for a disposable local cluster. Production DATABASE_URL is never used.
TEST_PG_URL = os.getenv("TEST_PG_URL", "")


@unittest.skipUnless(TEST_PG_URL, "Не указан адрес локальной тестовой PostgreSQL")
class PostgresLuciano(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        import secrets

        import psycopg
        from psycopg import sql

        url = urlsplit(TEST_PG_URL)
        if url.hostname not in ("127.0.0.1", "localhost", "::1") or url.query or url.fragment:
            self.fail("Тесты принимают только локальную PostgreSQL без дополнительных параметров.")
        root = psycopg.connect(TEST_PG_URL, autocommit=True)
        self.addCleanup(root.close)
        dbname = "luci_test_" + secrets.token_hex(8)
        name = sql.Identifier(dbname)
        root.execute(sql.SQL("CREATE DATABASE {}").format(name))
        self.addCleanup(root.execute, sql.SQL("DROP DATABASE {}").format(name))
        self.url = url._replace(path="/" + dbname).geturl()
        self.sql = psycopg.connect(self.url, autocommit=True)
        self.addCleanup(self.sql.close)
        self.one = self.open_bot(77)

    def open_bot(self, bid):
        db = bot.DB(self.url, bid, OWNER)
        self.addCleanup(db.conn.close)
        return db

    def populate(self):
        for index, p in enumerate(POSTS, 1):
            self.one.save(index, bot.parse(p))
        self.one.consent(CHAT, "Алматы", True)
        self.one.select(CHAT, True)
        self.assertTrue(self.one.start(TIME))
        self.one.tick(SLOT)

    def test_postgres_new_bot_old_bot_original_tables(self):
        self.sql.execute(
            "CREATE TABLE public.pulse_settings(id int primary key, bot bigint, owner_id bigint)"
        )
        self.sql.execute("INSERT INTO public.pulse_settings VALUES (1,33,44)")
        self.populate()
        self.one.q("UPDATE pulse_settings SET cursor_id=120 WHERE id=1")
        self.one.q("UPDATE pulse_jobs SET state='sending' WHERE n=2")
        second = self.open_bot(78)
        self.assertFalse(second.posts())
        self.assertFalse(second.active())
        self.assertFalse(second.settings()["due"])
        self.assertFalse(second.settings()["cursor_id"])
        self.assertFalse(second.all("SELECT * FROM pulse_jobs"))
        second.save(1, bot.parse({"text": "Только для другого бота"}))
        self.assertEqual(self.one.posts()["1"], bot.parse(POSTS[0]))
        self.assertEqual(self.one.one("SELECT state FROM pulse_jobs WHERE n=2")["state"], "sending")
        self.assertEqual(self.sql.execute("SELECT * FROM public.pulse_settings").fetchall(), [(1, 33, 44)])
        self.assertEqual(
            len(self.sql.execute("SELECT tablename FROM pg_tables WHERE schemaname='public'").fetchall()), 1
        )
        self.assertEqual(self.one.directory(search="алм")[1], 1)

    def test_duplicate_process_and_wrong_owner(self):
        self.populate()
        with self.assertRaises(bot.BusyDB):
            bot.DB(self.url, 77, OWNER)
        self.one.conn.close()
        with self.assertRaisesRegex(RuntimeError, "ADMIN_ID"):
            bot.DB(self.url, 77, OWNER + 1)
        db = self.open_bot(77)
        self.assertEqual(db.settings()["owner_id"], OWNER)
        self.assertEqual(len(db.posts()), 4)

    async def test_postgres_restart_and_delivery(self):
        self.populate()
        self.one.q("UPDATE pulse_jobs SET state='sending' WHERE n=1")
        self.one.conn.close()
        db = self.open_bot(77)
        self.assertEqual(db.settings()["due"], SLOT + bot.PERIOD)
        self.assertEqual(db.active_count(), 1)
        self.assertEqual(len(db.posts()), 4)
        api = Fake()
        app = bot.Bot(db, api, OWNER, ME)
        with patch("bot.now", return_value=SLOT + 1), patch("bot.GAP", 0):
            db.tick(SLOT + 1)
            await app.deliver(SLOT, CHAT)
            await app.deliver(SLOT, CHAT)
        self.assertEqual([m for m, _ in api.group()], ["sendPhoto", "sendVideo", "sendAnimation"])
        self.assertIn("3 из 4", db.report(SLOT))
        self.assertIn("Без ответа 1", db.report(SLOT))
        self.assertTrue(app.healthy())

    async def test_full_start_http_and_shutdown(self):
        """Запускаем настоящие poll, обработку кнопки, HTTP /health и остановку."""
        import json
        import signal

        from aiohttp import ClientSession, web
        from aiohttp.test_utils import TestServer

        self.one.conn.close()
        received = []
        waiting = asyncio.Event()
        stop_server = asyncio.Event()
        update = cb("posts")
        update["callback_query"]["message"]["photo"] = [{"file_id": "cover"}]

        async def wire(req):
            method = req.match_info["method"]
            if method == "sendPhoto":
                data = await req.post()
                payload = {
                    "caption": data["caption"],
                    "image": data["photo"].file.read(),
                    "markup": json.loads(data["reply_markup"]),
                    "chat_id": int(data["chat_id"]),
                }
            else:
                payload = await req.json()
            received.append((method, payload))
            if method == "getUpdates":
                if payload["offset"] == 0:
                    result = [dict(msg("/start"), update_id=901), dict(update, update_id=902)]
                else:
                    waiting.set()
                    await stop_server.wait()
                    result = []
            else:
                result = {
                    "getMe": ME,
                    "getWebhookInfo": {"url": ""},
                    "sendPhoto": {"message_id": 7, "photo": [{"file_id": "cover"}]},
                    "setMyCommands": True,
                    "answerCallbackQuery": True,
                    "editMessageCaption": {"message_id": 7},
                }[method]
            return web.json_response({"ok": True, "result": result})

        service = web.Application()
        service.router.add_post("/{method}", wire)
        loop = asyncio.get_running_loop()
        signals = {}
        health_ports = []
        real_client = bot.Telegram
        start_site = web.TCPSite.start

        async def remember_port(site):
            await start_site(site)
            health_ports.append(site._server.sockets[0].getsockname()[1])

        async with TestServer(service) as server, ClientSession() as client:

            def test_client(session, token):
                api = real_client(session, token)
                api.url = api.files = str(server.make_url("/"))
                return api

            with (
                patch.dict(
                    os.environ,
                    BOT_TOKEN="77:test",
                    ADMIN_ID=str(OWNER),
                    DATABASE_URL=self.url,
                    PORT="0",
                    RAILWAY_SERVICE_ID="local",
                ),
                patch("bot.Telegram", test_client),
                patch.object(web.TCPSite, "start", remember_port),
                patch.object(loop, "add_signal_handler", lambda sig, fn: signals.update({sig: fn})),
                patch.object(loop, "remove_signal_handler", lambda sig: signals.pop(sig, None)),
            ):
                task = asyncio.create_task(bot.main())
                try:
                    await asyncio.wait_for(waiting.wait(), 5)
                    async with client.get(f"http://127.0.0.1:{health_ports[0]}/health") as r:
                        self.assertEqual(r.status, 200)
                        self.assertEqual(await r.json(), {"ok": True})
                    self.assertEqual(
                        [method for method, _ in received],
                        [
                            "getMe",
                            "getWebhookInfo",
                            "getUpdates",
                            "sendPhoto",
                            "setMyCommands",
                            "answerCallbackQuery",
                            "editMessageCaption",
                            "getUpdates",
                        ],
                    )
                    self.assertEqual(received[3][1]["image"], bot.COVER_PATH.read_bytes())
                    self.assertEqual(received[3][1]["chat_id"], OWNER)
                    self.assertIn("LUCIANO", received[3][1]["caption"])
                    self.assertIn("Посты", received[6][1]["caption"])
                    self.assertEqual(received[-1][1]["offset"], 903)
                finally:
                    if signal.SIGTERM in signals:
                        signals[signal.SIGTERM]()
                    else:
                        task.cancel()
                    stop_server.set()
                    await asyncio.wait_for(task, 4)
        resumed = self.open_bot(77)
        self.assertEqual(resumed.settings()["cursor_id"], 903)
        self.assertFalse(resumed.settings()["due"])
