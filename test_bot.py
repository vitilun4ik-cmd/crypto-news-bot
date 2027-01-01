import contextlib
import io
import os
import tempfile
import time
import unittest
from datetime import date, datetime
from unittest.mock import Mock, patch

os.environ["DRY_RUN"] = "1"
import bot


def item(**kwargs):
    return dict({
        "source": "РБК Крипто", "lang": "ru", "tier": 2, "official": False,
        "link": "https://www.rbc.ru/crypto/news/123",
        "title": "Биткоин обновил рекорд объёма торгов в январе",
        "summary": "", "published": time.time() - 80,
    }, **kwargs)


class BotTests(unittest.TestCase):
    def setUp(self):
        self.state = {"seen": [], "posted": [], "bootstrapped": True}
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = os.path.join(folder.name, "state.json")
        for ctx in (patch.dict(os.environ, STATE_PATH=self.path),
                    patch.object(bot, "STATE_PATH", self.path),
                    patch.object(bot, "TELEGRAM_FAILURES", 0),
                    patch.object(bot, "fetch_binance_entries", return_value=[]),
                    patch("sys.stdout", new=io.StringIO()), patch("sys.stderr", new=io.StringIO())):
            ctx.start()
            self.addCleanup(ctx.stop)

    def news(self, *entries):
        with patch.object(bot, "fetch_feed_entries", return_value=list(entries)):
            return bot.process_news(self.state, None, False)

    def test_dates(self):
        self.assertEqual(3, len(bot.calendar_lines(date(2027, 1, 1))))
        self.assertEqual(date(2027, 11, 17), bot.next_event(bot.FOMC_DECISION_DATES, date(2027, 10, 1)))
        self.assertEqual(12, sum(x.startswith("2027") for x in bot.US_CPI_DATES))
        self.assertEqual(8, sum(x.startswith("2027") for x in bot.CBR_RATE_DATES))

    def test_reject_bad_inputs(self):
        for attrs in (
            {"title": "Прогноз аналитиков о будущем биткоина"},
            {"title": "Биткоин и призовой фонд Trading Cup"},
            {"summary": "Партнёрский материал"}, {"summary": "По слухам, решение уже принято."},
            {"tags": "Sponsored"}, {"link": "https://www.rbc.ru.bad.test/crypto/news/123"},
            {"link": "https://www.rbc.ru/other/123"}, {"published": None},
            {"published": time.time() + 500}, {"published": time.time() - 43260},
            {"title": "Bitcoin breaks record"}, {"title": "Биткоин появился на https://fake.test"},
        ):
            with self.subTest(attrs=attrs):
                self.assertFalse(bot.select_candidates([item(**attrs)], set()))

    def test_central_bank_relevance(self):
        e = item(source="Банк России", official=True, link="https://www.cbr.ru/press/PR/?file=decision",
                 title="Банк России принял решение сохранить ключевую ставку")
        self.assertEqual(self.news(e), 1)
        self.assertFalse(bot.select_candidates([dict(e, title="Назначение нового руководителя")], set()))

    def test_updated_article_not_posted_twice(self):
        self.assertEqual(self.news(item()), 1)
        self.state = bot.load_state()
        self.assertEqual(self.news(item(link=item()["link"] + "/?utm_source=foo",
                                        title="В январе состоялась конференция по блокчейну")), 0)

    def test_legacy_seen_hash(self):
        e = item()
        self.state["seen"] = [{"hash": bot.entry_hash(e["link"], e["title"]), "ts": time.time()}]
        self.assertEqual(self.news(e), 0)

    def test_same_report_different_headlines(self):
        a = item(title="В Камбодже задержали жителя Северной Кореи по обвинению в мошенничестве и отмывании денег, связанных с переводом биткоинов на сумму 1,2 миллиарда долларов: отчет")
        b = item(source="ForkLog", link="https://forklog.com/news/2",
                 title="В Камбодже задержали северокорейца по делу о криптооперациях на $1,2 млрд")
        self.assertEqual(self.news(a, b), 1)
        self.assertEqual(2, len(self.state["seen"]))

    def test_secondary_requires_support(self):
        self.assertEqual(self.news(item(tier=1)), 0)
        self.assertEqual(self.news(item(tier=1), item(source="ForkLog", link="https://forklog.com/news/4")), 1)

    def test_translation_retry(self):
        e = item(lang="en", title="Bitcoin trading volumes hit a January record")
        with patch.object(bot, "translate_batch", return_value=[None, ""]):
            self.assertEqual(self.news(e), 0)
        self.assertFalse(self.state["seen"])
        with patch.object(bot, "translate_batch", return_value=[item()["title"], ""]):
            self.assertEqual(self.news(e, item(link=item()["link"]+"7")), 1)

    def test_failed_send_retried(self):
        with patch.object(bot, "send_text", return_value=None):
            self.assertEqual(self.news(item()), 0)
        self.assertFalse(self.state["posted"])
        self.assertFalse(self.state["seen"])
        self.assertEqual(self.news(item()), 1)

    def test_bootstrap(self):
        with patch.object(bot, "fetch_feed_entries", return_value=[item()]), patch.object(bot, "send_text") as send:
            self.assertEqual(bot.process_news(self.state, None, True), 0)
            send.assert_not_called()

    def test_telegram_safe_failure(self):
        err = bot.requests.Timeout("https://api.telegram.org/botPRIVATE/sendMessage")
        with patch.object(bot, "DRY_RUN", False), patch.object(bot.requests, "post", side_effect=err) as send:
            self.assertIsNone(bot.send_text("hello"))
            self.assertEqual(send.call_count, 1)
            self.assertNotIn("PRIVATE", bot.sys.stderr.getvalue() + bot.LAST_TELEGRAM_ERROR)
            self.assertEqual(bot.TELEGRAM_FAILURES, 1)

    def test_rate_limit_and_receipt(self):
        rate = Mock(status_code=429, **{"json.return_value": {"parameters": {"retry_after": 2}}})
        ok = Mock(status_code=200, **{"json.return_value": {"ok": True, "result": {"message_id": 2}}})
        with patch.object(bot, "DRY_RUN", False), patch.object(bot.requests, "post", side_effect=[rate, ok]), \
                patch.object(bot.time, "sleep") as wait:
            self.assertTrue(bot.send_text("hello"))
            wait.assert_called_once_with(3)

    def test_failed_digest(self):
        self.news(item())
        with patch.object(bot, "now_msk", return_value=datetime(2027, 1, 1, 22)), \
                patch.object(bot, "send_text", return_value=None):
            bot.maybe_send_evening_digest(self.state, None)
        self.assertNotIn("last_evening_date", self.state)

    def test_no_repeated_poll_after_partial_failure(self):
        with patch.object(bot, "now_msk", return_value=datetime(2027, 1, 4, 22)), \
                patch.object(bot, "telegram_call", return_value={"ok": True}) as send:
            for _ in range(2):
                bot.maybe_send_weekly(self.state, None, None)
            send.assert_called_once()

    def test_close_dispatch_skips(self):
        self.state["last_check"] = int(time.time()) - 50
        bot.save_state(self.state)
        with patch.object(bot, "DRY_RUN", False), patch.object(bot, "process_news") as check:
            bot.main()
            check.assert_not_called()

    def test_optional_error_preserves_delivered_news(self):
        bot.save_state(self.state)
        with contextlib.ExitStack() as ctx:
            for func in ("get_prices", "get_market_data", "get_global", "get_fear_greed", "get_btc_network",
                         "get_cbr_usd", "get_index_data", "maybe_send_weekly", "maybe_send_evening_digest"):
                ctx.enter_context(patch.object(bot, func, return_value=None))
            ctx.enter_context(patch.object(bot, "fetch_feed_entries", return_value=[item()]))
            ctx.enter_context(patch.object(bot, "send_whale_alerts", autospec=True, side_effect=ValueError()))
            with self.assertRaises(SystemExit):
                bot.main()
            self.assertEqual(len(bot.load_state()["posted"]), 1)
            self.assertNotIn("last_check", bot.load_state())

    def test_limit_and_priority(self):
        items = [item(link=item()["link"]+str(i), title=f"Новости криптовалют за день номер {i}",
                      published=time.time() - (10-i)*60) for i in range(10)]
        with patch.object(bot, "same_story", return_value=False):
            self.assertEqual(self.news(*items), 8)
        self.assertTrue(self.state["posted"][0]["title"].endswith("9"))

    def test_all_feeds_down(self):
        with patch.object(bot, "fetch_feed", return_value=[]):
            with self.assertRaises(RuntimeError):
                bot.fetch_feed_entries()


if __name__ == "__main__":
    unittest.main()
