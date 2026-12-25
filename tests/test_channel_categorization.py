import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import iptv_bot


class ChannelCategorizationTests(unittest.TestCase):
    def test_tricolor_package_payment_notices_are_detected(self):
        self.assertTrue(iptv_bot.has_access_notice(
            "Триколор ТВ: для просмотра подключите пакет каналов"))
        self.assertTrue(iptv_bot.has_access_notice(
            "Канал закодирован. Оплатите подписку"))
        self.assertFalse(iptv_bot.has_access_notice(
            "Смотрите программу передач сегодня"))

    def test_ntv_plus_movie_channels_share_a_group(self):
        for name in (
                "Кинопремьера HD", "Кинохит", "Киномикс", "Киносвидание",
                "Мужское кино HD", "Киносемья", "Кинокомедия", "Киносерия",
                "КИНОУЖАС", "Кино ТВ", "Наше новое кино", "Родное кино",
                "Настоящее страшное телевидение (НСТВ)", "НТВ Хит",
                "НТВ Сериал HD"):
            with self.subTest(name=name):
                entry = iptv_bot.Entry(name=name, url="https://example.test/live")
                self.assertEqual(iptv_bot.playlist_group(entry), "НТВ+")

    def test_only_exact_ntv_plus_names_are_grouped_as_ntv_plus(self):
        entry = iptv_bot.Entry(
            name="Кинопремьера — tinyurl 2246 (Новый!)",
            url="https://example.test/live")
        self.assertEqual(
            iptv_bot.playlist_group(entry), "Кино / Кинопремьера")

    def test_indian_and_asian_channels_are_excluded(self):
        for name in (
                "Индийское кино", "Bollywood HD", "Азиатские ужасы",
                "Дорама HD orig", "Китайский фильм", "Большая Азия",
                "Indiyskoye Kino", "Korean Cinema"):
            with self.subTest(name=name):
                entry = iptv_bot.Entry(name=name, url="https://example.test/live")
                self.assertFalse(iptv_bot.keep(entry))

    def test_ntv_serial_is_kept_as_an_explicit_ntv_plus_channel(self):
        entry = iptv_bot.Entry(
            name="НТВ Сериал HD", url="https://example.test/live")
        self.assertTrue(iptv_bot.keep_requested_channel(entry))

    def test_viju_channels_are_kept_in_their_own_group(self):
        names = (
            "viju TV1000", "viju TV1000 Action HD", "viju TV1000 русское",
            "viju TV1000 russkoe",
            "viju TV1000 Romantica", "viju TV1000 Новелла",
            "viju+ Premiere", "viju+ Megahit", "viju+ Comedy",
            "viju+ Serial", "viju Explore", "viju History", "viju Nature",
            "viju+ Planet", "Da Vinci",
        )
        for name in names:
            with self.subTest(name=name):
                entry = iptv_bot.Entry(
                    name=name, url="https://example.test/live", tvg_id="viju.ru")
                self.assertTrue(iptv_bot.keep(entry))
                self.assertTrue(iptv_bot.keep_requested_channel(entry))
                self.assertEqual(
                    iptv_bot.playlist_group(entry), "Киноканалы viju TV1000")

    def test_viju_group_takes_precedence_over_new_channel_group(self):
        entry = iptv_bot.Entry(
            name="Da Vinci", url="https://example.test/live", tvg_id="davinci.ru")
        key = iptv_bot.channel_memory_key(entry)
        self.assertEqual(
            iptv_bot.playlist_group(entry, {key}), "Киноканалы viju TV1000")

    def test_dedup_prefers_previously_published_live_stream(self):
        previous = iptv_bot.Entry(
            name="Кинохит HD", url="https://example.test/working",
            source="history", score=5)
        newly_found = iptv_bot.Entry(
            name="Кинохит FHD", url="https://example.test/placeholder",
            source="manual", score=20)

        selected = iptv_bot.dedup_channels([newly_found, previous])

        self.assertEqual(selected, [previous])

    def test_first_seen_channels_can_be_grouped_separately(self):
        entry = iptv_bot.Entry(
            name="Киномикс HD", url="https://example.test/live", tvg_id="KinoMix.ru")
        key = iptv_bot.channel_memory_key(entry)
        self.assertEqual(
            iptv_bot.playlist_group(entry, {key}), "Новые каналы")

    def test_channel_memory_bootstraps_from_existing_playlist(self):
        entry = iptv_bot.Entry(
            name="Старый канал", url="https://example.test/live", tvg_id="Old.ru")
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            data_dir = root / "data"
            data_dir.mkdir()
            with patch.object(iptv_bot, "DATA_DIR", data_dir), patch.object(
                    iptv_bot, "OUT_FILE", root / "checked.m3u"):
                iptv_bot.write_m3u(iptv_bot.OUT_FILE, [entry])
                memory = iptv_bot.load_channel_memory()

                self.assertEqual(
                    memory[iptv_bot.channel_memory_key(entry)]["first_seen"],
                    "baseline")
                iptv_bot.save_channel_memory(memory)
                self.assertEqual(
                    json.loads((data_dir / "channels.json").read_text()),
                    memory)


if __name__ == "__main__":
    unittest.main()
