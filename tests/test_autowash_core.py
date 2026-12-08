"""AutoWash 核心识别与安全门禁单元测试（无需 MoviePilot 运行时）。"""

from __future__ import annotations

import importlib.util
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from typing import Dict, List, Tuple


def _install_mp_stubs() -> None:
    """注入轻量级 app.* / apscheduler.* stub 以便离线导入插件模块。"""
    if "apscheduler" not in sys.modules:
        aps = types.ModuleType("apscheduler")
        aps_sched = types.ModuleType("apscheduler.schedulers")
        aps_bg = types.ModuleType("apscheduler.schedulers.background")
        aps_trig = types.ModuleType("apscheduler.triggers")
        aps_cron = types.ModuleType("apscheduler.triggers.cron")

        class _DummyScheduler:
            def __init__(self, timezone=None):
                self.timezone = None
                self.running = False

            def add_job(self, *args, **kwargs):
                pass

            def start(self):
                self.running = True

            def remove_all_jobs(self):
                pass

            def shutdown(self, wait=False):
                self.running = False

        class _DummyCron:
            @staticmethod
            def from_crontab(expr):
                return expr

        aps_bg.BackgroundScheduler = _DummyScheduler
        aps_cron.CronTrigger = _DummyCron
        sys.modules.update({
            "apscheduler": aps,
            "apscheduler.schedulers": aps_sched,
            "apscheduler.schedulers.background": aps_bg,
            "apscheduler.triggers": aps_trig,
            "apscheduler.triggers.cron": aps_cron,
        })

    if "app" in sys.modules:
        return

    app_mod = types.ModuleType("app")
    db_mod = types.ModuleType("app.db")
    oper_mod = types.ModuleType("app.db.oper")
    th_mod = types.ModuleType("app.db.oper.transferhistory")
    plugins_mod = types.ModuleType("app.plugins")
    schemas_mod = types.ModuleType("app.schemas")
    types_mod = types.ModuleType("app.schemas.types")
    sdk_mod = types.ModuleType("app.sdk")
    sdk_cfg = types.ModuleType("app.sdk.config")
    sdk_evt = types.ModuleType("app.sdk.events")
    sdk_log = types.ModuleType("app.sdk.logging")
    sdk_srv = types.ModuleType("app.sdk.services")

    class _TransferHistoryOper:
        def list_by_date(self, date: str):
            return []

        def delete(self, historyid: int):
            pass

    class _PluginBase:
        def __init__(self):
            self._store = {}
            self._messages = []

        def save_data(self, key, value):
            self._store[key] = value

        def get_data(self, key):
            return self._store.get(key)

        def update_config(self, cfg):
            self._cfg = cfg

        def post_message(self, **kwargs):
            self._messages.append(kwargs)

    class _EventType:
        TransferComplete = "transfer.complete"
        WebhookMessage = "webhook.message"
        DownloadFileDeleted = "downloadfile.deleted"

    class _NotificationType:
        Plugin = "Plugin"

    class _EventManager:
        @staticmethod
        def register(_evt):
            def _dec(fn):
                return fn
            return _dec

    class _Logger:
        def info(self, *a, **k): pass
        def warning(self, *a, **k): pass
        def error(self, *a, **k): pass
        def debug(self, *a, **k): pass

    class _Settings:
        TZ = "Asia/Shanghai"
        API_TOKEN = "test-token"

    class _DownloaderHelper:
        def get_services(self):
            return {}

    th_mod.TransferHistoryOper = _TransferHistoryOper
    plugins_mod._PluginBase = _PluginBase
    types_mod.EventType = _EventType
    types_mod.NotificationType = _NotificationType
    sdk_cfg.settings = _Settings()
    sdk_evt.Event = object
    sdk_evt.eventmanager = _EventManager()
    sdk_log.logger = _Logger()
    sdk_srv.DownloaderHelper = _DownloaderHelper

    sys.modules.update({
        "app": app_mod,
        "app.db": db_mod,
        "app.db.oper": oper_mod,
        "app.db.oper.transferhistory": th_mod,
        "app.plugins": plugins_mod,
        "app.schemas": schemas_mod,
        "app.schemas.types": types_mod,
        "app.sdk": sdk_mod,
        "app.sdk.config": sdk_cfg,
        "app.sdk.events": sdk_evt,
        "app.sdk.logging": sdk_log,
        "app.sdk.services": sdk_srv,
    })


def _load_autowash():
    _install_mp_stubs()
    mod_path = Path(__file__).resolve().parent.parent / "plugins.v3" / "autowash" / "__init__.py"
    spec = importlib.util.spec_from_file_location("autowash_plugin", mod_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["autowash_plugin"] = mod
    spec.loader.exec_module(mod)
    return mod


aw = _load_autowash()


def _ino(path: str) -> Tuple[int, int]:
    st = os.stat(path)
    return (st.st_dev, st.st_ino)


class TestAutoWashCore(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = os.path.realpath(self._tmp.name)
        self.movie = os.path.join(self.root, "Movie")
        self.drama = os.path.join(self.root, "Drama")
        self.collection = os.path.join(self.root, "Collection", "Movie")
        self.recycle = os.path.join(self.root, "#recycle")
        self.lib = os.path.join(self.root, "library")
        for d in (self.movie, self.drama, self.collection, self.recycle, os.path.join(self.lib, "movie"), os.path.join(self.lib, "drama")):
            os.makedirs(d, exist_ok=True)
        self.allowed = [self.movie, self.drama]
        self.excluded = [os.path.join(self.root, "Collection"), self.recycle]
        self.libs = [self.lib]
        self.now = aw.parse_dt_ts("2026-12-10 12:00:00")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _touch(self, path: str, content: bytes = b"video-data") -> str:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(content)
        return path

    def _make_tor(
        self,
        tid: str,
        save_path: str,
        files: List[str],
        age_days: float = 10.0,
        downloader: str = "tr",
        dl_type: str = "transmission",
    ):
        inodes = set()
        ino_paths: Dict[Tuple[int, int], List[str]] = {}
        for fp in files:
            ik = _ino(fp)
            inodes.add(ik)
            ino_paths.setdefault(ik, []).append(fp)
        added = self.now - age_days * 86400.0
        return aw.TorrentRef(
            downloader=downloader,
            dl_type=dl_type,
            tid=tid,
            infohash=f"hash_{tid}",
            name=f"tor_{tid}",
            save_path=save_path,
            local_save_path=save_path,
            tracker_hosts=["tracker.example.com"],
            added_ts=added,
            done_ts=added,
            file_inodes=inodes,
            inode_paths=ino_paths,
            file_paths={os.path.normpath(fp) for fp in files},
            file_count=len(files),
        )

    def test_helpers_path_mapping_and_symlink_escape(self) -> None:
        maps = aw.parse_path_mappings("/data/media:/downloads/media\n/data:/downloads")
        self.assertEqual(aw.apply_path_mapping("/data/media/Movie/a.mkv", maps), "/downloads/media/Movie/a.mkv")
        self.assertEqual(aw.apply_path_mapping("/data/other/x.mkv", maps), "/downloads/other/x.mkv")

        secret = self._touch(os.path.join(self.collection, "disc.mkv"))
        escape = os.path.join(self.movie, "escape.mkv")
        os.symlink(secret, escape)
        self.assertFalse(aw.is_safe_src_path(escape, self.allowed, self.excluded))
        self.assertFalse(aw.is_safe_src_path(secret, self.allowed, self.excluded))

    def test_extract_part_and_variant(self) -> None:
        self.assertEqual(aw.extract_part("辉夜 (2022)-part1 - 1080p.mkv"), "part1")
        self.assertEqual(aw.extract_part("五哈 - S02E00-PartD - 1080p.mp4"), "partd")
        self.assertEqual(aw.extract_part("电影 (2024) - 2160p.mkv"), "")
        self.assertEqual(aw.extract_variant("极限挑战 - S01E02 - 番外 - 1080p.mp4"), "番外")
        self.assertEqual(aw.extract_variant("Movie.2024.REPACK.IMAX.2160p.mkv"), "")

    def test_washed_movie_with_recycle_hardlink_is_ready(self) -> None:
        old_src = self._touch(os.path.join(self.movie, "OldRelease", "movie.1080p.mkv"), b"1" * 100)
        os.link(old_src, os.path.join(self.recycle, "movie.1080p.mkv"))  # st_nlink == 2!
        old_dest = os.path.join(self.lib, "movie", "Test (2024)", "Test (2024) - 1080p - Old.mkv")
        old_nfo = self._touch(os.path.join(self.lib, "movie", "Test (2024)", "Test (2024) - 1080p - Old.nfo"), b"nfo")
        old_srt = self._touch(os.path.join(self.lib, "movie", "Test (2024)", "Test (2024) - 1080p - Old.zh.srt"), b"srt")

        new_src = self._touch(os.path.join(self.movie, "NewRelease", "movie.4k.mkv"), b"2" * 200)
        new_dest = os.path.join(self.lib, "movie", "Test (2024)", "Test (2024) - 2160p - New.mkv")
        os.link(new_src, new_dest)

        # Renamed cross-seed hardlink inside Movie/
        xseed = os.path.join(self.movie, "CrossSeedAlias", "movie.1080p.mkv")
        os.makedirs(os.path.dirname(xseed), exist_ok=True)
        os.link(old_src, xseed)

        t1 = self._make_tor("101", self.movie, [old_src], age_days=30)
        t2 = self._make_tor("102", self.movie, [xseed], age_days=15)
        ino_map = {_ino(old_src): [t1, t2]}

        entries = [
            aw.HistoryEntry(1, old_src, old_dest, "Test", "电影", "", "", "2026-11-01 10:00:00", "tmdb", "999"),
            aw.HistoryEntry(2, new_src, new_dest, "Test", "电影", "", "", "2026-12-08 10:00:00", "tmdb", "999"),
        ]
        lib_inodes = aw.scan_library_inodes(self.libs)
        cands = aw.discover_candidates(
            entries, lib_inodes, ino_map, self.allowed, self.excluded, self.libs,
            grace_hours=24, min_seed_days=7, now_ts=self.now,
        )
        self.assertEqual(len(cands), 1)
        c = cands[0]
        self.assertEqual(c.action, "READY")
        self.assertEqual(c.old_nlink, 3)  # old_src + recycle + xseed
        self.assertEqual(len(c.torrents), 2)
        self.assertEqual(sorted(c.orphan_sidecars), sorted([old_nfo, old_srt]))

        removed = aw.delete_candidate_files(c, self.allowed, self.excluded, self.libs, set(), True)
        self.assertIn(old_src, removed)
        self.assertIn(xseed, removed)
        self.assertFalse(os.path.exists(old_src))
        self.assertFalse(os.path.exists(xseed))
        self.assertFalse(os.path.exists(os.path.dirname(old_src)))
        self.assertFalse(os.path.exists(os.path.dirname(xseed)))
        self.assertTrue(os.path.isdir(self.movie))  # allowlist root preserved
        self.assertFalse(os.path.exists(old_nfo))
        self.assertFalse(os.path.exists(old_srt))
        self.assertTrue(os.path.isfile(new_dest))

    def test_pack_protection_and_protected_dir_and_disc(self) -> None:
        # 1. Pack protection: torrent contains old_ep + still_active_ep
        ep1 = self._touch(os.path.join(self.drama, "Pack", "s01e01.mkv"))
        ep2 = self._touch(os.path.join(self.drama, "Pack", "s01e02.mkv"))
        ep2_lib = os.path.join(self.lib, "drama", "Show", "Season 1", "Show - S01E02 - 1080p.mkv")
        os.makedirs(os.path.dirname(ep2_lib), exist_ok=True)
        os.link(ep2, ep2_lib)

        ep1_new_src = self._touch(os.path.join(self.drama, "Single4K", "s01e01.4k.mkv"), b"new")
        ep1_new_lib = os.path.join(self.lib, "drama", "Show", "Season 1", "Show - S01E01 - 2160p.mkv")
        os.link(ep1_new_src, ep1_new_lib)

        t_pack = self._make_tor("201", self.drama, [ep1, ep2], age_days=20)
        entries = [
            aw.HistoryEntry(10, ep1, os.path.join(self.lib, "drama", "Show", "Season 1", "Show - S01E01 - 1080p.mkv"), "Show", "电视剧", "S01", "E01", "2026-10-01 00:00:00", "tmdb", "11"),
            aw.HistoryEntry(11, ep1_new_src, ep1_new_lib, "Show", "电视剧", "S01", "E01", "2026-12-01 00:00:00", "tmdb", "11"),
        ]
        cands = aw.discover_candidates(
            entries, aw.scan_library_inodes(self.libs), {_ino(ep1): [t_pack]},
            self.allowed, self.excluded, self.libs, now_ts=self.now,
        )
        self.assertEqual(cands[0].action, "SKIP_PACK")

        # 2. Protected Collection cross-seed
        m_old = self._touch(os.path.join(self.movie, "OldM", "m.mkv"))
        m_col = os.path.join(self.collection, "m.mkv")
        os.link(m_old, m_col)
        m_new = self._touch(os.path.join(self.movie, "NewM", "m4k.mkv"), b"4k")
        m_new_lib = os.path.join(self.lib, "movie", "M (2020)", "M (2020) - 2160p.mkv")
        os.makedirs(os.path.dirname(m_new_lib), exist_ok=True)
        os.link(m_new, m_new_lib)
        t_col = self._make_tor("301", self.collection, [m_col], age_days=50)
        c2 = aw.discover_candidates(
            [
                aw.HistoryEntry(20, m_old, os.path.join(self.lib, "movie", "M (2020)", "M (2020) - 1080p.mkv"), "M", "电影", "", "", "2026-01-01 00:00:00", "tmdb", "22"),
                aw.HistoryEntry(21, m_new, m_new_lib, "M", "电影", "", "", "2026-12-01 00:00:00", "tmdb", "22"),
            ],
            aw.scan_library_inodes(self.libs), {_ino(m_old): [t_col]},
            self.allowed, self.excluded, self.libs, now_ts=self.now,
        )
        self.assertEqual(c2[0].action, "SKIP_PROTECTED")

        # 3. BDMV disc guard
        disc_f = self._touch(os.path.join(self.movie, "Disc", "BDMV", "STREAM", "00000.m2ts"))
        c3 = aw.discover_candidates(
            [
                aw.HistoryEntry(30, disc_f, os.path.join(self.lib, "movie", "M (2020)", "BDMV", "STREAM", "00000.m2ts"), "M", "电影", "", "", "2026-01-01 00:00:00", "tmdb", "22"),
                aw.HistoryEntry(31, m_new, m_new_lib, "M", "电影", "", "", "2026-12-01 00:00:00", "tmdb", "22"),
            ],
            aw.scan_library_inodes(self.libs), {},
            self.allowed, self.excluded, self.libs, allow_disc=False, now_ts=self.now,
        )
        self.assertEqual(c3[0].action, "SKIP_DISC")

    def test_grace_hr_and_part_variant_isolation(self) -> None:
        old_s = self._touch(os.path.join(self.movie, "A", "a.mkv"))
        new_s = self._touch(os.path.join(self.movie, "B", "b.mkv"), b"new")
        new_d = os.path.join(self.lib, "movie", "Film (2025)", "Film (2025) - 2160p.mkv")
        os.makedirs(os.path.dirname(new_d), exist_ok=True)
        os.link(new_s, new_d)
        t_young = self._make_tor("401", self.movie, [old_s], age_days=2.0)

        # Within 24h grace period
        c_grace = aw.discover_candidates(
            [
                aw.HistoryEntry(1, old_s, os.path.join(self.lib, "movie", "Film (2025)", "Film (2025) - 1080p.mkv"), "Film", "电影", "", "", "2026-12-01 00:00:00", "tmdb", "44"),
                aw.HistoryEntry(2, new_s, new_d, "Film", "电影", "", "", "2026-12-10 06:00:00", "tmdb", "44"),
            ],
            aw.scan_library_inodes(self.libs), {_ino(old_s): [t_young]},
            self.allowed, self.excluded, self.libs, grace_hours=24, min_seed_days=7, now_ts=self.now,
        )
        self.assertEqual(c_grace[0].action, "WAIT_GRACE")

        # Past grace, within H&R
        c_hr = aw.discover_candidates(
            [
                aw.HistoryEntry(1, old_s, os.path.join(self.lib, "movie", "Film (2025)", "Film (2025) - 1080p.mkv"), "Film", "电影", "", "", "2026-12-01 00:00:00", "tmdb", "44"),
                aw.HistoryEntry(2, new_s, new_d, "Film", "电影", "", "", "2026-12-05 00:00:00", "tmdb", "44"),
            ],
            aw.scan_library_inodes(self.libs), {_ino(old_s): [t_young]},
            self.allowed, self.excluded, self.libs, grace_hours=24, min_seed_days=7, now_ts=self.now,
        )
        self.assertEqual(c_hr[0].action, "WAIT_HR")

        # Variant isolation: 番外 does NOT match main feature
        c_var = aw.discover_candidates(
            [
                aw.HistoryEntry(1, old_s, os.path.join(self.lib, "movie", "Film (2025)", "Film (2025) - 番外 - 1080p.mkv"), "Film", "电影", "", "", "2026-12-01 00:00:00", "tmdb", "44"),
                aw.HistoryEntry(2, new_s, new_d, "Film", "电影", "", "", "2026-12-05 00:00:00", "tmdb", "44"),
            ],
            aw.scan_library_inodes(self.libs), {},
            self.allowed, self.excluded, self.libs, now_ts=self.now,
        )
        self.assertEqual(c_var, [])

        # Multi-part isolation: part2 does NOT replace part1
        p2_d = os.path.join(self.lib, "movie", "Film (2025)", "Film (2025)-part2 - 1080p.mkv")
        os.link(new_s, p2_d)
        c_part = aw.discover_candidates(
            [
                aw.HistoryEntry(1, old_s, os.path.join(self.lib, "movie", "Film (2025)", "Film (2025)-part1 - 1080p.mkv"), "Film", "电影", "", "", "2026-12-01 00:00:00", "tmdb", "45"),
                aw.HistoryEntry(2, new_s, p2_d, "Film", "电影", "", "", "2026-12-05 00:00:00", "tmdb", "45"),
            ],
            aw.scan_library_inodes(self.libs), {},
            self.allowed, self.excluded, self.libs, now_ts=self.now,
        )
        self.assertEqual(c_part, [])

    def test_atomic_group_selection_and_unique_torrent_count(self) -> None:
        shared = [{"downloader": "tr", "tid": "610"}, {"downloader": "tr", "tid": "611"}]
        solo = [{"downloader": "tr", "tid": "900"}]
        c1 = aw.WashCandidate(1, "S", "电视剧", "tmdb:1", "S01", "E01", "/a", "/b", "", 10, 1, 9, "/n", "", "READY", "", torrents=shared)
        c2 = aw.WashCandidate(2, "S", "电视剧", "tmdb:1", "S01", "E02", "/c", "/d", "", 10, 1, 9, "/n", "", "READY", "", torrents=shared)
        c3 = aw.WashCandidate(3, "M", "电影", "tmdb:2", "", "", "/e", "/f", "", 10, 1, 9, "/n", "", "READY", "", torrents=solo)

        self.assertEqual(aw.count_unique_torrents([c1, c2, c3]), 3)
        picked = aw.select_atomic_groups([c1, c2, c3], max_groups=1)
        self.assertEqual([x.history_id for x in picked], [1, 2])

    def test_orphan_source_audit_package_level_semantics(self) -> None:
        # 1. Active seeding package containing an unseeded Sample -> ENTIRE package excluded!
        seeded = self._touch(os.path.join(self.movie, "SeededPack", "main.mkv"), b"x" * 4096)
        self._touch(os.path.join(self.movie, "SeededPack", "main.Sample.mkv"), b"s" * 2048)

        # 2. Unseeded + IN library package containing Bonus/cm.mkv -> ENTIRE package stays in linked_groups!
        lk_ep = self._touch(os.path.join(self.drama, "JP", "ShowA", "ep01.mkv"), b"y" * 2048)
        lk_lib = os.path.join(self.lib, "drama", "ShowA", "ep01.mkv")
        os.makedirs(os.path.dirname(lk_lib), exist_ok=True)
        os.link(lk_ep, lk_lib)
        self._touch(os.path.join(self.drama, "JP", "ShowA", "Bonus", "cm.mkv"), b"z" * 1024)

        # 3. Truly unseeded & unlinked main package (with #recycle hardlink nlink=2)
        dup_copy = self._touch(os.path.join(self.movie, "DupSeries", "S01", "e01.mkv"), b"d" * 4096)
        os.link(dup_copy, os.path.join(self.recycle, "e01.mkv"))

        # 4. Truly unseeded & unlinked extra-only residual package (SPs + FLAC CDs, no main video)
        self._touch(os.path.join(self.drama, "ResidualAnime", "SPs", "show [NCOP].mkv"), b"n" * 1024)
        self._touch(os.path.join(self.drama, "ResidualAnime", "CDs", "ost01.flac"), b"f" * 3072)

        # 5. AppleDouble ._ file, tiny package below threshold, and excluded Collection -> ignored
        self._touch(os.path.join(self.movie, "._hidden.mkv"), b"a" * 4096)
        self._touch(os.path.join(self.movie, "TinySample", "tiny.mkv"), b"t" * 100)
        self._touch(os.path.join(self.collection, "bdmv.mkv"), b"c" * 4096)

        audit = aw.scan_orphan_source_files(
            allowed_src_dirs=self.allowed,
            exclude_dirs=self.excluded,
            seeded_inodes={_ino(seeded)},
            lib_inodes=aw.scan_library_inodes(self.libs),
            min_size_mb=512 / (1024 * 1024),  # 512 bytes threshold
        )
        self.assertEqual(audit["scope"], "package")
        # Only DupSeries (main) & ResidualAnime (extra_only) appear in unlinked_groups!
        self.assertEqual(audit["unlinked_group_count"], 2)
        g_main, g_extra = audit["unlinked_groups"]
        self.assertEqual(g_main["group"], "Movie/DupSeries")
        self.assertEqual(g_main["pkg_kind"], "main")
        self.assertEqual((g_main["main_file_count"], g_main["extra_file_count"]), (1, 0))
        self.assertEqual(g_main["max_nlink"], 2)

        self.assertEqual(g_extra["group"], "Drama/ResidualAnime")
        self.assertEqual(g_extra["pkg_kind"], "extra_only")
        self.assertEqual((g_extra["main_file_count"], g_extra["extra_file_count"]), (0, 1))
        self.assertEqual(g_extra["total_bytes"], 1024)
        self.assertEqual(g_extra["non_video_bytes"], 3072)
        self.assertEqual(g_extra["disk_bytes"], 4096)

        # ShowA stays intact inside linked_groups (1 library video + 1 bonus extra = 3072 bytes)!
        self.assertEqual(audit["linked_group_count"], 1)
        lg = audit["linked_groups"][0]
        self.assertEqual(lg["group"], "Drama/JP/ShowA")
        self.assertEqual((lg["library_file_count"], lg["extra_file_count"]), (1, 1))
        self.assertEqual(lg["disk_bytes"], 2048 + 1024)
        self.assertTrue(os.path.isfile(dup_copy))  # strictly read-only!

    def test_resolve_and_safe_delete_orphan_package(self) -> None:
        # Path traversal & allowlist root rejected
        self.assertIsNone(aw.resolve_group_path("Movie", self.allowed, self.excluded))
        self.assertIsNone(aw.resolve_group_path("Movie/../Collection", self.allowed, self.excluded))
        with self.assertRaises(ValueError):
            aw.safe_delete_orphan_package(self.movie, self.allowed, self.excluded, set(), set())

        # Seeded file rejected
        p_seed = os.path.join(self.drama, "ActivePkg")
        sf = self._touch(os.path.join(p_seed, "ep1.mkv"), b"s" * 100)
        with self.assertRaises(ValueError):
            aw.safe_delete_orphan_package(p_seed, self.allowed, self.excluded, {_ino(sf)}, set())
        self.assertTrue(os.path.isdir(p_seed))

        # Library-linked video rejected
        p_lib = os.path.join(self.drama, "LinkedVidPkg")
        lf = self._touch(os.path.join(p_lib, "ep1.mkv"), b"l" * 100)
        with self.assertRaises(ValueError):
            aw.safe_delete_orphan_package(p_lib, self.allowed, self.excluded, set(), {_ino(lf)})
        self.assertTrue(os.path.isdir(p_lib))

        # BDMV disc rejected unless allow_disc=True
        p_disc = os.path.join(self.movie, "DiscPkg")
        self._touch(os.path.join(p_disc, "BDMV", "STREAM", "00000.m2ts"), b"b" * 100)
        with self.assertRaises(ValueError):
            aw.safe_delete_orphan_package(p_disc, self.allowed, self.excluded, set(), set(), allow_disc=False)

        # Residual package with hardlinked .ass subtitle in library -> ALLOWED, library .ass preserved!
        p_res = os.path.join(self.drama, "ResidualSubPkg")
        self._touch(os.path.join(p_res, "SPs", "ncop.mkv"), b"n" * 500)
        src_ass = self._touch(os.path.join(p_res, "01.sc.ass"), b"sub-content")
        lib_ass = os.path.join(self.lib, "drama", "Show", "01.sc.ass")
        os.makedirs(os.path.dirname(lib_ass), exist_ok=True)
        os.link(src_ass, lib_ass)

        resolved = aw.resolve_group_path("Drama/ResidualSubPkg", self.allowed, self.excluded)
        self.assertEqual(resolved, p_res)
        cnt, freed = aw.safe_delete_orphan_package(resolved, self.allowed, self.excluded, set(), set())
        self.assertEqual(cnt, 2)
        self.assertEqual(freed, 500 + len(b"sub-content"))
        self.assertFalse(os.path.exists(p_res))
        self.assertTrue(os.path.isfile(lib_ass))

    def test_sync_delete_single_movie_pack_and_wash_grace(self) -> None:
        self.assertFalse(aw.is_truthy_flag("False"))
        self.assertFalse(aw.is_truthy_flag("0"))
        self.assertTrue(aw.is_truthy_flag("true"))

        # 1. Single movie deleted in Emby (library file already removed) -> READY with 2 cross-seeds
        m_src = self._touch(os.path.join(self.movie, "DoneMov", "done.mkv"), b"m" * 1000)
        m_dest = os.path.join(self.lib, "movie", "Done (2024)", "Done (2024) - 1080p.mkv")
        t1 = self._make_tor("501", self.movie, [m_src], age_days=2)
        t2 = self._make_tor("502", self.movie, [m_src], age_days=10)
        e_mov = aw.HistoryEntry(50, m_src, m_dest, "Done", "电影", "", "", "2026-11-01 00:00:00", "tmdb", "500")

        matched = aw.match_deleted_history_entries([e_mov], [m_dest], self.libs)
        self.assertEqual([x.id for x in matched], [50])
        items, stale = aw.plan_sync_delete_batch(
            matched, [e_mov], aw.scan_library_inodes(self.libs), {_ino(m_src): [t1, t2]},
            self.allowed, self.excluded, self.libs, respect_hr=False, now_ts=self.now,
        )
        self.assertEqual(stale, [])
        self.assertEqual(items[0]["action"], "READY")
        self.assertEqual(len(items[0]["torrents"]), 2)

        # With respect_hr=True & min_seed_days=7 -> WAIT_HR (shortest seed is 2d)
        items_hr, _ = aw.plan_sync_delete_batch(
            matched, [e_mov], aw.scan_library_inodes(self.libs), {_ino(m_src): [t1, t2]},
            self.allowed, self.excluded, self.libs, min_seed_days=7, respect_hr=True, now_ts=self.now,
        )
        self.assertEqual(items_hr[0]["action"], "WAIT_HR")

        # 2. Recent wash replacement within grace period -> WAIT_GRACE (do not steal from wash buffer)
        m_new_src = self._touch(os.path.join(self.movie, "DoneMov4K", "done4k.mkv"), b"4" * 2000)
        m_new_dest = os.path.join(self.lib, "movie", "Done (2024)", "Done (2024) - 2160p.mkv")
        os.makedirs(os.path.dirname(m_new_dest), exist_ok=True)
        os.link(m_new_src, m_new_dest)
        e_new = aw.HistoryEntry(51, m_new_src, m_new_dest, "Done", "电影", "", "", "2026-12-10 08:00:00", "tmdb", "500")
        items_wg, _ = aw.plan_sync_delete_batch(
            matched, [e_mov, e_new], aw.scan_library_inodes(self.libs), {_ino(m_src): [t1]},
            self.allowed, self.excluded, self.libs, grace_hours=24, now_ts=self.now,
        )
        self.assertEqual(items_wg[0]["action"], "WAIT_GRACE")

        # 3. Single episode deleted from 2-ep season pack -> SKIP_PACK; delete BOTH -> READY!
        ep1 = self._touch(os.path.join(self.drama, "SeasonPack", "e01.mkv"), b"1" * 500)
        ep2 = self._touch(os.path.join(self.drama, "SeasonPack", "e02.mkv"), b"2" * 500)
        d1 = os.path.join(self.lib, "drama", "DramaX", "Season 1", "DramaX - S01E01.mkv")
        d2 = os.path.join(self.lib, "drama", "DramaX", "Season 1", "DramaX - S01E02.mkv")
        os.makedirs(os.path.dirname(d2), exist_ok=True)
        os.link(ep2, d2)  # ep2 still in library
        tp = self._make_tor("601", self.drama, [ep1, ep2], age_days=20)
        he1 = aw.HistoryEntry(60, ep1, d1, "DramaX", "电视剧", "S01", "E01", "2026-09-01 00:00:00", "tmdb", "600")
        he2 = aw.HistoryEntry(61, ep2, d2, "DramaX", "电视剧", "S01", "E02", "2026-09-01 00:00:00", "tmdb", "600")

        it_one, _ = aw.plan_sync_delete_batch(
            [he1], [he1, he2], aw.scan_library_inodes(self.libs), {_ino(ep1): [tp], _ino(ep2): [tp]},
            self.allowed, self.excluded, self.libs, now_ts=self.now,
        )
        self.assertEqual(it_one[0]["action"], "SKIP_PACK")

        # Remove ep2 from library and delete entire Season 1 folder -> both READY!
        os.remove(d2)
        os.rmdir(os.path.dirname(d2))
        m_season = aw.match_deleted_history_entries([he1, he2], [os.path.dirname(d2)], self.libs)
        self.assertEqual(len(m_season), 2)
        it_all, _ = aw.plan_sync_delete_batch(
            m_season, [he1, he2], aw.scan_library_inodes(self.libs), {_ino(ep1): [tp], _ino(ep2): [tp]},
            self.allowed, self.excluded, self.libs, now_ts=self.now,
        )
        self.assertEqual([x["action"] for x in it_all], ["READY", "READY"])

        # 4. Library root itself must NEVER match
        self.assertEqual(aw.match_deleted_history_entries([he1], [self.lib], self.libs), [])

    def test_download_file_deleted_orphan_torrent_lookup(self) -> None:
        solo = self._touch(os.path.join(self.movie, "Solo", "solo.mkv"), b"z" * 100)
        t_solo = self._make_tor("701", self.movie, [solo])
        os.remove(solo)  # already deleted by MoviePilot
        t_solo.file_inodes.clear()
        rm, sk = aw.find_orphan_torrents_for_deleted_src(solo, [t_solo], set(), self.allowed, self.excluded)
        self.assertEqual([t.tid for t in rm], ["701"])
        self.assertEqual(sk, [])

        # Multi-video pack where second video still exists on disk -> skipped!
        p1 = self._touch(os.path.join(self.drama, "Multi", "e1.mkv"), b"1" * 100)
        p2 = self._touch(os.path.join(self.drama, "Multi", "e2.mkv"), b"2" * 100)
        t_multi = self._make_tor("702", self.drama, [p1, p2])
        os.remove(p1)
        rm2, sk2 = aw.find_orphan_torrents_for_deleted_src(p1, [t_multi], set(), self.allowed, self.excluded)
        self.assertEqual(rm2, [])
        self.assertEqual(len(sk2), 1)


if __name__ == "__main__":
    unittest.main()
