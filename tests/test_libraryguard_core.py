"""LibraryGuard 核心巡检逻辑与安全清理门禁单元测试（无需 MoviePilot 运行时）。"""

from __future__ import annotations

import importlib.util
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from typing import Any, Dict, List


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

    # Ensure required submodules exist even if test_autowash_core ran first
    for name in (
        "app",
        "app.db",
        "app.db.oper",
        "app.db.oper.transferhistory",
        "app.db.oper.subscribe",
        "app.db.oper.systemconfig",
        "app.plugins",
        "app.schemas",
        "app.schemas.types",
        "app.sdk",
        "app.sdk.config",
        "app.sdk.logging",
        "app.sdk.services",
    ):
        if name not in sys.modules:
            sys.modules[name] = types.ModuleType(name)

    if not hasattr(sys.modules["app.db.oper.transferhistory"], "TransferHistoryOper"):
        class _TransferHistoryOper:
            def list_by_date(self, date: str):
                return []

            def delete(self, historyid: int):
                pass

        sys.modules["app.db.oper.transferhistory"].TransferHistoryOper = _TransferHistoryOper

    if not hasattr(sys.modules["app.db.oper.subscribe"], "SubscribeOper"):
        class _SubscribeOper:
            def list(self):
                return []

            def delete(self, sub_id: int):
                pass

        sys.modules["app.db.oper.subscribe"].SubscribeOper = _SubscribeOper

    if not hasattr(sys.modules["app.db.oper.systemconfig"], "SystemConfigOper"):
        class _SystemConfigOper:
            def get(self, key):
                return None

        sys.modules["app.db.oper.systemconfig"].SystemConfigOper = _SystemConfigOper

    if not hasattr(sys.modules["app.plugins"], "_PluginBase"):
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

        sys.modules["app.plugins"]._PluginBase = _PluginBase

    types_mod = sys.modules["app.schemas.types"]
    if not hasattr(types_mod, "NotificationType"):
        class _NotificationType:
            Plugin = "Plugin"

        types_mod.NotificationType = _NotificationType
    if not hasattr(types_mod, "SystemConfigKey"):
        class _SystemConfigKey:
            Directories = "Directories"

        types_mod.SystemConfigKey = _SystemConfigKey

    if not hasattr(sys.modules["app.sdk.config"], "settings"):
        class _Settings:
            TZ = "Asia/Shanghai"
            API_TOKEN = "test-token"

        sys.modules["app.sdk.config"].settings = _Settings()

    if not hasattr(sys.modules["app.sdk.logging"], "logger"):
        class _Logger:
            def info(self, *a, **k): pass
            def warning(self, *a, **k): pass
            def error(self, *a, **k): pass
            def debug(self, *a, **k): pass

        sys.modules["app.sdk.logging"].logger = _Logger()

    if not hasattr(sys.modules["app.sdk.services"], "MediaServerHelper"):
        class _MediaServerHelper:
            def get_services(self):
                return {}

        sys.modules["app.sdk.services"].MediaServerHelper = _MediaServerHelper


def _load_libraryguard():
    _install_mp_stubs()
    mod_path = Path(__file__).resolve().parent.parent / "plugins.v3" / "libraryguard" / "__init__.py"
    spec = importlib.util.spec_from_file_location("libraryguard_plugin", mod_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["libraryguard_plugin"] = mod
    spec.loader.exec_module(mod)
    return mod


lg = _load_libraryguard()


class TestLibraryGuardCore(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = os.path.realpath(self._tmp.name)
        self.tv_lib = os.path.join(self.root, "library", "drama")
        self.movie_lib = os.path.join(self.root, "library", "movie")
        self.collection = os.path.join(self.root, "Collection")
        for d in (self.tv_lib, self.movie_lib, self.collection):
            os.makedirs(d, exist_ok=True)
        self.now = lg.parse_dt_ts("2026-12-31 12:00:00")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _touch(self, path: str, size: int = 1024) -> str:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(b"x" * size)
        return path

    def test_detect_outlier_episodes_crc32_vs_long_running(self) -> None:
        # Normal 1..25 + CRC32 false hits 71, 571, 904
        eps = list(range(1, 26)) + [71, 571, 904]
        outliers = lg.detect_outlier_episodes(eps, jump_threshold=30, abs_threshold=200)
        self.assertEqual(outliers, {71, 571, 904})

        # Continuous long-running anime (e.g., 1..350) must NOT trigger false positives
        long_eps = list(range(1, 351))
        self.assertEqual(lg.detect_outlier_episodes(long_eps, jump_threshold=30, abs_threshold=200), set())

    def test_scan_tv_gaps_abnormals_and_parts(self) -> None:
        # Show A: missing E03, E04 and has CRC32 E904 + reversed S00E13-E03
        show_a = os.path.join(self.tv_lib, "ShowA (2020)")
        for e in (1, 2, 5, 6, 904):
            self._touch(os.path.join(show_a, "Season 1", f"ShowA - S01E{e:02d} - 1080p.mkv"))
        self._touch(os.path.join(show_a, "Season 0", "ShowA - S00E13-E03 - 1080p.mkv"))
        self._touch(os.path.join(show_a, "Season 1", "ShowA - Extra - 1080p.mkv"))  # NO_EP

        # Show B: multi-part episodes (-PartA/-PartB and -1/-2) must NOT be flagged as duplicate
        show_b = os.path.join(self.tv_lib, "VarietyB (2022)")
        self._touch(os.path.join(show_b, "Season 1", "VarietyB - S01E01-PartA - 1080p.mp4"))
        self._touch(os.path.join(show_b, "Season 1", "VarietyB - S01E01-PartB - 1080p.mp4"))
        self._touch(os.path.join(show_b, "Season 0", "VarietyB - S00E01-1 - 1080p.mkv"))
        self._touch(os.path.join(show_b, "Season 0", "VarietyB - S00E01-2 - 1080p.mkv"))

        # Show C: duplicate resolution (2160p vs 1080p) + variant (extended) protection
        show_c = os.path.join(self.tv_lib, "DramaC (2024)")
        self._touch(os.path.join(show_c, "Season 1", "DramaC - S01E01 - 2160p - H265.mkv"), size=4096)
        self._touch(os.path.join(show_c, "Season 1", "DramaC - S01E01 - 1080p - H264.mkv"), size=2048)
        self._touch(os.path.join(show_c, "Season 1", "DramaC - S01E02 - 1080p.mkv"), size=2048)
        self._touch(os.path.join(show_c, "Season 1", "DramaC - S01E02 - Extended - 1080p.mkv"), size=3072)

        gaps, abnormals, dups, show_cnt, video_cnt = lg.scan_tv_library(
            tv_roots=[self.tv_lib],
            exclude_dirs=[self.collection],
        )
        self.assertEqual(show_cnt, 3)
        self.assertEqual(video_cnt, 15)

        # Gaps: ShowA Season 1 missing E03-E04 (E904 must be excluded from max_ep!)
        self.assertEqual(len(gaps), 1)
        self.assertEqual(gaps[0].show, "ShowA (2020)")
        self.assertEqual(gaps[0].missing, [3, 4])
        self.assertEqual(gaps[0].missing_text, "E03-E04")

        # Abnormals: NO_EP, reversed S00E13-E03, outlier E904
        reasons = [a.reason for a in abnormals]
        self.assertTrue(any("NO_EP" in r for r in reasons))
        self.assertTrue(any("倒序" in r for r in reasons))
        self.assertTrue(any("E904" in r for r in reasons))

        # Duplicates: VarietyB must have 0; DramaC E01 is CLEANABLE (keep 2160p), E02 is SKIP_VARIANT
        self.assertEqual(len(dups), 2)
        by_ep = {d.ep_key: d for d in dups}
        self.assertEqual(by_ep["S01E01"].action, "CLEANABLE")
        self.assertIn("2160p", by_ep["S01E01"].keep.filename)
        self.assertEqual(len(by_ep["S01E01"].victims), 1)
        self.assertIn("1080p", by_ep["S01E01"].victims[0].filename)
        self.assertEqual(by_ep["S01E02"].action, "SKIP_VARIANT")

    def test_ghost_histories_mount_protection_and_grace(self) -> None:
        alive = self._touch(os.path.join(self.tv_lib, "Show (2020)", "Season 1", "Show - S01E01.mkv"))
        missing_old = os.path.join(self.tv_lib, "Show (2020)", "Season 1", "Show - S01E02.mkv")
        missing_recent = os.path.join(self.tv_lib, "Show (2020)", "Season 1", "Show - S01E03.mkv")
        unmounted_root = os.path.join(self.root, "unmounted_lib")
        missing_unmounted = os.path.join(unmounted_root, "Show", "S01E01.mkv")

        histories = [
            {"id": 1, "status": True, "dest_storage": "local", "dest": alive, "date": "2026-12-20 10:00:00", "title": "Show"},
            {"id": 2, "status": True, "dest_storage": "local", "dest": missing_old, "date": "2026-12-20 10:00:00", "title": "Show"},
            {"id": 3, "status": True, "dest_storage": "local", "dest": missing_recent, "date": "2026-12-31 11:30:00", "title": "Show"},
            {"id": 4, "status": True, "dest_storage": "local", "dest": missing_unmounted, "date": "2026-12-20 10:00:00", "title": "Show"},
            {"id": 5, "status": True, "dest_storage": "alipan", "dest": missing_old, "date": "2026-12-20 10:00:00", "title": "Show"},
        ]
        ghosts = lg.find_ghost_histories(
            histories=histories,
            library_roots=[self.tv_lib, unmounted_root],
            exclude_dirs=[self.collection],
            now_ts=self.now,
            grace_hours=2.0,
        )
        self.assertEqual([g.history_id for g in ghosts], [2])

    def test_completed_subscribes_filter(self) -> None:
        subs = [
            {"id": 1, "name": "DoneShow", "type": "电视剧", "season": 1, "total_episode": 10, "lack_episode": 0, "best_version": 0, "state": "R"},
            {"id": 2, "name": "WashShow", "type": "电视剧", "season": 1, "total_episode": 10, "lack_episode": 0, "best_version": 1, "state": "R"},
            {"id": 3, "name": "ActiveShow", "type": "电视剧", "season": 1, "total_episode": 10, "lack_episode": 3, "best_version": 0, "state": "R"},
            {"id": 4, "name": "KeepById", "type": "电视剧", "season": 1, "total_episode": 10, "lack_episode": 0, "best_version": 0, "state": "R"},
            {"id": 5, "name": "KeepSpecial", "type": "电视剧", "season": 1, "total_episode": 10, "lack_episode": 0, "best_version": 0, "state": "R"},
            {"id": 6, "name": "DoneMovie", "type": "电影", "season": None, "total_episode": 1, "lack_episode": 0, "best_version": 0, "state": "R"},
        ]
        res = lg.find_completed_subscribes(
            subs, tv_only=True, ignore_ids={4}, ignore_keywords=["special"],
        )
        self.assertEqual([s.sub_id for s in res], [1])

    def test_mediaserver_audit(self) -> None:
        items = [
            {"Name": "ShowOK", "ProductionYear": 2020, "Path": "/lib/drama/ShowOK", "ProviderIds": {"Tmdb": "100"}},
            {"Name": "NoMeta", "ProductionYear": 2013, "Path": "/lib/drama/NoMeta", "ProviderIds": {}},
            {"Name": "DupAnime", "ProductionYear": 2022, "Path": "/lib/anime/DupAnime", "ProviderIds": {"Tmdb": "200"}},
            {"Name": "DupAnime", "ProductionYear": 2022, "Path": "/lib/drama/DupAnime", "ProviderIds": {"Tmdb": "200"}},
        ]
        issues = lg.audit_mediaserver_series("emby", items)
        self.assertEqual(len(issues), 2)
        kinds = {i.kind: i for i in issues}
        self.assertIn("no_tmdb", kinds)
        self.assertIn("dup_tmdb", kinds)
        self.assertEqual(len(kinds["dup_tmdb"].paths), 2)

    def test_safe_remove_library_video_and_sidecars(self) -> None:
        season_dir = os.path.join(self.tv_lib, "ShowX (2024)", "Season 1")
        keep = self._touch(os.path.join(season_dir, "ShowX - S01E01 - 2160p.mkv"), size=4096)
        victim = self._touch(os.path.join(season_dir, "ShowX - S01E01 - 1080p.mkv"), size=1024)
        sidecar_nfo = self._touch(os.path.join(season_dir, "ShowX - S01E01 - 1080p.nfo"), size=128)
        sidecar_thumb = self._touch(os.path.join(season_dir, "ShowX - S01E01 - 1080p-thumb.jpg"), size=128)
        keep_nfo = self._touch(os.path.join(season_dir, "ShowX - S01E01 - 2160p.nfo"), size=128)

        # Refuse deleting outside library_roots (e.g., source dir)
        src_file = self._touch(os.path.join(self.root, "Drama", "ShowX.S01E01.mkv"), size=1024)
        ok, _, _ = lg.remove_library_video_and_sidecars(src_file, keep, [self.tv_lib], [self.collection])
        self.assertFalse(ok)
        self.assertTrue(os.path.exists(src_file))

        # Refuse deleting if keep does not exist
        ok, _, _ = lg.remove_library_video_and_sidecars(victim, keep + ".missing", [self.tv_lib], [self.collection])
        self.assertFalse(ok)
        self.assertTrue(os.path.exists(victim))

        # Valid deletion removes victim + matching sidecars, preserves keep + keep sidecar
        ok, _, sc = lg.remove_library_video_and_sidecars(victim, keep, [self.tv_lib], [self.collection])
        self.assertTrue(ok)
        self.assertEqual(sc, 2)
        self.assertFalse(os.path.exists(victim))
        self.assertFalse(os.path.exists(sidecar_nfo))
        self.assertFalse(os.path.exists(sidecar_thumb))
        self.assertTrue(os.path.exists(keep))
        self.assertTrue(os.path.exists(keep_nfo))

    def test_plugin_dry_run_vs_apply_and_ui_render(self) -> None:
        plugin = lg.LibraryGuard()
        plugin.init_plugin({
            "enabled": True,
            "dry_run": True,
            "notify": True,
            "tv_library_dirs": self.tv_lib,
            "all_library_dirs": self.tv_lib,
            "exclude_dirs": self.collection,
            "check_mediaserver": False,
            "auto_clean_ghost_history": True,
            "auto_clean_completed_sub": True,
            "auto_clean_dup_episodes": True,
        })
        # Create one duplicate episode
        s1 = os.path.join(self.tv_lib, "CleanMe (2025)", "Season 1")
        keep = self._touch(os.path.join(s1, "CleanMe - S01E01 - 2160p.mkv"), size=4096)
        victim = self._touch(os.path.join(s1, "CleanMe - S01E01 - 1080p.mkv"), size=1024)

        # Dry-run: detects duplicate, does NOT delete, notifies once (dedup on 2nd run)
        r1 = plugin.run_task(force_notify=False)
        self.assertEqual(r1["mode"], "DRY-RUN")
        self.assertEqual(r1["duplicate_episodes_total"], 1)
        self.assertTrue(os.path.exists(victim))
        self.assertEqual(len(plugin._messages), 1)

        r2 = plugin.run_task(force_notify=False)
        self.assertEqual(len(plugin._messages), 1)  # fingerprint dedup!

        # Apply mode: safely deletes lower-res duplicate in library
        plugin._dry_run = False
        r3 = plugin.run_task(force_notify=False)
        self.assertEqual(r3["mode"], "APPLY")
        self.assertEqual(r3["cleaned_summary"]["duplicate_files"], 1)
        self.assertFalse(os.path.exists(victim))
        self.assertTrue(os.path.exists(keep))

        # Verify get_form and get_page return valid Vuetify structures without error
        form, defaults = plugin.get_form()
        self.assertIsInstance(form, list)
        self.assertTrue(defaults["dry_run"])
        page = plugin.get_page()
        self.assertIsInstance(page, list)
        self.assertGreater(len(page), 2)

    def test_extra_detection_avoids_parent_pack_and_standalone_spinoff_false_positives(self) -> None:
        # 1. Parent pack dir name contains "幕后特辑" must NOT flag normal episodes
        show_pack = os.path.join(self.tv_lib, "PackShow (2019)", "Season 1")
        p1 = self._touch(os.path.join(show_pack, "PackShow - S01E01 - 1080p.mkv"))
        p2 = self._touch(os.path.join(show_pack, "PackShow - S01E02 - 1080p.mkv"))

        # 2. Standalone spinoff where 100% of >=3 episodes have .Extra. in src basename must NOT flag
        spinoff = os.path.join(self.tv_lib, "Spinoff (2019)", "Season 1")
        sp_files = [self._touch(os.path.join(spinoff, f"Spinoff - S01E{i:02d}.mkv")) for i in range(1, 5)]

        # 3. Single mixed-in .Extra. episode alongside normal episodes MUST still be flagged
        mixed = os.path.join(self.tv_lib, "MixedShow (2024)", "Season 1")
        m1 = self._touch(os.path.join(mixed, "MixedShow - S01E01.mkv"))
        m2 = self._touch(os.path.join(mixed, "MixedShow - S01E02.mkv"))
        m3 = self._touch(os.path.join(mixed, "MixedShow - S01E03.mkv"))

        dest_to_src = {
            p1: "/downloads/media/Drama/PackShow.全10集+幕后特辑/PackShow.EP01.mkv",
            p2: "/downloads/media/Drama/PackShow.全10集+幕后特辑/PackShow.EP02.mkv",
            **{f: f"/downloads/media/Drama/Main/Extra/Main.Extra.S01E{idx:02d}.mkv" for idx, f in enumerate(sp_files, 1)},
            m1: "/downloads/media/Drama/MixedShow/MixedShow.S01E01.mkv",
            m2: "/downloads/media/Drama/MixedShow/MixedShow.S01E02.Extra.mkv",
            m3: "/downloads/media/Drama/MixedShow/MixedShow.S01E03.mkv",
        }
        _, abnormals, _, _, _ = lg.scan_tv_library(
            tv_roots=[self.tv_lib],
            exclude_dirs=[self.collection],
            dest_to_src=dest_to_src,
        )
        flagged = [(a.show, a.filename) for a in abnormals]
        self.assertEqual(flagged, [("MixedShow (2024)", "MixedShow - S01E02.mkv")])


if __name__ == "__main__":
    unittest.main()
