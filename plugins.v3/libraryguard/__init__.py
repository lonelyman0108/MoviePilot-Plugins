"""MoviePilot V3 插件：媒体库健康巡检卫士（只读全维度巡检 + 确定性安全自动清理）。"""

from __future__ import annotations

import datetime as dt
import hashlib
import os
import re
import threading
import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from app.db.oper.subscribe import SubscribeOper
from app.db.oper.systemconfig import SystemConfigOper
from app.db.oper.transferhistory import TransferHistoryOper
from app.plugins import _PluginBase
from app.schemas.types import NotificationType, SystemConfigKey
from app.sdk.config import settings
from app.sdk.logging import logger
from app.sdk.services import MediaServerHelper

VIDEO_EXTS: Set[str] = {
    ".mkv", ".mp4", ".ts", ".m2ts", ".avi", ".mov",
    ".wmv", ".flv", ".rmvb", ".m4v", ".webm", ".iso",
}
SIDECAR_EXTS: Set[str] = {
    ".nfo", ".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt",
    ".sup", ".jpg", ".jpeg", ".png", ".webp",
}
SKIP_DIR_NAMES: Set[str] = {"@eaDir", "#recycle", ".DS_Store"}
SPECIAL_SEASON_NAMES: Set[str] = {"season 0", "season 00", "specials", "s00"}

EP_RANGE_RE = re.compile(r"S(\d{1,2})E(\d{1,4})(?:-E?(\d{1,4}))?", re.IGNORECASE)
PART_RE = re.compile(
    r"(?:^|[\s._-])(?:(part\d+|part[a-z]|cd\d+|disc\d+|disk\d+|dvd\d+)|"
    r"S\d{1,2}E\d{1,4}(?:-\d{1,2}))(?=\s+-|\.|[\s_-]|$)",
    re.IGNORECASE,
)
EP_SUFFIX_PART_RE = re.compile(r"S\d{1,2}E\d{1,4}-(\d{1,2}|part[a-z0-9]+)(?=\s+-|\.|$)", re.IGNORECASE)
RES_RE = re.compile(r"(?:^|[\s._\-\[\(])(2160p|4k|1080p|1080i|720p|576p|480p)(?:$|[\s._\-\]\)])", re.IGNORECASE)
VARIANT_RE = re.compile(
    r"(?:^|[\s._\-\[\(])("
    r"加长版|导演剪辑版|导剪版|未删减|蓝光原盘|"
    r"extended|directors?\.?cut|uncut|unrated|dc|remastered|imax"
    r")(?:$|[\s._\-\]\)])",
    re.IGNORECASE,
)
SUSPECT_EXTRA_FILENAME_RE = re.compile(
    r"(?:"
    r"\.(?:plus|pure|highlight)\.|"
    r"(?:^|[\s._\-])(?:Plus|Pure|Highlight|Special)(?=\s+-|\.)|"
    r"(?:纯享|花絮|加更|番外|未播|彩蛋|幕后特辑|WEB予告|ビジュアルコメンタリー|メイキング|Ura\.Jieshonhausu)"
    r")",
    re.IGNORECASE,
)
SUSPECT_DOT_EXTRA_RE = re.compile(r"(?:\.extra\.|(?:^|[\s._\-])Extra(?=\s+-|\.))", re.IGNORECASE)
SUSPECT_EXTRA_SUBDIR_NAMES: Set[str] = {
    "events&making", "opeds", "orchestra concert", "special disc",
    "bonus", "sps", "specials", "making", "pv", "cm", "menu",
}

RES_RANK: Dict[str, int] = {
    "2160p": 400,
    "4k": 400,
    "1080p": 300,
    "1080i": 250,
    "720p": 200,
    "576p": 150,
    "480p": 100,
}

MAX_DETAIL_ROWS = 60
MAX_CLEANUP_HISTORY = 100
NOTICE_TTL_SEC = 300.0


def parse_lines(raw: Optional[str]) -> List[str]:
    """按行解析路径或关键词配置，去重并规范化。"""
    if not raw:
        return []
    items: List[str] = []
    for line in str(raw).splitlines():
        val = line.strip()
        if not val or val.startswith("#"):
            continue
        if val not in items:
            items.append(val)
    return items


def parse_paths(raw: Optional[str]) -> List[str]:
    """按行解析目录路径配置并规范化。"""
    result: List[str] = []
    for item in parse_lines(raw):
        norm = os.path.normpath(item)
        if norm not in result:
            result.append(norm)
    return result


def is_under(path: str, parent: str) -> bool:
    """判断 path 是否等于或位于 parent 目录之下。"""
    p = os.path.normpath(path)
    r = os.path.normpath(parent)
    if r == "/":
        return p.startswith("/")
    return p == r or p.startswith(r + "/")


def is_path_excluded(path: str, exclude_dirs: List[str]) -> bool:
    """校验路径及 realpath 是否命中排除目录（防软链逃逸）。"""
    if not path or not exclude_dirs:
        return False
    norm = os.path.normpath(path)
    try:
        real = os.path.realpath(norm)
    except OSError:
        real = norm
    return any(is_under(norm, ex) or is_under(real, ex) for ex in exclude_dirs)


def is_path_inside_any(path: str, roots: List[str]) -> bool:
    """校验路径及 realpath 均位于允许的根目录集合之内。"""
    if not path or not roots:
        return False
    norm = os.path.normpath(path)
    try:
        real = os.path.realpath(norm)
    except OSError:
        real = norm
    return (
        any(is_under(norm, root) for root in roots)
        and any(is_under(real, root) for root in roots)
    )


def parse_dt_ts(value: Any) -> float:
    """解析日期字符串或 datetime 为 Unix 时间戳。"""
    if not value:
        return 0.0
    if isinstance(value, (int, float)):
        return float(value) if value > 0 else 0.0
    if isinstance(value, dt.datetime):
        try:
            return value.timestamp()
        except OSError:
            return 0.0
    text = str(value).strip()[:19]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(text, fmt).timestamp()
        except ValueError:
            continue
    return 0.0


def fmt_size(num: float) -> str:
    """格式化字节数为易读单位。"""
    val = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(val) < 1024.0:
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{val:.2f} PB"


def resolution_rank(filename: str) -> int:
    """从文件名提取清晰度优先级权重。"""
    match = RES_RE.search(filename)
    if not match:
        return 0
    return RES_RANK.get(match.group(1).lower(), 0)


def extract_part_key(filename: str) -> str:
    """提取合法分片标识（如 -Part1 / -PartA / S00E01-1），防止分片误判为重复。"""
    m1 = EP_SUFFIX_PART_RE.search(filename)
    if m1:
        return m1.group(1).lower()
    m2 = PART_RE.search(filename)
    if m2 and m2.group(1):
        return m2.group(1).lower()
    return ""


def extract_variant_key(filename: str) -> str:
    """提取内容版本变体（如导剪版/加长版），防止不同剪辑版本互相清理。"""
    hits = sorted({m.group(1).lower() for m in VARIANT_RE.finditer(filename)})
    return ",".join(hits)


def format_ep_list(eps: List[int]) -> str:
    """将缺失集号压缩为紧凑区间文本，如 `E01-E09, E21`。"""
    if not eps:
        return ""
    ordered = sorted(set(eps))
    ranges: List[str] = []
    start = prev = ordered[0]
    for num in ordered[1:]:
        if num == prev + 1:
            prev = num
            continue
        ranges.append(f"E{start:02d}" if start == prev else f"E{start:02d}-E{prev:02d}")
        start = prev = num
    ranges.append(f"E{start:02d}" if start == prev else f"E{start:02d}-E{prev:02d}")
    return ", ".join(ranges)


def detect_outlier_episodes(
    ep_numbers: List[int],
    jump_threshold: int = 30,
    abs_threshold: int = 200,
) -> Set[int]:
    """
    识别单季内的异常大集数（如 CRC32 被误解析为 E71 / E571 / E904）。
    对连续长番（如 E01..E1100 无大跳变）不误报。
    """
    unique = sorted({e for e in ep_numbers if e > 0})
    if not unique:
        return set()
    outliers: Set[int] = set()
    if len(unique) == 1:
        if unique[0] >= abs_threshold:
            outliers.add(unique[0])
        return outliers

    # 从小到大扫描，首次出现 >= jump_threshold 的剧烈跳变即判定其后为离群集数
    jump_start: Optional[int] = None
    for idx in range(1, len(unique)):
        gap = unique[idx] - unique[idx - 1]
        if gap >= jump_threshold:
            jump_start = unique[idx]
            break

    if jump_start is not None:
        for e in unique:
            if e >= jump_start:
                outliers.add(e)
    return outliers


@dataclass
class EpisodeGapItem:
    show: str
    season: str
    present_count: int
    max_ep: int
    missing: List[int]
    missing_text: str


@dataclass
class AbnormalEpisodeItem:
    show: str
    season: str
    filename: str
    path: str
    reason: str
    src: str = ""


@dataclass
class DuplicateFileItem:
    path: str
    filename: str
    size: int
    res_rank: int
    src: str = ""


@dataclass
class DuplicateEpisodeGroup:
    show: str
    season: str
    ep_key: str
    keep: DuplicateFileItem
    victims: List[DuplicateFileItem]
    action: str  # CLEANABLE | SKIP_PROTECTED | SKIP_VARIANT
    reason: str = ""


@dataclass
class GhostHistoryItem:
    history_id: int
    title: str
    year: str
    media_type: str
    seasons: str
    episodes: str
    dest: str
    date: str


@dataclass
class CompletedSubscribeItem:
    sub_id: int
    name: str
    year: str
    media_type: str
    season: Optional[int]
    total_episode: int
    lack_episode: int


@dataclass
class TransferIssueItem:
    kind: str  # failed_history | stale_pending
    record_id: int
    title: str
    src: str
    state: str
    error: str
    updated_at: str


@dataclass
class MediaServerIssueItem:
    server: str
    kind: str  # no_tmdb | dup_tmdb
    tmdb_id: str
    title: str
    paths: List[str] = field(default_factory=list)


def scan_tv_library(
    tv_roots: List[str],
    exclude_dirs: List[str],
    dest_to_src: Optional[Dict[str, str]] = None,
    jump_threshold: int = 30,
    abs_threshold: int = 200,
) -> Tuple[
    List[EpisodeGapItem],
    List[AbnormalEpisodeItem],
    List[DuplicateEpisodeGroup],
    int,
    int,
]:
    """
    一次性遍历剧集媒体库，返回：
    (缺集清单, 异常集/疑似衍生清单, 同集多文件清单, 扫描剧集数, 扫描视频文件数)
    """
    dest_map = dest_to_src or {}
    gaps: List[EpisodeGapItem] = []
    abnormals: List[AbnormalEpisodeItem] = []
    duplicates: List[DuplicateEpisodeGroup] = []
    show_count = 0
    video_count = 0

    for lib_root in tv_roots:
        if not lib_root or not os.path.isdir(lib_root):
            continue
        if is_path_excluded(lib_root, exclude_dirs):
            continue
        try:
            shows = sorted(os.listdir(lib_root))
        except OSError:
            continue

        for show in shows:
            if show.startswith(".") or show in SKIP_DIR_NAMES:
                continue
            show_path = os.path.join(lib_root, show)
            if not os.path.isdir(show_path) or is_path_excluded(show_path, exclude_dirs):
                continue
            show_count += 1

            try:
                seasons = sorted(os.listdir(show_path))
            except OSError:
                continue

            for season in seasons:
                if season.startswith(".") or season in SKIP_DIR_NAMES:
                    continue
                season_path = os.path.join(show_path, season)
                if not os.path.isdir(season_path):
                    continue
                is_special = season.strip().lower() in SPECIAL_SEASON_NAMES

                try:
                    entries = sorted(os.listdir(season_path))
                except OSError:
                    continue

                season_eps: List[int] = []
                ep_file_records: List[Tuple[int, str, str, str]] = []
                dot_extra_candidates: List[Tuple[str, str, str]] = []
                season_regular_count = 0
                grouped_files: Dict[Tuple[str, str], List[DuplicateFileItem]] = defaultdict(list)

                for fn in entries:
                    if fn.startswith(".") or fn.startswith("._"):
                        continue
                    ext = os.path.splitext(fn)[1].lower()
                    if ext not in VIDEO_EXTS:
                        continue
                    fp = os.path.join(season_path, fn)
                    if not os.path.isfile(fp):
                        continue
                    video_count += 1
                    try:
                        fsize = os.path.getsize(fp)
                    except OSError:
                        fsize = 0

                    norm_fp = os.path.normpath(fp)
                    src_path = dest_map.get(norm_fp, "")
                    m = EP_RANGE_RE.search(fn)

                    if not m:
                        abnormals.append(AbnormalEpisodeItem(
                            show=show,
                            season=season,
                            filename=fn,
                            path=norm_fp,
                            reason="无季集编号 (NO_EP)",
                            src=src_path,
                        ))
                        continue

                    s_num = int(m.group(1))
                    e1 = int(m.group(2))
                    e2 = int(m.group(3)) if m.group(3) else e1

                    # 检查倒序多集（如 S00E13-E03）
                    if m.group(3) and e2 < e1:
                        abnormals.append(AbnormalEpisodeItem(
                            show=show,
                            season=season,
                            filename=fn,
                            path=norm_fp,
                            reason=f"倒序集号 ({m.group(0)})",
                            src=src_path,
                        ))
                    elif not is_special and e1 > 0:
                        if e2 >= e1 and (e2 - e1) < 20:
                            for e_idx in range(e1, e2 + 1):
                                season_eps.append(e_idx)
                        else:
                            season_eps.append(e1)
                        ep_file_records.append((e1, fn, norm_fp, src_path))

                    # 检查非特别篇中混入疑似衍生垃圾（仅检查目标/源文件名与明确特典子目录，避免父合集目录名误报）
                    if not is_special:
                        season_regular_count += 1
                        src_base = os.path.basename(src_path) if src_path else ""
                        src_parent_name = os.path.basename(os.path.dirname(src_path)).lower() if src_path else ""
                        if SUSPECT_EXTRA_FILENAME_RE.search(fn) or (src_base and SUSPECT_EXTRA_FILENAME_RE.search(src_base)):
                            abnormals.append(AbnormalEpisodeItem(
                                show=show,
                                season=season,
                                filename=fn,
                                path=norm_fp,
                                reason="疑似衍生/花絮/加更混入正片",
                                src=src_path,
                            ))
                        elif src_parent_name in SUSPECT_EXTRA_SUBDIR_NAMES:
                            abnormals.append(AbnormalEpisodeItem(
                                show=show,
                                season=season,
                                filename=fn,
                                path=norm_fp,
                                reason=f"源文件位于特典子目录 ({src_parent_name})",
                                src=src_path,
                            ))
                        elif src_base and SUSPECT_DOT_EXTRA_RE.search(src_base):
                            dot_extra_candidates.append((fn, norm_fp, src_path))

                    # 按 (SxxExx, part_key) 聚合检查同集多文件
                    ep_key = f"S{s_num:02d}E{e1:02d}" + (f"-E{e2:02d}" if m.group(3) and e2 >= e1 else "")
                    part_key = extract_part_key(fn)
                    grouped_files[(ep_key, part_key)].append(DuplicateFileItem(
                        path=norm_fp,
                        filename=fn,
                        size=fsize,
                        res_rank=resolution_rank(fn),
                        src=src_path,
                    ))

                # 仅当 .Extra. 并非整季独立衍生剧（即非全部集数均带 .Extra. 且 >=3 集）时告警
                if dot_extra_candidates and not (season_regular_count >= 3 and len(dot_extra_candidates) == season_regular_count):
                    for fn, norm_fp, src_path in dot_extra_candidates:
                        abnormals.append(AbnormalEpisodeItem(
                            show=show,
                            season=season,
                            filename=fn,
                            path=norm_fp,
                            reason="疑似衍生/花絮/加更混入正片",
                            src=src_path,
                        ))

                # 检测单季异常大集数（CRC32 假集数）
                outliers = detect_outlier_episodes(
                    season_eps,
                    jump_threshold=jump_threshold,
                    abs_threshold=abs_threshold,
                )
                for e1, fn, norm_fp, src_path in ep_file_records:
                    if e1 in outliers:
                        abnormals.append(AbnormalEpisodeItem(
                            show=show,
                            season=season,
                            filename=fn,
                            path=norm_fp,
                            reason=f"异常大集号 (E{e1}，疑似 CRC32/特典误识)",
                            src=src_path,
                        ))

                # 排除离群异常集号后再检测缺集断号
                if not is_special:
                    normal_eps = sorted({e for e in season_eps if e > 0 and e not in outliers})
                    if normal_eps:
                        max_ep = max(normal_eps)
                        missing = sorted(set(range(1, max_ep + 1)) - set(normal_eps))
                        if missing:
                            gaps.append(EpisodeGapItem(
                                show=show,
                                season=season,
                                present_count=len(normal_eps),
                                max_ep=max_ep,
                                missing=missing,
                                missing_text=format_ep_list(missing),
                            ))

                # 评估同季同集多文件组
                for (ep_key, part_key), items in sorted(grouped_files.items()):
                    if len(items) < 2:
                        continue
                    display_ep = f"{ep_key}-{part_key}" if part_key else ep_key
                    variants = {extract_variant_key(it.filename) for it in items}
                    ranked = sorted(items, key=lambda x: (x.res_rank, x.size, x.filename), reverse=True)
                    keep = ranked[0]
                    victims = ranked[1:]

                    if len(variants) > 1:
                        duplicates.append(DuplicateEpisodeGroup(
                            show=show,
                            season=season,
                            ep_key=display_ep,
                            keep=keep,
                            victims=victims,
                            action="SKIP_VARIANT",
                            reason="存在不同剪辑版本（如导剪/加长版），跳过自动清理",
                        ))
                        continue

                    if any(is_path_excluded(it.src, exclude_dirs) for it in items if it.src):
                        duplicates.append(DuplicateEpisodeGroup(
                            show=show,
                            season=season,
                            ep_key=display_ep,
                            keep=keep,
                            victims=victims,
                            action="SKIP_PROTECTED",
                            reason="关联源文件位于受保护排除目录，跳过自动清理",
                        ))
                        continue

                    duplicates.append(DuplicateEpisodeGroup(
                        show=show,
                        season=season,
                        ep_key=display_ep,
                        keep=keep,
                        victims=victims,
                        action="CLEANABLE",
                        reason="",
                    ))

    return gaps, abnormals, duplicates, show_count, video_count


def find_ghost_histories(
    histories: List[Dict[str, Any]],
    library_roots: List[str],
    exclude_dirs: List[str],
    now_ts: float,
    grace_hours: float = 2.0,
) -> List[GhostHistoryItem]:
    """
    识别目标文件已不存在的幽灵整理历史。
    挂载点保护：若目标所属的媒体库根目录本身不存在/未挂载，跳过该根下全部记录以防误清。
    """
    healthy_roots = [os.path.normpath(r) for r in library_roots if r and os.path.isdir(r)]
    if not healthy_roots:
        return []

    grace_sec = max(0.0, grace_hours) * 3600.0
    ghosts: List[GhostHistoryItem] = []

    for h in histories:
        if not h.get("status"):
            continue
        dest_storage = str(h.get("dest_storage") or "local").strip().lower()
        if dest_storage not in ("", "local"):
            continue
        dest = str(h.get("dest") or "").strip()
        if not dest:
            continue
        norm_dest = os.path.normpath(dest)
        # 必须属于当前健康挂载的媒体库根目录之一，防止掉盘误清
        if not any(is_under(norm_dest, r) for r in healthy_roots):
            continue
        if is_path_excluded(norm_dest, exclude_dirs):
            continue
        ts = parse_dt_ts(h.get("date"))
        if ts > 0 and (now_ts - ts) < grace_sec:
            continue
        if not os.path.exists(norm_dest):
            ghosts.append(GhostHistoryItem(
                history_id=int(h["id"]),
                title=str(h.get("title") or ""),
                year=str(h.get("year") or ""),
                media_type=str(h.get("type") or ""),
                seasons=str(h.get("seasons") or ""),
                episodes=str(h.get("episodes") or ""),
                dest=norm_dest,
                date=str(h.get("date") or ""),
            ))
    return ghosts


def find_completed_subscribes(
    subscribes: List[Dict[str, Any]],
    tv_only: bool = True,
    ignore_ids: Optional[Set[int]] = None,
    ignore_keywords: Optional[List[str]] = None,
) -> List[CompletedSubscribeItem]:
    """筛选已齐集（lack_episode == 0）且未开启洗版（best_version == 0）的运行中订阅。"""
    skip_ids = ignore_ids or set()
    skip_kws = [k.lower() for k in (ignore_keywords or []) if k]
    result: List[CompletedSubscribeItem] = []

    for sub in subscribes:
        sid = int(sub.get("id") or 0)
        if sid <= 0 or sid in skip_ids:
            continue
        state = str(sub.get("state") or "").strip().upper()
        if state != "R":
            continue
        mtype = str(sub.get("type") or "").strip()
        if tv_only and mtype == "电影":
            continue
        if int(sub.get("best_version") or 0) != 0:
            continue
        total_ep = int(sub.get("total_episode") or 0)
        lack_ep = sub.get("lack_episode")
        if total_ep <= 0 or lack_ep is None or int(lack_ep) != 0:
            continue
        name = str(sub.get("name") or "")
        if any(kw in name.lower() for kw in skip_kws):
            continue
        result.append(CompletedSubscribeItem(
            sub_id=sid,
            name=name,
            year=str(sub.get("year") or ""),
            media_type=mtype,
            season=sub.get("season"),
            total_episode=total_ep,
            lack_episode=0,
        ))
    return result


def find_transfer_issues(
    histories: List[Dict[str, Any]],
    pending_rows: List[Dict[str, Any]],
    now_ts: float,
    stale_hours: float = 24.0,
) -> List[TransferIssueItem]:
    """汇总失败整理记录与滞留/卡死的 pending 队列项。"""
    issues: List[TransferIssueItem] = []
    stale_sec = max(1.0, stale_hours) * 3600.0

    for h in histories:
        if h.get("status"):
            continue
        issues.append(TransferIssueItem(
            kind="failed_history",
            record_id=int(h.get("id") or 0),
            title=str(h.get("title") or os.path.basename(str(h.get("src") or ""))),
            src=str(h.get("src") or ""),
            state="failed",
            error=str(h.get("errmsg") or "整理失败"),
            updated_at=str(h.get("date") or ""),
        ))

    for p in pending_rows:
        exec_state = str(p.get("execution_state") or "").strip().lower()
        state = str(p.get("state") or "").strip().lower()
        updated_str = str(p.get("updated_at") or p.get("created_at") or "")
        ts = parse_dt_ts(updated_str)
        is_stuck = (
            exec_state in ("failed", "manual_review")
            or state == "failed"
            or (ts > 0 and (now_ts - ts) >= stale_sec)
        )
        if not is_stuck:
            continue
        src = str(p.get("src_path") or "")
        issues.append(TransferIssueItem(
            kind="stale_pending",
            record_id=int(p.get("id") or 0),
            title=os.path.basename(src) or f"Pending #{p.get('id')}",
            src=src,
            state=exec_state or state or "pending",
            error=str(p.get("last_error") or "队列滞留超时"),
            updated_at=updated_str,
        ))
    return issues


def audit_mediaserver_series(
    server_name: str,
    series_items: List[Dict[str, Any]],
) -> List[MediaServerIssueItem]:
    """分析媒体服务器剧集清单，检测无 TMDB ID 与重复 TMDB ID（双海报）。"""
    issues: List[MediaServerIssueItem] = []
    by_tmdb: Dict[str, List[Tuple[str, str]]] = defaultdict(list)

    for item in series_items:
        name = str(item.get("Name") or "")
        year = item.get("ProductionYear")
        title = f"{name} ({year})" if year else name
        path = str(item.get("Path") or "")
        pids = item.get("ProviderIds") or {}
        tmdb = str(pids.get("Tmdb") or pids.get("tmdb") or "").strip()
        if not tmdb:
            issues.append(MediaServerIssueItem(
                server=server_name,
                kind="no_tmdb",
                tmdb_id="",
                title=title,
                paths=[path] if path else [],
            ))
        else:
            by_tmdb[tmdb].append((title, path))

    for tmdb, entries in sorted(by_tmdb.items()):
        if len(entries) > 1:
            issues.append(MediaServerIssueItem(
                server=server_name,
                kind="dup_tmdb",
                tmdb_id=tmdb,
                title=entries[0][0],
                paths=[p for _, p in entries if p],
            ))
    return issues


def remove_library_video_and_sidecars(
    victim_path: str,
    keep_path: str,
    library_roots: List[str],
    exclude_dirs: List[str],
) -> Tuple[bool, str, int]:
    """
    安全删除媒体库内的重复低质视频硬链接及其匹配同前缀 sidecar。
    三重安全校验：
      1. victim 必须位于 library_roots 内且不命中 exclude_dirs；
      2. keep 必须真实存在、非空且与 victim 路径不同；
      3. 绝不触碰下载源目录。
    """
    norm_v = os.path.normpath(victim_path)
    norm_k = os.path.normpath(keep_path)
    if norm_v == norm_k:
        return False, "目标与保留路径相同，拒绝删除", 0
    if not is_path_inside_any(norm_v, library_roots) or is_path_excluded(norm_v, exclude_dirs):
        return False, "路径不在受控媒体库内或命中排除目录，拒绝删除", 0
    if not os.path.isfile(norm_k):
        return False, "拟保留的高质版本不存在，拒绝删除", 0
    try:
        if os.path.getsize(norm_k) <= 0:
            return False, "拟保留的高质版本为空文件，拒绝删除", 0
    except OSError as err:
        return False, f"无法校验保留文件：{err}", 0
    if not os.path.isfile(norm_v):
        return False, "待清理文件已不存在", 0

    try:
        os.remove(norm_v)
    except OSError as err:
        return False, f"删除文件失败：{err}", 0

    sidecars_removed = 0
    parent = os.path.dirname(norm_v)
    stem = os.path.splitext(os.path.basename(norm_v))[0]
    try:
        for fn in os.listdir(parent):
            ext = os.path.splitext(fn)[1].lower()
            if ext not in SIDECAR_EXTS:
                continue
            if fn.startswith(stem + ".") or fn.startswith(stem + "-"):
                sp = os.path.join(parent, fn)
                if os.path.isfile(sp) and is_path_inside_any(sp, library_roots):
                    try:
                        os.remove(sp)
                        sidecars_removed += 1
                    except OSError:
                        pass
    except OSError:
        pass
    return True, "ok", sidecars_removed


def compute_report_fingerprint(report: Dict[str, Any]) -> str:
    """生成巡检结果稳定指纹，用于通知去重（异常无变化时不重复推送）。"""
    payload = {
        "gaps": [(g["show"], g["season"], g["missing_text"]) for g in report.get("episode_gaps", [])],
        "abnormals": [(a["show"], a["season"], a["filename"], a["reason"]) for a in report.get("abnormal_episodes", [])],
        "dups": [(d["show"], d["season"], d["ep_key"], d["action"], len(d["victims"])) for d in report.get("duplicate_episodes", [])],
        "transfers": [(t["kind"], t["record_id"], t["state"]) for t in report.get("transfer_issues", [])],
        "ghosts": len(report.get("ghost_histories", [])),
        "subs": [s["sub_id"] for s in report.get("completed_subscribes", [])],
        "ms": [(m["server"], m["kind"], m["tmdb_id"], m["title"]) for m in report.get("mediaserver_issues", [])],
        "cleaned": report.get("cleaned_summary", {}),
    }
    raw = repr(payload).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


class LibraryGuard(_PluginBase):
    """媒体库健康巡检与安全自动清理插件（MoviePilot V3）。"""

    plugin_name = "媒体库巡检卫士"
    plugin_desc = "定期巡检剧集缺集、异常集数、同集多文件、整理卡死与 Emby 重复条目，并支持幽灵历史、已齐集订阅与媒体库重复硬链接的确定性安全清理（绝不触碰源目录与做种）。"
    plugin_icon = "https://raw.githubusercontent.com/lonelyman0108/MoviePilot-Plugins/main/icons/libraryguard.png"
    plugin_version = "1.0.1"
    plugin_author = "lonelyman0108"
    author_url = "https://github.com/lonelyman0108"
    plugin_config_prefix = "libraryguard_"
    plugin_order = 26
    auth_level = 1

    def __init__(self) -> None:
        super().__init__()
        self._enabled: bool = False
        self._dry_run: bool = True
        self._onlyonce: bool = False
        self._notify: bool = True
        self._notify_empty: bool = False
        self._cron: str = "0 5 * * 0"

        self._tv_library_dirs: str = ""
        self._all_library_dirs: str = ""
        self._exclude_dirs: str = ""

        self._check_mediaserver: bool = True
        self._check_tv_sub_only: bool = True
        self._ignore_sub_ids: str = ""
        self._ignore_sub_keywords: str = ""

        self._auto_clean_ghost_history: bool = True
        self._auto_clean_completed_sub: bool = True
        self._auto_clean_dup_episodes: bool = False
        self._refresh_mediaserver: bool = True

        self._ep_jump_threshold: int = 30
        self._ep_abs_threshold: int = 200
        self._pending_stale_hours: float = 24.0
        self._ghost_grace_hours: float = 2.0
        self._max_clean_per_run: int = 50

        self._scheduler: Optional[BackgroundScheduler] = None
        self._lock = threading.Lock()

    @staticmethod
    def _parse_int(value: Any, default: int) -> int:
        try:
            return int(float(value)) if value not in (None, "") else default
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _parse_float(value: Any, default: float) -> float:
        try:
            return float(value) if value not in (None, "") else default
        except (TypeError, ValueError):
            return default

    def init_plugin(self, config: Optional[dict] = None) -> None:
        """加载配置并在勾选立即运行时调度一次后台巡检。"""
        self.stop_service()
        if not config:
            return

        self._enabled = bool(config.get("enabled", False))
        self._dry_run = bool(config.get("dry_run", True))
        self._onlyonce = bool(config.get("onlyonce", False))
        self._notify = bool(config.get("notify", True))
        self._notify_empty = bool(config.get("notify_empty", False))
        self._cron = str(config.get("cron") or "0 5 * * 0").strip()

        self._tv_library_dirs = str(config.get("tv_library_dirs") or "")
        self._all_library_dirs = str(config.get("all_library_dirs") or "")
        self._exclude_dirs = str(config.get("exclude_dirs") or "")

        self._check_mediaserver = bool(config.get("check_mediaserver", True))
        self._check_tv_sub_only = bool(config.get("check_tv_sub_only", True))
        self._ignore_sub_ids = str(config.get("ignore_sub_ids") or "")
        self._ignore_sub_keywords = str(config.get("ignore_sub_keywords") or "")

        self._auto_clean_ghost_history = bool(config.get("auto_clean_ghost_history", True))
        self._auto_clean_completed_sub = bool(config.get("auto_clean_completed_sub", True))
        self._auto_clean_dup_episodes = bool(config.get("auto_clean_dup_episodes", False))
        self._refresh_mediaserver = bool(config.get("refresh_mediaserver", True))

        self._ep_jump_threshold = max(5, self._parse_int(config.get("ep_jump_threshold"), 30))
        self._ep_abs_threshold = max(50, self._parse_int(config.get("ep_abs_threshold"), 200))
        self._pending_stale_hours = max(1.0, self._parse_float(config.get("pending_stale_hours"), 24.0))
        self._ghost_grace_hours = max(0.0, self._parse_float(config.get("ghost_grace_hours"), 2.0))
        self._max_clean_per_run = max(1, self._parse_int(config.get("max_clean_per_run"), 50))

        if self._onlyonce:
            self._onlyonce = False
            saved = dict(config)
            saved["onlyonce"] = False
            self.update_config(saved)
            self._scheduler = BackgroundScheduler(timezone=settings.TZ)
            run_at = dt.datetime.now(self._scheduler.timezone) + dt.timedelta(seconds=3)
            self._scheduler.add_job(
                func=self.run_task,
                trigger="date",
                run_date=run_at,
                kwargs={"force_notify": True},
                name="媒体库巡检卫士（立即运行）",
            )
            self._scheduler.start()
            logger.info("LibraryGuard：已调度 3 秒后立即执行巡检（dry_run=%s）", self._dry_run)

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {
                "path": "/report",
                "endpoint": self._api_get_report,
                "methods": ["GET"],
                "summary": "获取最近一次媒体库巡检报告",
                "description": "返回最新巡检摘要、各项异常明细及安全自动清理统计。",
            },
            {
                "path": "/rescan",
                "endpoint": self._api_rescan,
                "methods": ["GET", "POST"],
                "auth": "bear",
                "summary": "立即执行一次媒体库巡检",
                "description": "同步触发巡检并刷新详情页数据。",
            },
        ]

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled or not self._cron:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._cron)
        except Exception as err:
            logger.error("LibraryGuard：Cron 表达式无效（%s）：%s", self._cron, err)
            return []
        return [
            {
                "id": "LibraryGuard",
                "name": "媒体库健康巡检与安全清理",
                "trigger": trigger,
                "func": self.run_task,
                "kwargs": {"force_notify": False},
            }
        ]

    def stop_service(self) -> None:
        if self._scheduler:
            try:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown(wait=False)
            except Exception as err:
                logger.debug("LibraryGuard：停止调度器异常：%s", err)
            self._scheduler = None

    def _set_notice(self, ntype: str, text: str) -> None:
        self.save_data("last_notice", {
            "type": ntype,
            "text": text,
            "expires": time.time() + NOTICE_TTL_SEC,
        })

    def _get_active_notice(self) -> Optional[Dict[str, Any]]:
        notice = self.get_data("last_notice")
        if isinstance(notice, dict) and float(notice.get("expires", 0)) > time.time():
            return notice
        return None

    def _api_get_report(self, apikey: str = "") -> Dict[str, Any]:
        if apikey != settings.API_TOKEN:
            return {"success": False, "message": "API 密钥错误", "data": None}
        return {
            "success": True,
            "message": "",
            "data": {
                "last_report": self.get_data("last_report") or {},
                "stats": self.get_data("stats") or {},
                "cleanup_history": (self.get_data("cleanup_history") or [])[:50],
            },
        }

    def _api_rescan(self) -> Dict[str, Any]:
        report = self.run_task(force_notify=False)
        if not report:
            self._set_notice("warning", "上一次巡检任务仍在执行中，请稍后刷新。")
            return {"success": False, "message": "任务正在运行中", "data": None}
        if report.get("error"):
            self._set_notice("error", str(report["error"]))
            return {"success": False, "message": str(report["error"]), "data": None}
        total_issues = int(report.get("total_issues", 0))
        cleaned = report.get("cleaned_summary") or {}
        cleaned_total = (
            int(cleaned.get("ghost_histories", 0))
            + int(cleaned.get("completed_subscribes", 0))
            + int(cleaned.get("duplicate_files", 0))
        )
        msg = f"巡检完成（耗时 {report.get('elapsed_sec', 0)}s）：发现 {total_issues} 项异常"
        if cleaned_total > 0:
            msg += f"，自动安全清理 {cleaned_total} 项"
        self._set_notice("success" if total_issues == 0 else "info", msg + "。")
        return {"success": True, "message": "巡检完成", "data": None}

    def _resolve_directories(self) -> Tuple[List[str], List[str], List[str]]:
        """解析剧集媒体库目录、全量媒体库目录与排除目录（留空时自动读取 MP 目录配置）。"""
        tv_roots = parse_paths(self._tv_library_dirs)
        all_roots = parse_paths(self._all_library_dirs)
        exclude_dirs = parse_paths(self._exclude_dirs)

        if not tv_roots or not all_roots:
            try:
                raw_dirs = SystemConfigOper().get(SystemConfigKey.Directories) or []
                for item in raw_dirs:
                    if not isinstance(item, dict):
                        continue
                    storage = str(item.get("library_storage") or item.get("storage") or "local").strip().lower()
                    if storage not in ("", "local"):
                        continue
                    lib_path = str(item.get("library_path") or "").strip()
                    if not lib_path:
                        continue
                    norm = os.path.normpath(lib_path)
                    if not all_roots or norm not in all_roots:
                        if not parse_paths(self._all_library_dirs):
                            if norm not in all_roots:
                                all_roots.append(norm)
                    if str(item.get("media_type") or "") == "电视剧":
                        if not parse_paths(self._tv_library_dirs) and norm not in tv_roots:
                            tv_roots.append(norm)
            except Exception as err:
                logger.warning("LibraryGuard：自动读取系统目录配置失败：%s", err)

        for r in tv_roots:
            if r not in all_roots:
                all_roots.append(r)
        return tv_roots, all_roots, exclude_dirs

    @staticmethod
    def _load_histories() -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        try:
            records = TransferHistoryOper().list_by_date("1970-01-01") or []
            for rec in records:
                rows.append({
                    "id": getattr(rec, "id", 0),
                    "src": getattr(rec, "src", "") or "",
                    "dest": getattr(rec, "dest", "") or "",
                    "dest_storage": getattr(rec, "dest_storage", "") or "local",
                    "type": getattr(rec, "type", "") or "",
                    "title": getattr(rec, "title", "") or "",
                    "year": getattr(rec, "year", "") or "",
                    "seasons": getattr(rec, "seasons", "") or "",
                    "episodes": getattr(rec, "episodes", "") or "",
                    "status": bool(getattr(rec, "status", False)),
                    "errmsg": getattr(rec, "errmsg", "") or "",
                    "date": getattr(rec, "date", "") or "",
                })
        except Exception as err:
            logger.warning("LibraryGuard：读取整理历史失败：%s", err)
        return rows

    @staticmethod
    def _load_pending_rows() -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        try:
            from app.db import SessionFactory
            from app.db.models.transferpending import TransferPending

            with SessionFactory() as db:
                items = db.query(TransferPending).all()
                for item in items:
                    rows.append({
                        "id": getattr(item, "id", 0),
                        "src_path": getattr(item, "src_path", "") or "",
                        "state": getattr(item, "state", "") or "",
                        "execution_state": getattr(item, "execution_state", "") or "",
                        "last_error": getattr(item, "last_error", "") or "",
                        "created_at": getattr(item, "created_at", "") or "",
                        "updated_at": getattr(item, "updated_at", "") or "",
                    })
        except Exception as err:
            logger.debug("LibraryGuard：读取 TransferPending 跳过或失败：%s", err)
        return rows

    @staticmethod
    def _load_subscribes() -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        try:
            items = SubscribeOper().list() or []
            for item in items:
                rows.append({
                    "id": getattr(item, "id", 0),
                    "name": getattr(item, "name", "") or "",
                    "year": getattr(item, "year", "") or "",
                    "type": getattr(item, "type", "") or "",
                    "season": getattr(item, "season", None),
                    "total_episode": getattr(item, "total_episode", 0),
                    "lack_episode": getattr(item, "lack_episode", None),
                    "best_version": getattr(item, "best_version", 0),
                    "state": getattr(item, "state", "") or "",
                })
        except Exception as err:
            logger.warning("LibraryGuard：读取订阅列表失败：%s", err)
        return rows

    @staticmethod
    def _query_mediaserver_issues() -> List[MediaServerIssueItem]:
        issues: List[MediaServerIssueItem] = []
        try:
            services = MediaServerHelper().get_services() or {}
        except Exception as err:
            logger.warning("LibraryGuard：获取媒体服务器列表失败：%s", err)
            return issues

        for name, svc in services.items():
            stype = str(getattr(svc, "type", "") or "").lower()
            inst = getattr(svc, "instance", None)
            if not inst or stype not in ("emby", "jellyfin"):
                continue
            try:
                if hasattr(inst, "is_inactive") and inst.is_inactive():
                    continue
                host = getattr(inst, "_host", "") or ""
                apikey = getattr(inst, "_apikey", "") or ""
                if not host or not apikey:
                    continue
                prefix = "emby/" if stype == "emby" else ""
                url = (
                    f"{host.rstrip('/')}/{prefix}Items"
                    f"?IncludeItemTypes=Series&Recursive=true"
                    f"&Fields=ProviderIds,Path,ProductionYear&api_key={apikey}"
                )
                resp = inst.get_data(url)
                if resp is None or getattr(resp, "status_code", 0) != 200:
                    continue
                data = resp.json() or {}
                items = data.get("Items") or []
                issues.extend(audit_mediaserver_series(name, items))
            except Exception as err:
                logger.warning("LibraryGuard：检查媒体服务器 %s 失败：%s", name, err)
        return issues

    @staticmethod
    def _refresh_all_mediaservers() -> int:
        refreshed = 0
        try:
            services = MediaServerHelper().get_services() or {}
            for name, svc in services.items():
                inst = getattr(svc, "instance", None)
                if inst and hasattr(inst, "refresh_root_library"):
                    try:
                        if hasattr(inst, "is_inactive") and inst.is_inactive():
                            continue
                        inst.refresh_root_library()
                        refreshed += 1
                    except Exception as err:
                        logger.warning("LibraryGuard：刷新媒体服务器 %s 失败：%s", name, err)
        except Exception as err:
            logger.warning("LibraryGuard：刷新媒体服务器异常：%s", err)
        return refreshed

    def _parse_ignore_sub_ids(self) -> Set[int]:
        ids: Set[int] = set()
        for token in re.split(r"[\s,;，；]+", self._ignore_sub_ids.strip()):
            if token.isdigit():
                ids.add(int(token))
        return ids

    def run_task(self, force_notify: bool = False) -> Dict[str, Any]:
        """线程安全入口，避免定时任务与手动按钮并发执行。"""
        if not self._lock.acquire(blocking=False):
            logger.warning("LibraryGuard：上一次巡检尚未结束，跳过本次触发。")
            return {}
        try:
            return self._execute(force_notify=force_notify)
        finally:
            self._lock.release()

    def _execute(self, force_notify: bool = False) -> Dict[str, Any]:
        started = time.time()
        now_ts = started
        now_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        tv_roots, all_roots, exclude_dirs = self._resolve_directories()

        if not tv_roots and not all_roots:
            err_report = {
                "timestamp": now_str,
                "mode": "DRY-RUN" if self._dry_run else "APPLY",
                "elapsed_sec": round(time.time() - started, 2),
                "error": "未找到可用的本地媒体库目录，请检查系统目录设置或在插件设置中手动指定。",
                "total_issues": 0,
            }
            self.save_data("last_report", err_report)
            return err_report

        histories = self._load_histories()
        pending_rows = self._load_pending_rows()
        subscribes = self._load_subscribes()

        dest_to_src: Dict[str, str] = {}
        dest_to_hist_ids: Dict[str, List[int]] = defaultdict(list)
        for h in histories:
            if h.get("status") and h.get("dest"):
                nd = os.path.normpath(str(h["dest"]))
                dest_to_src[nd] = str(h.get("src") or "")
                dest_to_hist_ids[nd].append(int(h["id"]))

        # ===== 第 1 层：全维度只读巡检 =====
        gaps, abnormals, duplicates, show_cnt, video_cnt = scan_tv_library(
            tv_roots=tv_roots,
            exclude_dirs=exclude_dirs,
            dest_to_src=dest_to_src,
            jump_threshold=self._ep_jump_threshold,
            abs_threshold=self._ep_abs_threshold,
        )
        ghosts = find_ghost_histories(
            histories=histories,
            library_roots=all_roots,
            exclude_dirs=exclude_dirs,
            now_ts=now_ts,
            grace_hours=self._ghost_grace_hours,
        )
        completed_subs = find_completed_subscribes(
            subscribes=subscribes,
            tv_only=self._check_tv_sub_only,
            ignore_ids=self._parse_ignore_sub_ids(),
            ignore_keywords=parse_lines(self._ignore_sub_keywords),
        )
        transfer_issues = find_transfer_issues(
            histories=histories,
            pending_rows=pending_rows,
            now_ts=now_ts,
            stale_hours=self._pending_stale_hours,
        )
        ms_issues = self._query_mediaserver_issues() if self._check_mediaserver else []

        # ===== 第 2 层：确定性安全自动清理（仅非干跑模式执行） =====
        cleaned_ghosts = 0
        cleaned_subs = 0
        cleaned_dups = 0
        cleaned_sidecars = 0
        cleanup_records: List[Dict[str, Any]] = []
        budget = self._max_clean_per_run

        if not self._dry_run:
            # 2.1 清理幽灵整理历史
            if self._auto_clean_ghost_history and ghosts and budget > 0:
                th_oper = TransferHistoryOper()
                remaining_ghosts: List[GhostHistoryItem] = []
                for g in ghosts:
                    if budget <= 0:
                        remaining_ghosts.append(g)
                        continue
                    try:
                        th_oper.delete(g.history_id)
                        cleaned_ghosts += 1
                        budget -= 1
                        cleanup_records.append({
                            "time": now_str,
                            "category": "幽灵历史",
                            "target": f"#{g.history_id} {g.title} {g.seasons}{g.episodes}",
                            "detail": g.dest,
                        })
                    except Exception as err:
                        logger.warning("LibraryGuard：删除幽灵历史 #%s 失败：%s", g.history_id, err)
                        remaining_ghosts.append(g)
                ghosts = remaining_ghosts

            # 2.2 清理已齐集且未开洗版的订阅
            if self._auto_clean_completed_sub and completed_subs and budget > 0:
                sub_oper = SubscribeOper()
                remaining_subs: List[CompletedSubscribeItem] = []
                for s in completed_subs:
                    if budget <= 0:
                        remaining_subs.append(s)
                        continue
                    try:
                        sub_oper.delete(s.sub_id)
                        cleaned_subs += 1
                        budget -= 1
                        s_label = f" S{int(s.season):02d}" if s.season is not None else ""
                        cleanup_records.append({
                            "time": now_str,
                            "category": "完结订阅",
                            "target": f"#{s.sub_id} {s.name}{s_label}",
                            "detail": f"总 {s.total_episode} 集，缺 0 集（未开洗版）",
                        })
                    except Exception as err:
                        logger.warning("LibraryGuard：删除完结订阅 #%s 失败：%s", s.sub_id, err)
                        remaining_subs.append(s)
                completed_subs = remaining_subs

            # 2.3 清理媒体库内同季同集低质重复硬链接（绝不触碰源目录）
            if self._auto_clean_dup_episodes and duplicates and budget > 0:
                th_oper = TransferHistoryOper()
                remaining_dups: List[DuplicateEpisodeGroup] = []
                for grp in duplicates:
                    if grp.action != "CLEANABLE" or budget <= 0:
                        remaining_dups.append(grp)
                        continue
                    leftover_victims: List[DuplicateFileItem] = []
                    for v in grp.victims:
                        if budget <= 0:
                            leftover_victims.append(v)
                            continue
                        ok, reason, sc_cnt = remove_library_video_and_sidecars(
                            victim_path=v.path,
                            keep_path=grp.keep.path,
                            library_roots=all_roots,
                            exclude_dirs=exclude_dirs,
                        )
                        if ok:
                            cleaned_dups += 1
                            cleaned_sidecars += sc_cnt
                            budget -= 1
                            for hid in dest_to_hist_ids.get(v.path, []):
                                try:
                                    th_oper.delete(hid)
                                except Exception:
                                    pass
                            cleanup_records.append({
                                "time": now_str,
                                "category": "媒体库重复硬链",
                                "target": f"{grp.show} / {grp.season} {grp.ep_key}",
                                "detail": f"删除 {v.filename}（{fmt_size(v.size)}），保留 {grp.keep.filename}",
                            })
                        else:
                            logger.warning("LibraryGuard：跳过重复文件 %s：%s", v.path, reason)
                            leftover_victims.append(v)
                    if leftover_victims:
                        grp.victims = leftover_victims
                        remaining_dups.append(grp)
                duplicates = remaining_dups

            if cleaned_dups > 0 and self._refresh_mediaserver:
                self._refresh_all_mediaservers()

        # 更新累计统计与清理历史
        stats = dict(self.get_data("stats") or {})
        stats["total_runs"] = int(stats.get("total_runs", 0)) + 1
        stats["total_ghosts_cleaned"] = int(stats.get("total_ghosts_cleaned", 0)) + cleaned_ghosts
        stats["total_subs_cleaned"] = int(stats.get("total_subs_cleaned", 0)) + cleaned_subs
        stats["total_dups_cleaned"] = int(stats.get("total_dups_cleaned", 0)) + cleaned_dups
        self.save_data("stats", stats)

        if cleanup_records:
            old_hist = list(self.get_data("cleanup_history") or [])
            merged = (cleanup_records + old_hist)[:MAX_CLEANUP_HISTORY]
            self.save_data("cleanup_history", merged)

        total_issues = (
            len(gaps)
            + len(abnormals)
            + len(duplicates)
            + len(transfer_issues)
            + len(ghosts)
            + len(completed_subs)
            + len(ms_issues)
        )

        report: Dict[str, Any] = {
            "timestamp": now_str,
            "mode": "DRY-RUN" if self._dry_run else "APPLY",
            "elapsed_sec": round(time.time() - started, 2),
            "tv_roots": tv_roots,
            "all_roots": all_roots,
            "show_count": show_cnt,
            "video_count": video_cnt,
            "total_issues": total_issues,
            "cleaned_summary": {
                "ghost_histories": cleaned_ghosts,
                "completed_subscribes": cleaned_subs,
                "duplicate_files": cleaned_dups,
                "sidecars": cleaned_sidecars,
            },
            "episode_gaps": [asdict(x) for x in gaps[:MAX_DETAIL_ROWS]],
            "episode_gaps_total": len(gaps),
            "abnormal_episodes": [asdict(x) for x in abnormals[:MAX_DETAIL_ROWS]],
            "abnormal_episodes_total": len(abnormals),
            "duplicate_episodes": [asdict(x) for x in duplicates[:MAX_DETAIL_ROWS]],
            "duplicate_episodes_total": len(duplicates),
            "transfer_issues": [asdict(x) for x in transfer_issues[:MAX_DETAIL_ROWS]],
            "transfer_issues_total": len(transfer_issues),
            "ghost_histories": [asdict(x) for x in ghosts[:MAX_DETAIL_ROWS]],
            "ghost_histories_total": len(ghosts),
            "completed_subscribes": [asdict(x) for x in completed_subs[:MAX_DETAIL_ROWS]],
            "completed_subscribes_total": len(completed_subs),
            "mediaserver_issues": [asdict(x) for x in ms_issues[:MAX_DETAIL_ROWS]],
            "mediaserver_issues_total": len(ms_issues),
        }
        self.save_data("last_report", report)

        # 通知推送（指纹去重）
        self._maybe_notify(report, force_notify=force_notify)
        logger.info(
            "LibraryGuard：巡检完成（mode=%s, shows=%d, videos=%d, issues=%d, cleaned=%s, elapsed=%.2fs）",
            report["mode"],
            show_cnt,
            video_cnt,
            total_issues,
            report["cleaned_summary"],
            report["elapsed_sec"],
        )
        return report

    def _maybe_notify(self, report: Dict[str, Any], force_notify: bool = False) -> None:
        if not self._notify:
            return
        total_issues = int(report.get("total_issues", 0))
        cleaned = report.get("cleaned_summary") or {}
        cleaned_total = (
            int(cleaned.get("ghost_histories", 0))
            + int(cleaned.get("completed_subscribes", 0))
            + int(cleaned.get("duplicate_files", 0))
        )
        if total_issues == 0 and cleaned_total == 0 and not self._notify_empty and not force_notify:
            return

        fp = compute_report_fingerprint(report)
        last_fp = str(self.get_data("last_notify_fp") or "")
        if not force_notify and cleaned_total == 0 and fp == last_fp:
            logger.info("LibraryGuard：巡检异常与上次一致，跳过重复通知。")
            return
        self.save_data("last_notify_fp", fp)

        mode_label = "干跑预览" if report.get("mode") == "DRY-RUN" else "自动清理"
        lines: List[str] = [
            f"模式：{mode_label} | 剧集：{report.get('show_count', 0)} 部（{report.get('video_count', 0)} 集）",
        ]
        if cleaned_total > 0:
            lines.append(
                f"已自动清理：幽灵历史 {cleaned.get('ghost_histories', 0)} · "
                f"完结订阅 {cleaned.get('completed_subscribes', 0)} · "
                f"重复硬链 {cleaned.get('duplicate_files', 0)}"
            )
        if total_issues == 0:
            lines.append("巡检结果：全部健康，无待处理异常。")
        else:
            lines.append(f"待关注异常汇总（共 {total_issues} 项）：")
            if report.get("episode_gaps_total"):
                sample = "；".join(
                    f"{g['show']} {g['season']} 缺 {g['missing_text']}"
                    for g in report["episode_gaps"][:4]
                )
                lines.append(f"- 剧集缺集 ({report['episode_gaps_total']})：{sample}")
            if report.get("abnormal_episodes_total"):
                sample = "；".join(
                    f"{a['show']} {a['filename']} ({a['reason']})"
                    for a in report["abnormal_episodes"][:3]
                )
                lines.append(f"- 异常集/疑似衍生 ({report['abnormal_episodes_total']})：{sample}")
            if report.get("duplicate_episodes_total"):
                sample = "；".join(
                    f"{d['show']} {d['ep_key']} ({len(d['victims']) + 1}份)"
                    for d in report["duplicate_episodes"][:4]
                )
                lines.append(f"- 同集多文件 ({report['duplicate_episodes_total']})：{sample}")
            if report.get("transfer_issues_total"):
                lines.append(f"- 整理失败/队列滞留：{report['transfer_issues_total']} 项")
            if report.get("ghost_histories_total"):
                lines.append(f"- 幽灵整理历史：{report['ghost_histories_total']} 条")
            if report.get("completed_subscribes_total"):
                lines.append(f"- 已齐集空跑订阅：{report['completed_subscribes_total']} 条")
            if report.get("mediaserver_issues_total"):
                sample = "；".join(
                    f"{m['title']}({m['kind']})"
                    for m in report["mediaserver_issues"][:4]
                )
                lines.append(f"- 媒体服务器异常 ({report['mediaserver_issues_total']})：{sample}")

        self.post_message(
            mtype=NotificationType.Plugin,
            title=f"媒体库巡检卫士（{mode_label}）",
            text="\n".join(lines),
        )

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        form = [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": (
                                                "第 1 层为全维度只读巡检（剧集缺集、异常大集号/衍生混入、同集多文件、整理失败与队列滞留、幽灵历史、已齐集订阅、Emby/Jellyfin 重复条目）；"
                                                "第 2 层仅在关闭「干跑模式」后按开关执行确定性安全清理，绝不触碰下载源目录与做种任务。"
                                            ),
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "enabled", "label": "启用定时巡检"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "dry_run", "label": "干跑模式（仅巡检不清理）"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "onlyonce", "label": "保存后立即运行一次"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VCronField", "props": {"model": "cron", "label": "巡检周期（Cron）", "placeholder": "0 5 * * 0"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "推送巡检通知（指纹去重）"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "notify_empty", "label": "无异常时也推送健康报告"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "auto_clean_ghost_history", "label": "自动清理幽灵整理历史"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "auto_clean_completed_sub", "label": "自动清理已齐集空跑订阅"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "auto_clean_dup_episodes", "label": "自动清理媒体库同集低质重复硬链"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "check_mediaserver", "label": "巡检 Emby/Jellyfin 剧集"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "refresh_mediaserver", "label": "清理重复硬链后自动刷新媒体库"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 4}, "content": [{"component": "VSwitch", "props": {"model": "check_tv_sub_only", "label": "完结订阅清理仅限剧集"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{
                                    "component": "VTextarea",
                                    "props": {
                                        "model": "tv_library_dirs",
                                        "label": "剧集媒体库目录（留空自动读取系统配置）",
                                        "rows": 3,
                                        "placeholder": "每行一个路径，留空自动从系统目录设置读取",
                                    },
                                }],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{
                                    "component": "VTextarea",
                                    "props": {
                                        "model": "all_library_dirs",
                                        "label": "全量媒体库目录（幽灵历史校验用，留空自动读取）",
                                        "rows": 3,
                                        "placeholder": "每行一个路径，留空自动读取全部本地媒体库目录",
                                    },
                                }],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [{
                                    "component": "VTextarea",
                                    "props": {
                                        "model": "exclude_dirs",
                                        "label": "排除保护目录（如原盘/收藏目录）",
                                        "rows": 3,
                                        "placeholder": "每行一个目录，命中目录永不参与自动清理",
                                    },
                                }],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "sm": 6}, "content": [{"component": "VTextField", "props": {"model": "ignore_sub_ids", "label": "忽略清理的订阅 ID", "placeholder": "多个用逗号分隔，如 12, 34"}}]},
                            {"component": "VCol", "props": {"cols": 12, "sm": 6}, "content": [{"component": "VTextField", "props": {"model": "ignore_sub_keywords", "label": "忽略清理的订阅关键词（每行一个）", "placeholder": "标题包含关键词时跳过自动清理"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 6, "sm": 3}, "content": [{"component": "VTextField", "props": {"model": "ep_jump_threshold", "label": "集号跳变告警阈值", "type": "number"}}]},
                            {"component": "VCol", "props": {"cols": 6, "sm": 3}, "content": [{"component": "VTextField", "props": {"model": "pending_stale_hours", "label": "队列滞留告警（小时）", "type": "number"}}]},
                            {"component": "VCol", "props": {"cols": 6, "sm": 3}, "content": [{"component": "VTextField", "props": {"model": "ghost_grace_hours", "label": "幽灵历史缓冲（小时）", "type": "number"}}]},
                            {"component": "VCol", "props": {"cols": 6, "sm": 3}, "content": [{"component": "VTextField", "props": {"model": "max_clean_per_run", "label": "单次自动清理上限", "type": "number"}}]},
                        ],
                    },
                ],
            }
        ]
        defaults: Dict[str, Any] = {
            "enabled": False,
            "dry_run": True,
            "onlyonce": False,
            "notify": True,
            "notify_empty": False,
            "cron": "0 5 * * 0",
            "tv_library_dirs": "",
            "all_library_dirs": "",
            "exclude_dirs": "",
            "check_mediaserver": True,
            "check_tv_sub_only": True,
            "ignore_sub_ids": "",
            "ignore_sub_keywords": "",
            "auto_clean_ghost_history": True,
            "auto_clean_completed_sub": True,
            "auto_clean_dup_episodes": False,
            "refresh_mediaserver": True,
            "ep_jump_threshold": 30,
            "ep_abs_threshold": 200,
            "pending_stale_hours": 24,
            "ghost_grace_hours": 2,
            "max_clean_per_run": 50,
        }
        return form, defaults

    def get_page(self) -> List[dict]:
        report = self.get_data("last_report") or {}
        stats = self.get_data("stats") or {}
        cleanup_history = self.get_data("cleanup_history") or []
        notice = self._get_active_notice()

        mode_raw = str(report.get("mode") or ("DRY-RUN" if self._dry_run else "APPLY"))
        mode_label = "干跑预览" if mode_raw == "DRY-RUN" else "自动清理"
        mode_color = "warning" if mode_raw == "DRY-RUN" else "primary"

        gaps_cnt = int(report.get("episode_gaps_total", 0))
        abn_cnt = int(report.get("abnormal_episodes_total", 0))
        dup_cnt = int(report.get("duplicate_episodes_total", 0))
        tr_cnt = int(report.get("transfer_issues_total", 0))
        ghost_cnt = int(report.get("ghost_histories_total", 0))
        sub_cnt = int(report.get("completed_subscribes_total", 0))
        ms_cnt = int(report.get("mediaserver_issues_total", 0))

        tv_issues_total = gaps_cnt + abn_cnt + dup_cnt
        total_cleaned = (
            int(stats.get("total_ghosts_cleaned", 0))
            + int(stats.get("total_subs_cleaned", 0))
            + int(stats.get("total_dups_cleaned", 0))
        )

        def kpi_card(title: str, value: str, sub: str, color: str) -> dict:
            return {
                "component": "VCol",
                "props": {"cols": 12, "sm": 6, "md": 3},
                "content": [{
                    "component": "VCard",
                    "props": {"variant": "tonal", "color": color, "rounded": "lg", "class": "h-100"},
                    "content": [{
                        "component": "VCardText",
                        "props": {"class": "pa-4"},
                        "content": [
                            {"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": title},
                            {"component": "div", "props": {"class": "text-h5 font-weight-bold my-1", "style": "font-variant-numeric: tabular-nums;"}, "text": value},
                            {"component": "div", "props": {"class": "text-caption text-medium-emphasis text-truncate"}, "text": sub},
                        ],
                    }],
                }],
            }

        def th(text: str, width: Optional[str] = None) -> dict:
            style = "white-space: nowrap;"
            if width:
                style += f" width: {width}; min-width: {width};"
            return {"component": "th", "props": {"class": "text-caption font-weight-medium text-no-wrap", "style": style}, "text": text}

        def section_card(title: str, badge: str, badge_color: str, headers: List[dict], rows: List[dict]) -> dict:
            return {
                "component": "VRow",
                "props": {"class": "mt-2"},
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{
                        "component": "VCard",
                        "props": {"variant": "outlined", "rounded": "lg"},
                        "content": [
                            {
                                "component": "VCardTitle",
                                "props": {"class": "d-flex align-center justify-space-between text-subtitle-1 py-3 px-4"},
                                "content": [
                                    {"component": "span", "text": title},
                                    {"component": "VChip", "props": {"size": "x-small", "color": badge_color, "variant": "tonal"}, "text": badge},
                                ],
                            },
                            {"component": "VDivider"},
                            {
                                "component": "VTable",
                                "props": {"density": "compact", "fixed-header": True, "height": "320px" if len(rows) > 8 else None},
                                "content": [
                                    {"component": "thead", "content": [{"component": "tr", "content": headers}]},
                                    {"component": "tbody", "content": rows},
                                ],
                            },
                        ],
                    }],
                }],
            }

        status_text = (
            f"最近巡检：{report.get('timestamp')}  ·  耗时 {report.get('elapsed_sec', 0)}s  ·  "
            f"已检查 {report.get('show_count', 0)} 部剧集 / {report.get('video_count', 0)} 个视频"
            if report.get("timestamp")
            else "尚未执行巡检。点击右侧「立即巡检」即可按系统目录配置开始扫描。"
        )
        elements: List[dict] = [
            {
                "component": "VRow",
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{
                        "component": "VCard",
                        "props": {"variant": "tonal", "color": "error" if report.get("error") else "surface-variant", "rounded": "lg"},
                        "content": [{
                            "component": "VCardText",
                            "props": {"class": "d-flex flex-wrap align-center justify-space-between ga-3 py-3 px-4"},
                            "content": [
                                {
                                    "component": "div",
                                    "props": {"class": "d-flex flex-wrap align-center ga-2"},
                                    "content": [
                                        {"component": "VChip", "props": {"size": "x-small", "color": mode_color, "variant": "flat", "class": "text-no-wrap"}, "text": mode_label},
                                        {"component": "span", "props": {"class": "text-body-2 text-medium-emphasis"}, "text": status_text + (f"  ·  异常：{report['error']}" if report.get("error") else "")},
                                    ],
                                },
                                {
                                    "component": "VBtn",
                                    "props": {"size": "small", "color": "primary", "variant": "tonal", "prepend-icon": "mdi-shield-search", "class": "text-no-wrap"},
                                    "text": "立即巡检",
                                    "events": {"click": {"api": "plugin/LibraryGuard/rescan", "method": "get", "params": {}}},
                                },
                            ],
                        }],
                    }],
                }],
            }
        ]

        if notice:
            elements.append({
                "component": "VRow",
                "props": {"class": "mt-1"},
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{"component": "VAlert", "props": {"type": notice.get("type", "info"), "variant": "tonal", "density": "compact", "rounded": "lg", "text": str(notice.get("text") or "")}}],
                }],
            })

        elements.append({
            "component": "VRow",
            "props": {"class": "mt-1"},
            "content": [
                kpi_card("剧集完整性异常", str(tv_issues_total), f"缺集 {gaps_cnt} · 异常集 {abn_cnt} · 同集多份 {dup_cnt}", "error" if tv_issues_total else "success"),
                kpi_card("整理与队列异常", str(tr_cnt), f"失败历史与滞留队列（>{self._pending_stale_hours:g}h）", "warning" if tr_cnt else "success"),
                kpi_card("媒体服务器异常", str(ms_cnt), "无 TMDB 匹配或重复 TMDB 双海报", "warning" if ms_cnt else "success"),
                kpi_card("累计安全清理", str(total_cleaned), f"幽灵 {stats.get('total_ghosts_cleaned', 0)} · 订阅 {stats.get('total_subs_cleaned', 0)} · 重复 {stats.get('total_dups_cleaned', 0)}", "primary"),
            ],
        })

        # 全部健康空状态
        if report.get("timestamp") and int(report.get("total_issues", 0)) == 0:
            elements.append({
                "component": "VRow",
                "props": {"class": "mt-2"},
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{
                        "component": "VAlert",
                        "props": {
                            "type": "success",
                            "variant": "tonal",
                            "rounded": "lg",
                            "text": "媒体库状态健康：无缺集断号、无异常集数或同集冲突、无失败/滞留整理任务、无幽灵历史或媒体服务器异常。",
                        },
                    }],
                }],
            })

        # 1. 剧集缺集断号
        if report.get("episode_gaps"):
            rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": g["show"]},
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": g["season"]},
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": f"{g['present_count']} / {g['max_ep']}"},
                        {"component": "td", "props": {"class": "text-body-2 text-error"}, "text": g["missing_text"]},
                    ],
                }
                for g in report["episode_gaps"]
            ]
            elements.append(section_card("剧集缺集断号", f"{gaps_cnt} 季", "error", [th("剧集"), th("季", "96px"), th("已有 / 最大", "110px"), th("缺失集号")], rows))

        # 2. 异常集数 / 疑似衍生混入
        if report.get("abnormal_episodes"):
            rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": f"{a['show']} / {a['season']}"},
                        {"component": "td", "props": {"class": "text-body-2"}, "text": a["filename"]},
                        {"component": "td", "props": {"class": "text-body-2 text-warning"}, "text": a["reason"]},
                    ],
                }
                for a in report["abnormal_episodes"]
            ]
            elements.append(section_card("异常集数与疑似衍生混入", f"{abn_cnt} 项", "warning", [th("剧集 / 季"), th("文件名"), th("原因")], rows))

        # 3. 同集多文件
        if report.get("duplicate_episodes"):
            rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": f"{d['show']} / {d['season']} {d['ep_key']}"},
                        {"component": "td", "props": {"class": "text-body-2 text-success"}, "text": f"{d['keep']['filename']} ({fmt_size(d['keep']['size'])})"},
                        {"component": "td", "props": {"class": "text-body-2 text-medium-emphasis"}, "text": "；".join(f"{v['filename']} ({fmt_size(v['size'])})" for v in d["victims"])},
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": "可清理" if d["action"] == "CLEANABLE" else (d.get("reason") or d["action"])},
                    ],
                }
                for d in report["duplicate_episodes"]
            ]
            elements.append(section_card("同集多文件冲突", f"{dup_cnt} 组", "warning", [th("剧集 / 集号"), th("建议保留"), th("重复副本"), th("策略", "120px")], rows))

        # 4. 整理失败与队列滞留
        if report.get("transfer_issues"):
            rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": "失败历史" if t["kind"] == "failed_history" else "滞留队列"},
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": f"#{t['record_id']} {t['title']}"},
                        {"component": "td", "props": {"class": "text-body-2 text-error"}, "text": t["error"]},
                        {"component": "td", "props": {"class": "text-caption text-no-wrap"}, "text": t["updated_at"]},
                    ],
                }
                for t in report["transfer_issues"]
            ]
            elements.append(section_card("整理失败与滞留队列", f"{tr_cnt} 项", "error", [th("类型", "96px"), th("条目"), th("原因"), th("时间", "150px")], rows))

        # 5. 待清理幽灵历史与完结订阅（干跑或未开启自动清理时展示）
        if report.get("ghost_histories") or report.get("completed_subscribes"):
            rows = []
            for g in (report.get("ghost_histories") or [])[:30]:
                rows.append({
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": "幽灵历史"},
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": f"#{g['history_id']} {g['title']} {g['seasons']}{g['episodes']}"},
                        {"component": "td", "props": {"class": "text-caption text-medium-emphasis"}, "text": g["dest"]},
                    ],
                })
            for s in (report.get("completed_subscribes") or [])[:30]:
                s_label = f" S{int(s['season']):02d}" if s.get("season") is not None else ""
                rows.append({
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": "完结订阅"},
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": f"#{s['sub_id']} {s['name']}{s_label}"},
                        {"component": "td", "props": {"class": "text-caption text-medium-emphasis"}, "text": f"总 {s['total_episode']} 集，缺 0 集（未开洗版）"},
                    ],
                })
            elements.append(section_card("待安全清理项（幽灵历史 / 完结订阅）", f"{ghost_cnt + sub_cnt} 项", "info", [th("类别", "96px"), th("对象"), th("说明")], rows))

        # 6. 媒体服务器异常
        if report.get("mediaserver_issues"):
            rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": m["server"]},
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": "无 TMDB" if m["kind"] == "no_tmdb" else f"双海报 ({m['tmdb_id']})"},
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": m["title"]},
                        {"component": "td", "props": {"class": "text-caption text-medium-emphasis"}, "text": " | ".join(m.get("paths") or [])},
                    ],
                }
                for m in report["mediaserver_issues"]
            ]
            elements.append(section_card("媒体服务器异常", f"{ms_cnt} 项", "warning", [th("服务器", "96px"), th("类型", "120px"), th("剧集"), th("路径")], rows))

        # 7. 最近安全清理记录
        if cleanup_history:
            rows = [
                {
                    "component": "tr",
                    "content": [
                        {"component": "td", "props": {"class": "text-caption text-no-wrap"}, "text": c.get("time", "")},
                        {"component": "td", "props": {"class": "text-body-2 text-no-wrap"}, "text": c.get("category", "")},
                        {"component": "td", "props": {"class": "text-body-2 font-weight-medium"}, "text": c.get("target", "")},
                        {"component": "td", "props": {"class": "text-caption text-medium-emphasis"}, "text": c.get("detail", "")},
                    ],
                }
                for c in cleanup_history[:30]
            ]
            elements.append(section_card("最近安全清理记录", f"{len(cleanup_history)} 条", "primary", [th("时间", "150px"), th("类别", "110px"), th("对象"), th("详情")], rows))

        # 底部留白避让悬浮设置按钮
        elements.append({"component": "div", "props": {"style": "height: 64px;"}})
        return elements
