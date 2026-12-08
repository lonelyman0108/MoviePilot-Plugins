"""MoviePilot V3 插件：基于 inode 的洗版自动清理与全量辅种同步清理。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import shutil
import threading
import time
import urllib.parse
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from app.db.oper.transferhistory import TransferHistoryOper
from app.plugins import _PluginBase
from app.schemas.types import EventType, NotificationType
from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.services import DownloaderHelper

VIDEO_EXTS: Set[str] = {
    ".mkv", ".mp4", ".ts", ".m2ts", ".avi", ".mov",
    ".wmv", ".flv", ".rmvb", ".m4v", ".webm", ".iso",
}
SOURCE_SIDECAR_EXTS: Set[str] = {
    ".nfo", ".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt",
    ".sup", ".jpg", ".jpeg", ".png", ".xml", ".md5", ".txt",
}
LIBRARY_SIDECAR_EXTS: Set[str] = {
    ".nfo", ".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt", ".sup",
}
SKIP_DIR_NAMES: Set[str] = {"@eaDir", "#recycle", ".DS_Store"}
DISC_DIR_NAMES: Set[str] = {"BDMV", "VIDEO_TS", "CERTIFICATE"}
CATEGORY_BUCKET_DIRS: Set[str] = {
    "CN", "JP", "KR", "HK", "TW", "US", "UK", "EU", "US-EU", "ASIA",
    "ANIME", "DOC", "DOCUMENTARY", "VARIETY", "TV", "MOVIE",
    "华语", "日剧", "韩剧", "欧美", "国产剧", "国漫", "日漫", "外语",
    "华语电影", "外语电影", "动画电影", "纪录片", "综艺",
}
EXTRA_DIR_NAMES: Set[str] = {
    "sp", "sps", "bonus", "extra", "extras", "oped", "opeds",
    "sample", "samples", "trailer", "trailers", "featurettes",
    "menu", "menus", "pv", "cm", "cms", "specials", "making",
    "preview", "previews", "iv", "cd", "cds", "scan", "scans",
}
EXTRA_VIDEO_RE = re.compile(
    r"(?:^|[\s._\-\[\(])("
    r"sample|trailer|teaser|preview|making|bonus|"
    r"ncop[\w]*|nced[\w]*|menu\d*|pv\d*|cm\d*|iv|sp\d*|s\d{1,2}b\d{1,2}|"
    r"预告|花絮|特典|特辑"
    r")(?:$|[\s._\-\]\)])",
    re.IGNORECASE,
)
MAX_ORPHAN_GROUPS = 50
DELETE_ARM_TTL_SEC = 60.0
NOTICE_TTL_SEC = 300.0
SYNC_DEL_EVENTS: Set[str] = {"library.deleted", "itemdeleted", "library_deleted"}


def is_truthy_flag(value: Any) -> bool:
    """严格解析布尔值与字符串布尔标志，避免 `"False"` 误判为真。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return False

PART_RE = re.compile(
    r"-(part\d+|part[a-z]|cd\d+|disc\d+|disk\d+|dvd\d+)(?=\s+-|\.)",
    re.IGNORECASE,
)
VARIANT_RE = re.compile(
    r"(?:^|[\s._\-\[\(])("
    r"番外|特辑|花絮|彩蛋|预告|先导|加长版|导演剪辑版|未删减|纯享|"
    r"cut|extended|directors?\.?cut|uncut|unrated|repack|imax|"
    r"special|making|extra|sp\d*|oad|ova|ncop|nced"
    r")(?:$|[\s._\-\]\)])",
    re.IGNORECASE,
)
IGNORED_VARIANTS: Set[str] = {"repack", "imax"}
MAX_HISTORY_RECORDS = 100

ACTION_META: Dict[str, Tuple[str, str]] = {
    "READY": ("待清理", "error"),
    "WAIT_GRACE": ("缓冲中", "warning"),
    "WAIT_HR": ("H&R 保护", "info"),
    "SKIP_PACK": ("合集跳过", "secondary"),
    "SKIP_DISC": ("原盘跳过", "secondary"),
    "SKIP_PROTECTED": ("受保护目录", "secondary"),
    "SKIP_IN_LIBRARY": ("库中仍有引用", "success"),
}


def parse_lines(raw: Optional[str]) -> List[str]:
    """按行解析配置文本，去除空白与尾部斜杠。"""
    if not raw:
        return []
    items: List[str] = []
    for line in str(raw).splitlines():
        val = line.strip()
        if not val or val.startswith("#"):
            continue
        norm = os.path.normpath(val)
        if norm not in items:
            items.append(norm)
    return items


def parse_path_mappings(raw: Optional[str]) -> List[Tuple[str, str]]:
    """解析 `下载器路径:容器路径` 映射列表（按前缀长度降序匹配）。"""
    if not raw:
        return []
    pairs: List[Tuple[str, str]] = []
    for line in str(raw).splitlines():
        val = line.strip()
        if not val or val.startswith("#") or ":" not in val:
            continue
        left, right = val.split(":", 1)
        left_n = os.path.normpath(left.strip())
        right_n = os.path.normpath(right.strip())
        if left_n and right_n:
            pairs.append((left_n, right_n))
    pairs.sort(key=lambda item: len(item[0]), reverse=True)
    return pairs


def apply_path_mapping(path: str, mappings: List[Tuple[str, str]]) -> str:
    """将下载器侧路径映射为 MoviePilot 容器内路径。"""
    if not path:
        return ""
    norm = os.path.normpath(path)
    for src_prefix, dst_prefix in mappings:
        if norm == src_prefix:
            return dst_prefix
        if norm.startswith(src_prefix + "/"):
            return os.path.normpath(dst_prefix + norm[len(src_prefix):])
    return norm


def is_under(path: str, parent: str) -> bool:
    """判断 `path` 是否等于或位于 `parent` 目录之下。"""
    p = os.path.normpath(path)
    r = os.path.normpath(parent)
    if r == "/":
        return p.startswith("/")
    return p == r or p.startswith(r + "/")


def is_safe_src_path(
    path: str,
    allowed_roots: List[str],
    exclude_roots: List[str],
) -> bool:
    """校验路径同时满足白名单且不命中黑名单（含 realpath 防软链逃逸）。"""
    if not path or not allowed_roots:
        return False
    norm = os.path.normpath(path)
    try:
        real = os.path.realpath(norm)
    except OSError:
        real = norm
    for candidate in (norm, real):
        if any(is_under(candidate, ex) for ex in exclude_roots):
            return False
    return (
        any(is_under(norm, ar) for ar in allowed_roots)
        and any(is_under(real, ar) for ar in allowed_roots)
    )


def extract_part(filename: str) -> str:
    """提取 `-part1` / `-PartA` / `-cd1` 等分片标识。"""
    match = PART_RE.search(filename)
    return match.group(1).lower() if match else ""


def extract_variant(filename: str) -> str:
    """提取内容变体标识（番外/SP/加长版等），忽略 REPACK/IMAX。"""
    hits = sorted({m.group(1).lower() for m in VARIANT_RE.finditer(filename)})
    hits = [h for h in hits if h not in IGNORED_VARIANTS]
    return ",".join(hits)


def parse_dt_ts(value: Optional[str]) -> float:
    """解析 MoviePilot 历史记录日期字符串为 Unix 时间戳。"""
    if not value:
        return 0.0
    text = str(value).strip()[:19]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(text, fmt).timestamp()
        except ValueError:
            continue
    return 0.0


def to_timestamp(value: Any) -> float:
    """兼容 Unix 整数时间戳与 datetime 对象。"""
    if not value:
        return 0.0
    if isinstance(value, (int, float)):
        return float(value) if value > 0 else 0.0
    if isinstance(value, dt.datetime):
        try:
            return value.timestamp()
        except OSError:
            return 0.0
    return 0.0


def fmt_size(num: float) -> str:
    """格式化字节数为易读单位。"""
    val = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(val) < 1024.0:
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{val:.2f} PB"


def contains_disc_structure(path: str) -> bool:
    """检测文件是否属于 BDMV / VIDEO_TS 原盘目录结构。"""
    parts = Path(path).parts
    if any(p.upper() in DISC_DIR_NAMES for p in parts):
        return True
    parent = os.path.dirname(path)
    if parent and any(os.path.isdir(os.path.join(parent, d)) for d in ("BDMV", "VIDEO_TS")):
        return True
    return False


def scan_library_inodes(library_roots: List[str]) -> Set[Tuple[int, int]]:
    """索引所有媒体库目录下活跃视频文件的 (st_dev, st_ino) 集合。"""
    inodes: Set[Tuple[int, int]] = set()
    for lib_root in library_roots:
        if not os.path.isdir(lib_root):
            continue
        for root, dirs, files in os.walk(lib_root):
            dirs[:] = [d for d in dirs if d not in SKIP_DIR_NAMES]
            for name in files:
                if name.startswith("._"):
                    continue
                if os.path.splitext(name)[1].lower() not in VIDEO_EXTS:
                    continue
                fp = os.path.join(root, name)
                try:
                    st = os.stat(fp)
                    inodes.add((st.st_dev, st.st_ino))
                except OSError:
                    continue
    return inodes


def derive_release_group_key(root_dir: str, file_path: str) -> Tuple[str, str]:
    """将源文件路径聚合为资源包键与包内相对路径（兼容按地区子目录分层）。"""
    root_name = os.path.basename(os.path.normpath(root_dir)) or root_dir
    rel = os.path.relpath(file_path, root_dir).replace("\\", "/")
    parts = [p for p in rel.split("/") if p and p != "."]
    if len(parts) <= 1:
        name = parts[0] if parts else ""
        return (f"{root_name}/{name}" if name else root_name), name
    first = parts[0]
    if (first.upper() in CATEGORY_BUCKET_DIRS or first in CATEGORY_BUCKET_DIRS) and len(parts) >= 3:
        return f"{root_name}/{first}/{parts[1]}", "/".join(parts[2:])
    return f"{root_name}/{first}", "/".join(parts[1:])


def is_extra_video(rel_in_pkg: str, filename: str) -> bool:
    """判断视频文件是否属于花絮、特典、样片或无字 OP/ED 等附属内容。"""
    parts = [p.lower() for p in rel_in_pkg.replace("\\", "/").split("/")[:-1] if p]
    if any(p in EXTRA_DIR_NAMES for p in parts):
        return True
    stem = os.path.splitext(filename)[0]
    return bool(EXTRA_VIDEO_RE.search(stem))


def split_group_display(group_key: str) -> Tuple[str, str]:
    """将资源包键拆分为 `(目录名, 所属路径前缀)` 以便界面两行清晰展示。"""
    parts = [p for p in str(group_key or "").replace("\\", "/").split("/") if p]
    if not parts:
        return "", ""
    if len(parts) == 1:
        return parts[0], ""
    return parts[-1], " / ".join(parts[:-1])


def resolve_group_path(
    group_key: str,
    allowed_src_dirs: List[str],
    exclude_dirs: List[str],
) -> Optional[str]:
    """根据 `group_key` 严格解析对应的源目录/文件绝对路径，防止路径穿越与误删根目录。"""
    if not group_key or not allowed_src_dirs:
        return None
    parts = [p for p in str(group_key).replace("\\", "/").split("/") if p]
    if len(parts) < 2 or any(p in (".", "..") for p in parts):
        return None
    root_label = parts[0]
    rel_sub = os.path.join(*parts[1:])
    allowed_norm = {os.path.normpath(r) for r in allowed_src_dirs}
    for src_root in allowed_src_dirs:
        if os.path.basename(os.path.normpath(src_root)) != root_label:
            continue
        candidate = os.path.normpath(os.path.join(src_root, rel_sub))
        if candidate in allowed_norm:
            continue
        if not os.path.exists(candidate):
            continue
        if is_safe_src_path(candidate, allowed_src_dirs, exclude_dirs):
            return candidate
    return None


def safe_delete_orphan_package(
    pkg_path: str,
    allowed_src_dirs: List[str],
    exclude_dirs: List[str],
    seeded_inodes: Set[Tuple[int, int]],
    lib_video_inodes: Set[Tuple[int, int]],
    allow_disc: bool = False,
) -> Tuple[int, int]:
    """实时复核后整包删除未做种且无视频入库的资源目录/文件，返回 `(删除文件数, 释放字节数)`。

    注意：若包内包含已硬链至媒体库的字幕/附属文件（`st_nlink >= 2`），删除源目录入口不会影响媒体库副本。
    """
    norm = os.path.normpath(pkg_path)
    allowed_norm = {os.path.normpath(r) for r in allowed_src_dirs}
    if norm in allowed_norm or not is_safe_src_path(norm, allowed_src_dirs, exclude_dirs):
        raise ValueError("目标路径不在允许清理的源目录白名单内或属于根目录")
    if not os.path.exists(norm):
        raise FileNotFoundError("目标路径不存在或已被删除")

    if not allow_disc:
        if os.path.isdir(norm) and any(os.path.isdir(os.path.join(norm, d)) for d in ("BDMV", "VIDEO_TS")):
            raise ValueError("检测到原盘目录结构（BDMV/VIDEO_TS），已阻止删除")
        if os.path.isfile(norm) and contains_disc_structure(norm):
            raise ValueError("检测到原盘目录结构（BDMV/VIDEO_TS），已阻止删除")

    total_files = 0
    total_bytes = 0
    if os.path.isfile(norm) or os.path.islink(norm):
        st = os.stat(norm)
        ik = (st.st_dev, st.st_ino)
        if ik in seeded_inodes:
            raise ValueError("文件仍在下载器做种中，已阻止删除")
        if os.path.splitext(norm)[1].lower() in VIDEO_EXTS and ik in lib_video_inodes:
            raise ValueError("视频文件仍在媒体库引用中，已阻止删除")
        total_files = 1
        total_bytes = st.st_size
        os.remove(norm)
        return total_files, total_bytes

    seen_inodes: Set[Tuple[int, int]] = set()
    for root, dirs, files in os.walk(norm):
        if not allow_disc and any(d.upper() in DISC_DIR_NAMES for d in dirs):
            raise ValueError("目录内包含原盘结构（BDMV/VIDEO_TS），已阻止删除")
        dirs[:] = [d for d in dirs if d not in SKIP_DIR_NAMES]
        for name in files:
            fp = os.path.join(root, name)
            try:
                st = os.lstat(fp)
            except OSError:
                continue
            if os.path.islink(fp):
                continue
            ik = (st.st_dev, st.st_ino)
            if ik in seeded_inodes:
                raise ValueError(f"目录内存在正在做种的文件：{name}")
            if os.path.splitext(name)[1].lower() in VIDEO_EXTS and ik in lib_video_inodes:
                raise ValueError(f"目录内存在媒体库引用的视频文件：{name}")
            total_files += 1
            if ik not in seen_inodes:
                seen_inodes.add(ik)
                total_bytes += st.st_size

    shutil.rmtree(norm)
    return total_files, total_bytes


def scan_orphan_source_files(
    allowed_src_dirs: List[str],
    exclude_dirs: List[str],
    seeded_inodes: Set[Tuple[int, int]],
    lib_inodes: Set[Tuple[int, int]],
    min_size_mb: float = 50.0,
    max_groups: int = MAX_ORPHAN_GROUPS,
) -> Dict[str, Any]:
    """按「整包」口径只读审计白名单源目录，绝不拆包将花絮/样片单列为未入库。

    分类规则（严格以整个资源包目录为单位）：
    1. 包内任一文件正在做种（seeded > 0）：视为正常做种中，整包忽略。
    2. 包内无做种、但主文件已入库（library > 0）：整包归入「未做种但已入库」，
       包内未入库的花絮/特典/样片随包保留，不计入「未做种且未入库」。
    3. 整包无做种且无主文件入库（seeded == 0 且 library == 0）：归入「未做种且未入库」，
       并进一步区分「含正片包 (main)」与「无正片残余 (extra_only)」。
    """
    min_bytes = max(0, int(float(min_size_mb) * 1024 * 1024))
    # 每个资源包的去重文件索引
    pkg_videos: Dict[str, Dict[Tuple[int, int], Tuple[int, int, str, bool, bool, bool]]] = defaultdict(dict)
    pkg_others: Dict[str, Dict[Tuple[int, int], int]] = defaultdict(dict)
    pkg_paths: Dict[str, str] = {}

    for src_root in allowed_src_dirs:
        if not os.path.isdir(src_root):
            continue
        for root, dirs, files in os.walk(src_root):
            dirs[:] = [
                d for d in dirs
                if d not in SKIP_DIR_NAMES
                and not any(is_under(os.path.join(root, d), ex) for ex in exclude_dirs)
            ]
            for name in files:
                if name.startswith("._") or name in SKIP_DIR_NAMES:
                    continue
                fp = os.path.join(root, name)
                if not is_safe_src_path(fp, allowed_src_dirs, exclude_dirs):
                    continue
                try:
                    st = os.stat(fp)
                except OSError:
                    continue
                ik = (st.st_dev, st.st_ino)
                gk, rel_in_pkg = derive_release_group_key(src_root, fp)
                if gk not in pkg_paths:
                    rel_parts = [p for p in gk.split("/")[1:] if p]
                    pkg_paths[gk] = os.path.normpath(os.path.join(src_root, *rel_parts)) if rel_parts else os.path.normpath(src_root)
                ext = os.path.splitext(name)[1].lower()
                if ext in VIDEO_EXTS:
                    if ik not in pkg_videos[gk]:
                        pkg_videos[gk][ik] = (
                            st.st_size,
                            st.st_nlink,
                            name,
                            ik in seeded_inodes,
                            ik in lib_inodes,
                            is_extra_video(rel_in_pkg, name),
                        )
                else:
                    if ik not in pkg_others[gk]:
                        pkg_others[gk][ik] = st.st_size

    unlinked_rows: List[Dict[str, Any]] = []
    linked_rows: List[Dict[str, Any]] = []
    ul_files = ul_bytes = ul_disk_bytes = 0
    lk_files = lk_bytes = lk_disk_bytes = 0

    for gk, vids in pkg_videos.items():
        if not vids:
            continue
        seeded_cnt = sum(1 for v in vids.values() if v[3])
        if seeded_cnt > 0:
            # 整包仍在做种，连同内部花絮/样片一并排除
            continue

        lib_cnt = sum(1 for v in vids.values() if v[4])
        video_bytes = sum(v[0] for v in vids.values())
        other_map = pkg_others.get(gk, {})
        non_video_bytes = sum(other_map.values())
        disk_bytes = video_bytes + non_video_bytes
        if video_bytes < min_bytes and disk_bytes < min_bytes:
            continue

        max_nl = max(v[1] for v in vids.values())
        largest_name = max(vids.values(), key=lambda v: v[0])[2]

        if lib_cnt > 0:
            # 整包已入库但停止做种：保留整包统计（含同包附属视频）
            extra_unlinked = len(vids) - lib_cnt
            lk_files += len(vids)
            lk_bytes += video_bytes
            lk_disk_bytes += disk_bytes
            linked_rows.append({
                "group": gk,
                "file_count": len(vids),
                "library_file_count": lib_cnt,
                "extra_file_count": extra_unlinked,
                "total_bytes": video_bytes,
                "non_video_bytes": non_video_bytes,
                "disk_bytes": disk_bytes,
                "max_nlink": max_nl,
                "sample_file": largest_name,
            })
        else:
            # 整包既无做种也无主文件入库
            main_cnt = sum(1 for v in vids.values() if not v[5])
            extra_cnt = len(vids) - main_cnt
            pkg_kind = "main" if main_cnt > 0 else "extra_only"
            ul_files += len(vids)
            ul_bytes += video_bytes
            ul_disk_bytes += disk_bytes
            unlinked_rows.append({
                "group": gk,
                "path": pkg_paths.get(gk, ""),
                "pkg_kind": pkg_kind,
                "file_count": len(vids),
                "main_file_count": main_cnt,
                "extra_file_count": extra_cnt,
                "non_video_count": len(other_map),
                "total_bytes": video_bytes,
                "non_video_bytes": non_video_bytes,
                "disk_bytes": disk_bytes,
                "max_nlink": max_nl,
                "dir_seeded_count": 0,
                "dir_library_count": 0,
                "sample_file": largest_name,
            })

    unlinked_rows.sort(key=lambda r: (r["pkg_kind"] != "main", -r["disk_bytes"], r["group"]))
    linked_rows.sort(key=lambda r: (-r["disk_bytes"], r["group"]))
    return {
        "scope": "package",
        "min_size_mb": float(min_size_mb),
        "unlinked_file_count": ul_files,
        "unlinked_total_bytes": ul_bytes,
        "unlinked_disk_bytes": ul_disk_bytes,
        "unlinked_group_count": len(unlinked_rows),
        "unlinked_groups": unlinked_rows[:max_groups] if max_groups > 0 else unlinked_rows,
        "linked_file_count": lk_files,
        "linked_total_bytes": lk_bytes,
        "linked_disk_bytes": lk_disk_bytes,
        "linked_group_count": len(linked_rows),
        "linked_groups": linked_rows[:max_groups] if max_groups > 0 else linked_rows,
    }


def find_orphan_library_sidecars(
    old_dest: str,
    library_roots: List[str],
) -> List[str]:
    """查找旧版媒体库视频移除后遗留的同前缀 .nfo 与字幕文件。"""
    if not old_dest:
        return []
    parent = os.path.dirname(old_dest)
    if not any(is_under(parent, lr) for lr in library_roots) or not os.path.isdir(parent):
        return []
    stem = os.path.splitext(os.path.basename(old_dest))[0]
    if not stem or len(stem) < 6:
        return []
    try:
        entries = os.listdir(parent)
    except OSError:
        return []
    for entry in entries:
        e_stem, e_ext = os.path.splitext(entry)
        if e_ext.lower() in VIDEO_EXTS and e_stem == stem:
            return []
    orphans: List[str] = []
    for entry in sorted(entries):
        fp = os.path.join(parent, entry)
        if not os.path.isfile(fp):
            continue
        ext = os.path.splitext(entry)[1].lower()
        if ext not in LIBRARY_SIDECAR_EXTS:
            continue
        if entry == stem + ext or entry.startswith(stem + "."):
            orphans.append(fp)
    return orphans


def cleanup_empty_parents(start_dir: str, stop_roots: List[str]) -> List[str]:
    """向上清理空目录（止步于白名单根目录，绝不删除根目录本身）。"""
    removed: List[str] = []
    cur = os.path.normpath(start_dir)
    stops = {os.path.normpath(r) for r in stop_roots}
    while cur not in stops and any(is_under(cur, r) for r in stops):
        try:
            entries = [e for e in os.listdir(cur) if e not in SKIP_DIR_NAMES]
            if entries:
                break
            ds = os.path.join(cur, ".DS_Store")
            if os.path.isfile(ds):
                os.remove(ds)
            if os.listdir(cur):
                break
            os.rmdir(cur)
            removed.append(cur)
            cur = os.path.dirname(cur)
        except OSError:
            break
    return removed


def extract_tracker_host(url: str) -> str:
    """仅提取 Tracker 主机名，避免暴露 passkey / credential。"""
    if not url:
        return ""
    try:
        return urllib.parse.urlparse(url).netloc.lower()
    except Exception:
        return ""


@dataclass
class HistoryEntry:
    """整理历史精简记录。"""

    id: int
    src: str
    dest: str
    title: str
    media_type: str
    seasons: str
    episodes: str
    date: str
    media_source: str
    media_id: str
    ts: float = 0.0

    def __post_init__(self) -> None:
        if not self.ts:
            self.ts = parse_dt_ts(self.date)


@dataclass
class TorrentRef:
    """下载器种子及其全部文件 inode 快照。"""

    downloader: str      # MP 下载器名称
    dl_type: str         # "transmission" / "qbittorrent"
    tid: str             # TR 整数 id 字符串，或 QB infohash
    infohash: str
    name: str
    save_path: str       # 下载器原始路径
    local_save_path: str # 映射后的容器本地路径
    tracker_hosts: List[str]
    added_ts: float
    done_ts: float
    file_inodes: Set[Tuple[int, int]] = field(default_factory=set)
    inode_paths: Dict[Tuple[int, int], List[str]] = field(default_factory=dict)
    file_paths: Set[str] = field(default_factory=set)
    file_count: int = 0


@dataclass
class WashCandidate:
    """待评估/待清理的旧版文件候选项。"""

    history_id: int
    title: str
    media_type: str
    media_key: str
    seasons: str
    episodes: str
    old_src: str
    old_dest: str
    old_date: str
    old_size: int
    old_nlink: int
    new_history_id: int
    new_dest: str
    new_date: str
    action: str
    reason: str
    orphan_sidecars: List[str] = field(default_factory=list)
    torrents: List[Dict[str, Any]] = field(default_factory=list)
    min_seed_age_days: Optional[float] = None


def match_deleted_history_entries(
    entries: List[HistoryEntry],
    deleted_paths: List[str],
    library_dirs: List[str],
) -> List[HistoryEntry]:
    """根据媒体服务器删除事件路径精确匹配已失效的整理历史记录。"""
    lib_norm = {os.path.normpath(lr) for lr in library_dirs}
    valid_targets: List[str] = []
    for raw_path in deleted_paths:
        if not raw_path:
            continue
        dp = os.path.normpath(str(raw_path).replace("\\", "/"))
        if dp in lib_norm or not any(is_under(dp, lr) for lr in library_dirs):
            continue
        if os.path.exists(dp):
            # 媒体库文件或目录仍在磁盘上，拒绝触发源端删除
            continue
        if dp not in valid_targets:
            valid_targets.append(dp)

    if not valid_targets:
        return []

    matched: List[HistoryEntry] = []
    seen_ids: Set[int] = set()
    for rec in entries:
        if rec.id in seen_ids or not rec.dest:
            continue
        dest_n = os.path.normpath(rec.dest)
        if os.path.exists(dest_n):
            continue
        if any(dest_n == dp or is_under(dest_n, dp) for dp in valid_targets):
            seen_ids.add(rec.id)
            matched.append(rec)
    return matched


def find_recent_wash_grace_hours(
    target: HistoryEntry,
    all_entries: List[HistoryEntry],
    library_dirs: List[str],
    grace_hours: float,
    now_ts: float,
) -> Optional[float]:
    """检测目标是否刚被同媒体新版本覆盖且仍处于入库缓冲期内，若是则返回剩余小时数。"""
    if grace_hours <= 0 or not target.media_source or not target.media_id:
        return None
    old_part = extract_part(os.path.basename(target.dest))
    old_var = extract_variant(os.path.basename(target.dest))
    old_src_n = os.path.normpath(target.src)
    old_dest_n = os.path.normpath(target.dest)

    for rec in all_entries:
        if rec.id == target.id:
            continue
        if (
            rec.media_source != target.media_source
            or str(rec.media_id) != str(target.media_id)
            or rec.media_type != target.media_type
            or (rec.seasons or "") != (target.seasons or "")
            or (rec.episodes or "") != (target.episodes or "")
        ):
            continue
        if os.path.normpath(rec.dest) == old_dest_n or os.path.normpath(rec.src) == old_src_n:
            continue
        if (rec.ts, rec.id) <= (target.ts, target.id):
            continue
        if not any(is_under(rec.dest, lr) for lr in library_dirs) or not os.path.isfile(rec.dest):
            continue
        if extract_variant(os.path.basename(rec.dest)) != old_var:
            continue
        act_part = extract_part(os.path.basename(rec.dest))
        if old_part != act_part and act_part != "":
            continue
        age_sec = now_ts - rec.ts
        if age_sec < grace_hours * 3600.0:
            return max(0.0, (grace_hours * 3600.0 - age_sec) / 3600.0)
    return None


def plan_sync_delete_batch(
    matched_entries: List[HistoryEntry],
    all_entries: List[HistoryEntry],
    lib_inodes: Set[Tuple[int, int]],
    inode_to_torrents: Dict[Tuple[int, int], List[TorrentRef]],
    allowed_src_dirs: List[str],
    exclude_dirs: List[str],
    library_dirs: List[str],
    grace_hours: float = 24.0,
    min_seed_days: float = 0.0,
    respect_hr: bool = False,
    allow_disc: bool = False,
    now_ts: Optional[float] = None,
) -> Tuple[List[Dict[str, Any]], List[int]]:
    """为一批媒体服务器删除事件生成原子安全的同步删除计划。

    返回 `(items, missing_src_history_ids)`：
    - `items`: 每项对应一个唯一源文件 inode，`action` 为 `READY` 或 `SKIP_*` / `WAIT_*`。
    - `missing_src_history_ids`: 源文件已不存在、仅需按需清理的整理历史 ID 列表。
    """
    now = time.time() if now_ts is None else now_ts
    grouped: Dict[Tuple[int, int], Dict[str, Any]] = {}
    missing_src_ids: List[int] = []

    for rec in sorted(matched_entries, key=lambda r: r.id):
        src_n = os.path.normpath(rec.src)
        if not os.path.isfile(src_n):
            if is_safe_src_path(src_n, allowed_src_dirs, exclude_dirs):
                missing_src_ids.append(rec.id)
            continue
        try:
            st = os.stat(src_n)
        except OSError:
            continue
        ik = (st.st_dev, st.st_ino)
        if ik not in grouped:
            grouped[ik] = {
                "ino_key": ik,
                "entry": rec,
                "history_ids": [rec.id],
                "dests": [rec.dest],
                "size": st.st_size,
                "nlink": st.st_nlink,
                "src": src_n,
                "action": "READY",
                "reason": "媒体库项目已删除，符合同步清理条件",
            }
        else:
            grouped[ik]["history_ids"].append(rec.id)
            if rec.dest not in grouped[ik]["dests"]:
                grouped[ik]["dests"].append(rec.dest)

    # 第一轮：单条目门禁检查
    for ik, item in grouped.items():
        rec: HistoryEntry = item["entry"]
        src_n: str = item["src"]
        matched_tors = inode_to_torrents.get(ik, [])
        item["torrents_ref"] = matched_tors

        if not is_safe_src_path(src_n, allowed_src_dirs, exclude_dirs):
            item["action"] = "SKIP_PROTECTED"
            item["reason"] = "源文件位于排除目录或白名单外，已跳过"
        elif ik in lib_inodes:
            item["action"] = "SKIP_IN_LIBRARY"
            item["reason"] = "同一 inode 仍在媒体库其他路径活跃，已保留"
        elif (not allow_disc) and contains_disc_structure(src_n):
            item["action"] = "SKIP_DISC"
            item["reason"] = "检测到原盘目录结构（BDMV/VIDEO_TS），默认跳过"
        elif any(
            not is_safe_src_path(tr.local_save_path, allowed_src_dirs, exclude_dirs)
            for tr in matched_tors
        ):
            item["action"] = "SKIP_PROTECTED"
            item["reason"] = "存在位于排除或白名单外目录的关联种子，已跳过"
        else:
            rem_h = find_recent_wash_grace_hours(rec, all_entries, library_dirs, grace_hours, now)
            if rem_h is not None:
                item["action"] = "WAIT_GRACE"
                item["reason"] = f"检测到近期洗版新版本（缓冲剩余 {rem_h:.1f} 小时），交由定时洗版接管"
            elif respect_hr and min_seed_days > 0 and matched_tors:
                ages = [
                    max(0.0, (now - max(tr.added_ts, tr.done_ts)) / 86400.0)
                    for tr in matched_tors
                    if max(tr.added_ts, tr.done_ts) > 0
                ]
                if ages and min(ages) < min_seed_days:
                    item["action"] = "WAIT_HR"
                    item["reason"] = f"H&R 保种冷却未满（最短 {min(ages):.1f} 天 < {min_seed_days:g} 天）"

    # 第二轮：不动点迭代检查合集/多集大包完整性
    ready_inodes: Set[Tuple[int, int]] = {ik for ik, it in grouped.items() if it["action"] == "READY"}
    changed = True
    while changed:
        changed = False
        for ik in list(ready_inodes):
            item = grouped[ik]
            pack_hits: List[str] = []
            for tr in item["torrents_ref"]:
                other_active = (tr.file_inodes - ready_inodes) & lib_inodes
                if other_active:
                    pack_hits.append(f"{tr.downloader}:{tr.tid}({len(other_active)} 活跃)")
            if pack_hits:
                item["action"] = "SKIP_PACK"
                item["reason"] = f"属于多文件/合集做种包，仍有其他文件在库中：{', '.join(pack_hits[:3])}"
                ready_inodes.remove(ik)
                changed = True

    items: List[Dict[str, Any]] = []
    for ik, item in grouped.items():
        rec = item["entry"]
        orphans: List[str] = []
        for d in item["dests"]:
            for sp in find_orphan_library_sidecars(d, library_dirs):
                if sp not in orphans:
                    orphans.append(sp)
        tor_dicts: List[Dict[str, Any]] = []
        for tr in item["torrents_ref"]:
            mpaths = [
                fp for fp in tr.inode_paths.get(ik, [])
                if is_safe_src_path(fp, allowed_src_dirs, exclude_dirs)
            ]
            tor_dicts.append({
                "downloader": tr.downloader,
                "dl_type": tr.dl_type,
                "tid": tr.tid,
                "hash": tr.infohash[:12],
                "name": tr.name,
                "matching_paths": sorted(set(mpaths)),
            })
        items.append({
            "history_ids": item["history_ids"],
            "title": rec.title,
            "media_type": rec.media_type,
            "seasons": rec.seasons,
            "episodes": rec.episodes,
            "old_src": item["src"],
            "old_dest": rec.dest,
            "size": item["size"],
            "action": item["action"],
            "reason": item["reason"],
            "orphan_sidecars": orphans,
            "torrents": tor_dicts,
        })

    items.sort(key=lambda x: (x["action"] != "READY", x["title"], x["seasons"], x["episodes"]))
    return items, missing_src_ids


def find_orphan_torrents_for_deleted_src(
    deleted_src: str,
    all_torrents: List[TorrentRef],
    lib_inodes: Set[Tuple[int, int]],
    allowed_src_dirs: List[str],
    exclude_dirs: List[str],
) -> Tuple[List[TorrentRef], List[str]]:
    """源文件已被宿主删除后，按规范化路径找出可安全移除的全部关联种子（含手动辅种）。"""
    target_n = os.path.normpath(deleted_src)
    if not is_safe_src_path(target_n, allowed_src_dirs, exclude_dirs):
        return [], ["目标路径位于排除目录或白名单外"]

    removable: List[TorrentRef] = []
    skipped: List[str] = []
    for tr in all_torrents:
        if target_n not in tr.file_paths:
            continue
        if not is_safe_src_path(tr.local_save_path, allowed_src_dirs, exclude_dirs):
            skipped.append(f"{tr.downloader}:{tr.tid}（位于受保护目录）")
            continue
        if tr.file_inodes & lib_inodes:
            skipped.append(f"{tr.downloader}:{tr.tid}（仍有文件在媒体库活跃）")
            continue
        other_videos_exist = any(
            fp != target_n
            and os.path.splitext(fp)[1].lower() in VIDEO_EXTS
            and os.path.isfile(fp)
            for fp in tr.file_paths
        )
        if other_videos_exist:
            skipped.append(f"{tr.downloader}:{tr.tid}（同包尚有其他未删除视频文件）")
            continue
        removable.append(tr)
    return removable, skipped


def discover_candidates(
    entries: List[HistoryEntry],
    lib_inodes: Set[Tuple[int, int]],
    inode_to_torrents: Dict[Tuple[int, int], List[TorrentRef]],
    allowed_src_dirs: List[str],
    exclude_dirs: List[str],
    library_dirs: List[str],
    grace_hours: float = 24.0,
    min_seed_days: float = 0.0,
    allow_disc: bool = False,
    now_ts: Optional[float] = None,
) -> List[WashCandidate]:
    """根据整理历史、媒体库活跃 inode 与全量种子索引识别可安全清理的旧版文件。"""
    now = time.time() if now_ts is None else now_ts

    groups: Dict[Tuple[str, str, str, str, str], List[HistoryEntry]] = defaultdict(list)
    for rec in entries:
        if not rec.src or not rec.dest or not rec.media_source or not rec.media_id:
            continue
        if os.path.splitext(rec.src)[1].lower() not in VIDEO_EXTS:
            continue
        key = (
            rec.media_source,
            str(rec.media_id),
            rec.media_type,
            rec.seasons or "",
            rec.episodes or "",
        )
        groups[key].append(rec)

    candidates: List[WashCandidate] = []
    seen_src_inodes: Set[Tuple[int, int]] = set()

    for key, recs in groups.items():
        if len(recs) < 2:
            continue

        active: List[Tuple[HistoryEntry, Tuple[int, int]]] = []
        for rec in recs:
            if any(is_under(rec.dest, lr) for lr in library_dirs) and os.path.isfile(rec.dest):
                try:
                    dst_st = os.stat(rec.dest)
                    active.append((rec, (dst_st.st_dev, dst_st.st_ino)))
                except OSError:
                    continue
        if not active:
            continue

        for old in sorted(recs, key=lambda x: (x.ts, x.id), reverse=True):
            if os.path.exists(old.dest):
                continue
            if not is_safe_src_path(old.src, allowed_src_dirs, exclude_dirs):
                continue
            if not os.path.isfile(old.src):
                continue
            try:
                st = os.stat(old.src)
            except OSError:
                continue
            ino_key = (st.st_dev, st.st_ino)
            if ino_key in seen_src_inodes:
                continue

            old_part = extract_part(os.path.basename(old.dest))
            old_var = extract_variant(os.path.basename(old.dest))

            replacements: List[HistoryEntry] = []
            for act_rec, act_ino in active:
                if act_ino == ino_key:
                    continue
                if os.path.normpath(act_rec.src) == os.path.normpath(old.src):
                    continue
                act_part = extract_part(os.path.basename(act_rec.dest))
                act_var = extract_variant(os.path.basename(act_rec.dest))
                if act_var != old_var:
                    continue
                if old_part != act_part and act_part != "":
                    continue
                replacements.append(act_rec)

            if not replacements:
                continue

            newer = [a for a in replacements if (a.ts, a.id) > (old.ts, old.id)]
            rep = max(newer or replacements, key=lambda a: (a.ts, a.id))
            is_newer = bool(newer)

            seen_src_inodes.add(ino_key)
            orphans = find_orphan_library_sidecars(old.dest, library_dirs)
            matched_tors = inode_to_torrents.get(ino_key, [])

            tor_summaries: List[Dict[str, Any]] = []
            for tr in matched_tors:
                ref_ts = max(tr.added_ts, tr.done_ts)
                age_days = round(max(0.0, (now - ref_ts) / 86400.0), 1) if ref_ts > 0 else None
                matching_paths = [
                    fp for fp in tr.inode_paths.get(ino_key, [])
                    if is_safe_src_path(fp, allowed_src_dirs, exclude_dirs)
                ]
                tor_summaries.append({
                    "downloader": tr.downloader,
                    "dl_type": tr.dl_type,
                    "tid": tr.tid,
                    "hash": tr.infohash[:12],
                    "name": tr.name,
                    "save_path": tr.save_path,
                    "trackers": tr.tracker_hosts,
                    "seed_age_days": age_days,
                    "file_count": tr.file_count,
                    "matching_paths": sorted(set(matching_paths)),
                })

            ages = [t["seed_age_days"] for t in tor_summaries if t["seed_age_days"] is not None]
            min_age = min(ages) if ages else None

            action = "READY"
            reason = "已由新版替代且媒体库无引用" if is_newer else "旧版已从媒体库移除且存在其他活跃版本"

            if ino_key in lib_inodes:
                action = "SKIP_IN_LIBRARY"
                reason = "同一 inode 仍在媒体库其他路径存在"
            elif (not allow_disc) and contains_disc_structure(old.src):
                action = "SKIP_DISC"
                reason = "检测到原盘目录结构（BDMV/VIDEO_TS），默认跳过"
            elif any(
                not is_safe_src_path(tr.local_save_path, allowed_src_dirs, exclude_dirs)
                for tr in matched_tors
            ):
                action = "SKIP_PROTECTED"
                reason = "关联种子位于排除或白名单外目录，跳过"
            else:
                pack_hits: List[str] = []
                for tr in matched_tors:
                    other_active = (tr.file_inodes - {ino_key}) & lib_inodes
                    if other_active:
                        pack_hits.append(f"{tr.downloader}:{tr.tid}({len(other_active)} 活跃)")
                if pack_hits:
                    action = "SKIP_PACK"
                    reason = f"属于合集/多集做种包，仍有其他文件在库中：{', '.join(pack_hits[:3])}"
                elif is_newer and grace_hours > 0 and (now - rep.ts) < grace_hours * 3600.0:
                    rem_h = (grace_hours * 3600.0 - (now - rep.ts)) / 3600.0
                    action = "WAIT_GRACE"
                    reason = f"新版入库缓冲未满（剩余 {rem_h:.1f} 小时）"
                elif min_seed_days > 0 and min_age is not None and min_age < min_seed_days:
                    action = "WAIT_HR"
                    reason = f"H&R 保种冷却未满（最短 {min_age:.1f} 天 < {min_seed_days:g} 天）"

            candidates.append(WashCandidate(
                history_id=old.id,
                title=old.title,
                media_type=old.media_type,
                media_key=f"{key[0]}:{key[1]}",
                seasons=old.seasons,
                episodes=old.episodes,
                old_src=old.src,
                old_dest=old.dest,
                old_date=old.date,
                old_size=st.st_size,
                old_nlink=st.st_nlink,
                new_history_id=rep.id,
                new_dest=rep.dest,
                new_date=rep.date,
                action=action,
                reason=reason,
                orphan_sidecars=orphans,
                torrents=tor_summaries,
                min_seed_age_days=min_age,
            ))

    candidates.sort(key=lambda c: (c.action != "READY", -c.old_size, c.title, c.seasons, c.episodes))
    return candidates


def select_atomic_groups(
    ready: List[WashCandidate],
    max_groups: int,
) -> List[WashCandidate]:
    """按共享种子将 READY 候选项聚合成原子组（避免限额拆分同一季包/合集）。"""
    if not ready or max_groups <= 0:
        return list(ready)

    tor_to_indices: Dict[Tuple[str, str], List[int]] = defaultdict(list)
    for idx, cand in enumerate(ready):
        for t in cand.torrents:
            tor_to_indices[(t["downloader"], t["tid"])].append(idx)

    visited: Set[int] = set()
    groups: List[List[int]] = []
    for start in range(len(ready)):
        if start in visited:
            continue
        stack = [start]
        comp: List[int] = []
        visited.add(start)
        while stack:
            cur = stack.pop()
            comp.append(cur)
            for t in ready[cur].torrents:
                for nxt in tor_to_indices[(t["downloader"], t["tid"])]:
                    if nxt not in visited:
                        visited.add(nxt)
                        stack.append(nxt)
        comp.sort()
        groups.append(comp)

    selected: List[WashCandidate] = []
    for grp in groups[:max_groups]:
        for idx in grp:
            selected.append(ready[idx])
    return selected


def count_unique_torrents(cands: List[WashCandidate]) -> int:
    """统计候选项集合涉及的唯一 (downloader, tid) 种子数。"""
    return len({(t["downloader"], t["tid"]) for c in cands for t in c.torrents})


def delete_candidate_files(
    cand: WashCandidate,
    allowed_src_dirs: List[str],
    exclude_dirs: List[str],
    library_dirs: List[str],
    remaining_torrent_inodes: Set[Tuple[int, int]],
    clean_library_sidecars: bool = True,
) -> List[str]:
    """删除旧版源文件、同 inode 异名硬链、安全附属文件、空目录及媒体库残留附属。"""
    removed_files: List[str] = []
    del_paths: Set[str] = {cand.old_src}
    for t in cand.torrents:
        for mp in t.get("matching_paths") or []:
            if is_safe_src_path(mp, allowed_src_dirs, exclude_dirs):
                del_paths.add(mp)

    parents_to_check: Set[str] = set()
    for dp in sorted(del_paths):
        if os.path.isfile(dp) and is_safe_src_path(dp, allowed_src_dirs, exclude_dirs):
            os.remove(dp)
            removed_files.append(dp)
            parents_to_check.add(os.path.dirname(dp))

    allowed_norm = {os.path.normpath(r) for r in allowed_src_dirs}
    for parent in sorted(parents_to_check):
        if os.path.normpath(parent) in allowed_norm or not os.path.isdir(parent):
            continue
        try:
            left = os.listdir(parent)
        except OSError:
            continue
        has_video = any(os.path.splitext(x)[1].lower() in VIDEO_EXTS for x in left)
        has_subdir = any(
            os.path.isdir(os.path.join(parent, x)) and x not in SKIP_DIR_NAMES
            for x in left
        )
        if not has_video and not has_subdir:
            for entry in left:
                if entry in SKIP_DIR_NAMES:
                    continue
                xp = os.path.join(parent, entry)
                if not os.path.isfile(xp):
                    continue
                if os.path.splitext(entry)[1].lower() not in SOURCE_SIDECAR_EXTS:
                    continue
                try:
                    st = os.stat(xp)
                    if (st.st_dev, st.st_ino) in remaining_torrent_inodes:
                        continue
                    os.remove(xp)
                    removed_files.append(xp)
                except OSError:
                    continue
            cleanup_empty_parents(parent, allowed_src_dirs)

    if clean_library_sidecars:
        for sp in cand.orphan_sidecars:
            if os.path.isfile(sp) and any(is_under(sp, lr) for lr in library_dirs):
                try:
                    os.remove(sp)
                    removed_files.append(sp)
                except OSError:
                    continue

    return removed_files


class AutoWash(_PluginBase):
    """基于 inode 精确匹配旧版源文件与全量辅种的洗版自动清理插件。"""

    plugin_name = "洗版自动清理"
    plugin_desc = "基于 inode 的全辅种媒体清理工具：自动洗版清理、整包未做种审计与手动删包、Emby/历史记录删除联动。"
    plugin_icon = "https://raw.githubusercontent.com/lonelyman0108/MoviePilot-Plugins/main/icons/autowash.png"
    plugin_version = "1.3.1"
    plugin_author = "lonelyman0108"
    author_url = "https://github.com/lonelyman0108"
    plugin_config_prefix = "autowash_"
    plugin_order = 25
    auth_level = 1

    def __init__(self) -> None:
        super().__init__()
        self._enabled: bool = False
        self._wash_enabled: bool = True
        self._dry_run: bool = True
        self._onlyonce: bool = False
        self._notify: bool = True
        self._notify_empty: bool = False
        self._event_trigger: bool = False
        self._event_delay: int = 60
        self._cron: str = "30 4 * * *"
        self._downloaders: List[str] = []
        self._allowed_src_dirs: str = ""
        self._exclude_dirs: str = ""
        self._library_dirs: str = ""
        self._path_mappings: str = ""
        self._mediaserver_path_mappings: str = ""
        self._grace_hours: float = 24.0
        self._min_seed_days: float = 0.0
        self._max_groups: int = 0
        self._allow_disc: bool = False
        self._clean_library_sidecars: bool = True
        self._clean_history: bool = False
        self._orphan_audit: bool = True
        self._orphan_min_size_mb: float = 50.0
        self._webhook_sync_del: bool = False
        self._webhook_delay: int = 10
        self._webhook_clean_history: bool = True
        self._webhook_respect_hr: bool = False
        self._history_del_sync: bool = False

        self._scheduler: Optional[BackgroundScheduler] = None
        self._debounce_timer: Optional[threading.Timer] = None
        self._sync_del_timer: Optional[threading.Timer] = None
        self._sync_del_buffer: List[str] = []
        self._lock = threading.Lock()
        self._timer_lock = threading.Lock()

    def init_plugin(self, config: Optional[dict] = None) -> None:
        """加载插件配置并按需调度一次性运行。"""
        self.stop_service()
        if not config:
            return

        self._enabled = bool(config.get("enabled", False))
        self._wash_enabled = bool(config.get("wash_enabled", True))
        self._dry_run = bool(config.get("dry_run", True))
        self._onlyonce = bool(config.get("onlyonce", False))
        self._notify = bool(config.get("notify", True))
        self._notify_empty = bool(config.get("notify_empty", False))
        self._event_trigger = bool(config.get("event_trigger", False))
        self._event_delay = max(10, self._parse_int(config.get("event_delay"), 60))
        self._cron = str(config.get("cron") or "30 4 * * *").strip()
        self._downloaders = list(config.get("downloaders") or [])
        self._allowed_src_dirs = str(config.get("allowed_src_dirs") or "")
        self._exclude_dirs = str(config.get("exclude_dirs") or "")
        self._library_dirs = str(config.get("library_dirs") or "")
        self._path_mappings = str(config.get("path_mappings") or "")
        self._mediaserver_path_mappings = str(config.get("mediaserver_path_mappings") or "")
        self._grace_hours = max(0.0, self._parse_float(config.get("grace_hours"), 24.0))
        self._min_seed_days = max(0.0, self._parse_float(config.get("min_seed_days"), 0.0))
        self._max_groups = max(0, self._parse_int(config.get("max_groups"), 0))
        self._allow_disc = bool(config.get("allow_disc", False))
        self._clean_library_sidecars = bool(config.get("clean_library_sidecars", True))
        self._clean_history = bool(config.get("clean_history", False))
        self._orphan_audit = bool(config.get("orphan_audit", True))
        self._orphan_min_size_mb = max(0.0, self._parse_float(config.get("orphan_min_size_mb"), 50.0))
        self._webhook_sync_del = bool(config.get("webhook_sync_del", False))
        self._webhook_delay = max(3, self._parse_int(config.get("webhook_delay"), 10))
        self._webhook_clean_history = bool(config.get("webhook_clean_history", True))
        self._webhook_respect_hr = bool(config.get("webhook_respect_hr", False))
        self._history_del_sync = bool(config.get("history_del_sync", False))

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
                name="洗版自动清理（立即运行）",
            )
            self._scheduler.start()
            logger.info("AutoWash：已调度 3 秒后立即执行一次（dry_run=%s）", self._dry_run)

    @staticmethod
    def _parse_float(value: Any, default: float) -> float:
        try:
            return float(value) if value not in (None, "") else default
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _parse_int(value: Any, default: int) -> int:
        try:
            return int(float(value)) if value not in (None, "") else default
        except (TypeError, ValueError):
            return default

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
                "summary": "获取最近一次洗版清理扫描报告",
                "description": "返回最近一次 AutoWash 扫描摘要、候选项及历史统计。",
            },
            {
                "path": "/rescan",
                "endpoint": self._api_rescan,
                "methods": ["GET", "POST"],
                "auth": "bear",
                "summary": "立即重新扫描媒体库与下载器",
                "description": "在详情页触发一次同步扫描并刷新页面数据。",
            },
            {
                "path": "/arm_delete",
                "endpoint": self._api_arm_delete,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "发起整包删除二次确认",
                "description": "为指定未做种未入库资源包开启 60 秒二次确认状态。",
            },
            {
                "path": "/cancel_delete",
                "endpoint": self._api_cancel_delete,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "取消整包删除确认",
                "description": "清除当前待确认的整包删除状态。",
            },
            {
                "path": "/delete_package",
                "endpoint": self._api_delete_package,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "确认整包删除未做种未入库资源",
                "description": "实时复核下载器与媒体库后删除指定资源包目录。",
            },
        ]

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

    def _get_armed_group(self) -> str:
        pending = self.get_data("pending_delete")
        if isinstance(pending, dict) and float(pending.get("expires", 0)) > time.time():
            return str(pending.get("group") or "")
        return ""

    def _api_get_report(self, apikey: str = "") -> Dict[str, Any]:
        if apikey != settings.API_TOKEN:
            return {"success": False, "message": "API 密钥错误", "data": None}
        return {
            "success": True,
            "message": "",
            "data": {
                "last_report": self.get_data("last_report") or {},
                "stats": self.get_data("stats") or {},
                "history": (self.get_data("history") or [])[:50],
            },
        }

    def _api_rescan(self) -> Dict[str, Any]:
        self.save_data("pending_delete", None)
        report = self.run_task(force_notify=False)
        if not report:
            self._set_notice("warning", "上一次扫描任务仍在执行中，请稍后刷新。")
            return {"success": False, "message": "任务正在运行中", "data": None}
        if report.get("error"):
            self._set_notice("error", str(report["error"]))
            return {"success": False, "message": str(report["error"]), "data": None}
        self._set_notice(
            "success",
            f"已完成重新扫描（耗时 {report.get('elapsed_sec', 0)} 秒，索引 {report.get('torrent_count', 0)} 个种子）。",
        )
        return {"success": True, "message": "扫描完成", "data": None}

    def _api_arm_delete(self, group: str = "") -> Dict[str, Any]:
        if not group:
            return {"success": False, "message": "缺少资源包标识", "data": None}
        report = self.get_data("last_report") or {}
        groups = (report.get("orphan_audit") or {}).get("unlinked_groups") or []
        if not any(g.get("group") == group for g in groups):
            self._set_notice("warning", f"未在最新审计结果中找到资源包：{group}，请先重新扫描。")
            return {"success": False, "message": "资源包不在最新审计列表中", "data": None}
        self.save_data("pending_delete", {
            "group": group,
            "expires": time.time() + DELETE_ARM_TTL_SEC,
        })
        return {"success": True, "message": "请在 60 秒内确认删除", "data": None}

    def _api_cancel_delete(self) -> Dict[str, Any]:
        self.save_data("pending_delete", None)
        return {"success": True, "message": "已取消", "data": None}

    def _api_delete_package(self, group: str = "") -> Dict[str, Any]:
        if not group:
            return {"success": False, "message": "缺少资源包标识", "data": None}
        armed = self._get_armed_group()
        if armed != group:
            self._set_notice("warning", "删除确认已超时或目标不匹配，请重新点击「删除」发起确认。")
            return {"success": False, "message": "删除确认已超时", "data": None}

        if not self._lock.acquire(blocking=False):
            self._set_notice("warning", "当前有扫描或清理任务正在运行，请稍后重试。")
            return {"success": False, "message": "任务繁忙", "data": None}

        try:
            self.save_data("pending_delete", None)
            allowed_src_dirs = parse_lines(self._allowed_src_dirs)
            exclude_dirs = parse_lines(self._exclude_dirs)
            library_dirs = parse_lines(self._library_dirs)
            mappings = parse_path_mappings(self._path_mappings)

            pkg_path = resolve_group_path(group, allowed_src_dirs, exclude_dirs)
            if not pkg_path:
                msg = f"无法定位或无权操作目标目录：{group}"
                self._set_notice("error", msg)
                return {"success": False, "message": msg, "data": None}

            # 删除前强制实时复核所有下载器与媒体库
            _, all_torrents = self._collect_downloaders(mappings)
            seeded_inodes: Set[Tuple[int, int]] = set()
            for tr in all_torrents:
                seeded_inodes.update(tr.file_inodes)
            lib_video_inodes = scan_library_inodes(library_dirs)

            del_files, freed_bytes = safe_delete_orphan_package(
                pkg_path=pkg_path,
                allowed_src_dirs=allowed_src_dirs,
                exclude_dirs=exclude_dirs,
                seeded_inodes=seeded_inodes,
                lib_video_inodes=lib_video_inodes,
                allow_disc=self._allow_disc,
            )

            ts_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            display_name, _ = split_group_display(group)
            prev_hist = self.get_data("history") or []
            entry = {
                "time": ts_str,
                "history_id": 0,
                "title": f"[手动整包] {display_name}",
                "seasons": "",
                "episodes": "",
                "size": freed_bytes,
                "old_src": pkg_path,
                "removed_torrents": 0,
                "removed_files_count": del_files,
            }
            self.save_data("history", ([entry] + prev_hist)[:MAX_HISTORY_RECORDS])

            prev_stats = self.get_data("stats") or {}
            self.save_data("stats", {
                "total_files": int(prev_stats.get("total_files", 0)) + del_files,
                "total_bytes": int(prev_stats.get("total_bytes", 0)) + freed_bytes,
                "total_torrents": int(prev_stats.get("total_torrents", 0)),
            })

            report = dict(self.get_data("last_report") or {})
            orphan = dict(report.get("orphan_audit") or {})
            if orphan:
                old_groups = orphan.get("unlinked_groups") or []
                removed_item = next((g for g in old_groups if g.get("group") == group), None)
                new_groups = [g for g in old_groups if g.get("group") != group]
                orphan["unlinked_groups"] = new_groups
                orphan["unlinked_group_count"] = max(0, int(orphan.get("unlinked_group_count", len(old_groups))) - 1)
                if removed_item:
                    orphan["unlinked_file_count"] = max(0, int(orphan.get("unlinked_file_count", 0)) - int(removed_item.get("file_count", 0)))
                    orphan["unlinked_total_bytes"] = max(0, int(orphan.get("unlinked_total_bytes", 0)) - int(removed_item.get("total_bytes", 0)))
                    orphan["unlinked_disk_bytes"] = max(0, int(orphan.get("unlinked_disk_bytes", 0)) - int(removed_item.get("disk_bytes", 0)))
                report["orphan_audit"] = orphan
                self.save_data("last_report", report)

            msg = f"已整包删除「{display_name}」（共 {del_files} 个文件，释放 {fmt_size(freed_bytes)}）。"
            logger.info("AutoWash：%s", msg)
            self._set_notice("success", msg)
            if self._notify:
                self.post_message(mtype=NotificationType.Plugin, title="【洗版自动清理】手动整包删除完成", text=msg)
            return {"success": True, "message": msg, "data": None}
        except Exception as err:
            msg = f"删除失败，已中止操作：{err}"
            logger.error("AutoWash：%s", msg)
            self._set_notice("error", msg)
            return {"success": False, "message": msg, "data": None}
        finally:
            self._lock.release()

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled or not self._cron:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._cron)
        except Exception as err:
            logger.error("AutoWash：Cron 表达式无效 (%s)：%s", self._cron, err)
            return []
        return [
            {
                "id": "AutoWash",
                "name": "洗版自动清理",
                "trigger": trigger,
                "func": self.run_task,
                "kwargs": {},
            }
        ]

    def stop_service(self) -> None:
        with self._timer_lock:
            if self._debounce_timer is not None:
                self._debounce_timer.cancel()
                self._debounce_timer = None
            if self._sync_del_timer is not None:
                self._sync_del_timer.cancel()
                self._sync_del_timer = None
            self._sync_del_buffer.clear()
        if self._scheduler is not None:
            try:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown(wait=False)
            except Exception as err:
                logger.warning("AutoWash：停止一次性调度器异常：%s", err)
            self._scheduler = None

    @eventmanager.register(EventType.TransferComplete)
    def on_transfer_complete(self, event: Event) -> None:
        """监听整理完成事件，防抖后触发一次扫描。"""
        if not self._enabled or not self._wash_enabled or not self._event_trigger:
            return
        with self._timer_lock:
            if self._debounce_timer is not None:
                self._debounce_timer.cancel()
            timer = threading.Timer(float(self._event_delay), self.run_task)
            timer.daemon = True
            timer.start()
            self._debounce_timer = timer

    @eventmanager.register(EventType.WebhookMessage)
    def on_webhook_message(self, event: Event) -> None:
        """监听 Emby/Jellyfin 删除 Webhook，经批量防抖后按 inode 联动清理全量辅种与源文件。"""
        if not self._enabled or not self._webhook_sync_del or not event:
            return
        event_data = getattr(event, "event_data", None)
        if not event_data:
            return
        evt_name = str(
            event_data.get("event", "") if isinstance(event_data, dict) else getattr(event_data, "event", "")
        ).strip().lower()
        if evt_name not in SYNC_DEL_EVENTS:
            return

        # 跳过媒体服务器虚拟条目（如缺失集占位）
        is_virtual = (
            event_data.get("item_isvirtual")
            if isinstance(event_data, dict)
            else getattr(event_data, "item_isvirtual", False)
        )
        if is_truthy_flag(is_virtual):
            logger.debug("AutoWash：忽略虚拟媒体删除事件")
            return

        raw_path = (
            event_data.get("item_path")
            if isinstance(event_data, dict)
            else getattr(event_data, "item_path", "")
        ) or ""
        raw_path = str(raw_path).replace("\\", "/").strip()
        if not raw_path:
            logger.warning("AutoWash：收到 %s 事件但缺少 item_path，已安全忽略", evt_name)
            return

        ms_maps = parse_path_mappings(self._mediaserver_path_mappings)
        mapped = apply_path_mapping(raw_path, ms_maps)
        exclude_dirs = parse_lines(self._exclude_dirs)
        library_dirs = parse_lines(self._library_dirs)
        if any(is_under(mapped, ex) for ex in exclude_dirs):
            logger.info("AutoWash：删除路径命中排除目录，已忽略：%s", mapped)
            return
        if not any(is_under(mapped, lr) for lr in library_dirs):
            logger.debug("AutoWash：删除路径不在媒体库范围内，已忽略：%s", mapped)
            return

        logger.info("AutoWash：已接收媒体删除事件（%s），加入 %ds 批量防抖队列：%s", evt_name, self._webhook_delay, mapped)
        with self._timer_lock:
            if mapped not in self._sync_del_buffer:
                self._sync_del_buffer.append(mapped)
            if self._sync_del_timer is not None:
                self._sync_del_timer.cancel()
            timer = threading.Timer(float(self._webhook_delay), self._flush_sync_delete)
            timer.daemon = True
            timer.start()
            self._sync_del_timer = timer

    def _flush_sync_delete(self) -> None:
        """执行批量缓冲的媒体服务器同步删除队列。"""
        with self._timer_lock:
            paths = list(self._sync_del_buffer)
            self._sync_del_buffer.clear()
            self._sync_del_timer = None
        if not paths:
            return
        with self._lock:
            self._execute_sync_delete(paths)

    def _execute_sync_delete(self, deleted_paths: List[str]) -> None:
        allowed_src_dirs = parse_lines(self._allowed_src_dirs)
        exclude_dirs = parse_lines(self._exclude_dirs)
        library_dirs = parse_lines(self._library_dirs)
        mappings = parse_path_mappings(self._path_mappings)
        if not allowed_src_dirs or not library_dirs:
            logger.warning("AutoWash：未配置源目录白名单或媒体库目录，跳过同步删除")
            return

        all_entries = self._load_history_entries()
        matched = match_deleted_history_entries(all_entries, deleted_paths, library_dirs)
        if not matched:
            logger.info("AutoWash：同步删除未匹配到已失效的整理记录（可能文件仍存在或未通过本实例整理）：%s", deleted_paths[:3])
            return

        try:
            instances, all_torrents = self._collect_downloaders(mappings)
        except Exception as err:
            msg = f"同步删除中止——下载器不可用，为避免漏删辅种已保留源文件：{err}"
            logger.error("AutoWash：%s", msg)
            self._set_notice("error", msg)
            if self._notify:
                self.post_message(mtype=NotificationType.Plugin, title="【媒体同步删除】执行中止", text=msg)
            return

        inode_to_torrents: Dict[Tuple[int, int], List[TorrentRef]] = defaultdict(list)
        for tr in all_torrents:
            for ik in tr.file_inodes:
                inode_to_torrents[ik].append(tr)

        lib_inodes = scan_library_inodes(library_dirs)
        items, missing_src_ids = plan_sync_delete_batch(
            matched_entries=matched,
            all_entries=all_entries,
            lib_inodes=lib_inodes,
            inode_to_torrents=inode_to_torrents,
            allowed_src_dirs=allowed_src_dirs,
            exclude_dirs=exclude_dirs,
            library_dirs=library_dirs,
            grace_hours=self._grace_hours if self._wash_enabled else 0.0,
            min_seed_days=self._min_seed_days,
            respect_hr=self._webhook_respect_hr,
            allow_disc=self._allow_disc,
        )

        ready_items = [it for it in items if it["action"] == "READY"]
        skipped_items = [it for it in items if it["action"] != "READY"]
        ts_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        if self._dry_run:
            total_b = sum(it["size"] for it in ready_items)
            uniq_t = len({(t["downloader"], t["tid"]) for it in ready_items for t in it["torrents"]})
            lines = [
                f"• [预览待删] {it['title']}{' ' + it['seasons'] + it['episodes'] if (it['seasons'] or it['episodes']) else ''} · {fmt_size(it['size'])} · {len(it['torrents'])} 个种子"
                for it in ready_items[:10]
            ] + [
                f"• [{it['action']}] {it['title']}：{it['reason']}"
                for it in skipped_items[:8]
            ]
            logger.info("AutoWash：[干跑] 同步删除预览 | 待删=%d (%s, %d 种) | 跳过=%d", len(ready_items), fmt_size(total_b), uniq_t, len(skipped_items))
            if self._notify and (ready_items or skipped_items):
                self.post_message(
                    mtype=NotificationType.Plugin,
                    title=f"【媒体同步删除预览】待删 {len(ready_items)} 项（{fmt_size(total_b)} / {uniq_t} 种）",
                    text="\n".join(lines) or "当前无可删条目。",
                )
            return

        planned_keys = {(t["downloader"], t["tid"]) for it in ready_items for t in it["torrents"]}
        remaining_inodes: Set[Tuple[int, int]] = set()
        for tr in all_torrents:
            if (tr.downloader, tr.tid) not in planned_keys:
                remaining_inodes.update(tr.file_inodes)

        hist_oper = TransferHistoryOper() if self._webhook_clean_history else None
        removed_tor_keys: Set[Tuple[str, str]] = set()
        applied: List[Dict[str, Any]] = []
        freed_bytes = 0

        for it in ready_items:
            per_dl_new: Dict[str, List[Any]] = defaultdict(list)
            for t in it["torrents"]:
                key = (t["downloader"], t["tid"])
                if key in removed_tor_keys:
                    continue
                dl_type, _ = instances[t["downloader"]]
                per_dl_new[t["downloader"]].append(int(t["tid"]) if dl_type == "transmission" else t["tid"])

            tor_ok = True
            newly_removed = 0
            for dl_name, ids in per_dl_new.items():
                _, inst = instances[dl_name]
                try:
                    ok = inst.delete_torrents(delete_file=False, ids=ids)
                    if ok is False:
                        raise RuntimeError("delete_torrents 返回 False")
                    for tid_v in ids:
                        removed_tor_keys.add((dl_name, str(tid_v)))
                    newly_removed += len(ids)
                except Exception as err:
                    logger.error("AutoWash：同步删除移除 %s 种子失败 (%s)，保留源文件：%s", dl_name, it["title"], err)
                    tor_ok = False
                    break
            if not tor_ok:
                skipped_items.append({**it, "action": "ERROR", "reason": "移除下载器种子失败，已保留源文件"})
                continue

            fake_cand = WashCandidate(
                history_id=it["history_ids"][0],
                title=it["title"],
                media_type=it["media_type"],
                media_key="",
                seasons=it["seasons"],
                episodes=it["episodes"],
                old_src=it["old_src"],
                old_dest=it["old_dest"],
                old_date="",
                old_size=it["size"],
                old_nlink=1,
                new_history_id=0,
                new_dest="",
                new_date="",
                action="READY",
                reason="",
                orphan_sidecars=it["orphan_sidecars"],
                torrents=it["torrents"],
            )
            rm_files = delete_candidate_files(
                cand=fake_cand,
                allowed_src_dirs=allowed_src_dirs,
                exclude_dirs=exclude_dirs,
                library_dirs=library_dirs,
                remaining_torrent_inodes=remaining_inodes,
                clean_library_sidecars=self._clean_library_sidecars,
            )
            if hist_oper is not None:
                for hid in it["history_ids"]:
                    try:
                        hist_oper.delete(hid)
                    except Exception as err:
                        logger.warning("AutoWash：删除整理记录 %d 失败：%s", hid, err)

            freed_bytes += it["size"]
            applied.append({
                "time": ts_str,
                "history_id": it["history_ids"][0],
                "title": f"[同步删除] {it['title']}",
                "seasons": it["seasons"],
                "episodes": it["episodes"],
                "size": it["size"],
                "old_src": it["old_src"],
                "removed_torrents": newly_removed,
                "removed_files_count": len(rm_files),
            })

        # 清理源文件早已不存在的失效整理记录
        cleaned_stale_his = 0
        if hist_oper is not None and missing_src_ids:
            for hid in missing_src_ids:
                try:
                    hist_oper.delete(hid)
                    cleaned_stale_his += 1
                except Exception:
                    continue

        if applied:
            prev_hist = self.get_data("history") or []
            self.save_data("history", (applied + prev_hist)[:MAX_HISTORY_RECORDS])
            prev_stats = self.get_data("stats") or {}
            self.save_data("stats", {
                "total_files": int(prev_stats.get("total_files", 0)) + len(applied),
                "total_bytes": int(prev_stats.get("total_bytes", 0)) + freed_bytes,
                "total_torrents": int(prev_stats.get("total_torrents", 0)) + len(removed_tor_keys),
            })
            self._set_notice(
                "success",
                f"媒体同步删除完成：已清理 {len(applied)} 项（{fmt_size(freed_bytes)} / {len(removed_tor_keys)} 个种子）。",
            )

        logger.info(
            "AutoWash：同步删除完成 | 已删=%d (%s, %d 唯一种子) | 跳过=%d | 失效历史=%d",
            len(applied), fmt_size(freed_bytes), len(removed_tor_keys), len(skipped_items), cleaned_stale_his,
        )
        if self._notify and (applied or skipped_items):
            if applied:
                title = f"【媒体同步删除】已清理 {len(applied)} 项（{fmt_size(freed_bytes)} / {len(removed_tor_keys)} 种）"
            else:
                title = f"【媒体同步删除】已跳过 {len(skipped_items)} 项（保护保留）"
            lines = [
                f"• {r['title']}{' ' + r['seasons'] + r['episodes'] if (r['seasons'] or r['episodes']) else ''} · {fmt_size(r['size'])}"
                for r in applied[:10]
            ]
            if len(applied) > 10:
                lines.append(f"... 共清理 {len(applied)} 项")
            for sk in skipped_items[:6]:
                ep = f" {sk['seasons']}{sk['episodes']}" if (sk["seasons"] or sk["episodes"]) else ""
                lines.append(f"• [保留] {sk['title']}{ep}：{sk['reason']}")
            self.post_message(mtype=NotificationType.Plugin, title=title, text="\n".join(lines))

    @eventmanager.register(EventType.DownloadFileDeleted)
    def on_download_file_deleted(self, event: Event) -> None:
        """监听 MoviePilot 历史记录删除源文件事件，按路径联动移除所有已空关联种子。"""
        if not self._enabled or not self._history_del_sync or not event:
            return
        event_data = getattr(event, "event_data", None)
        if not isinstance(event_data, dict):
            return
        src = str(event_data.get("src") or "").strip()
        if not src:
            return
        allowed_src_dirs = parse_lines(self._allowed_src_dirs)
        exclude_dirs = parse_lines(self._exclude_dirs)
        library_dirs = parse_lines(self._library_dirs)
        if not is_safe_src_path(src, allowed_src_dirs, exclude_dirs):
            return

        with self._lock:
            try:
                instances, all_torrents = self._collect_downloaders(parse_path_mappings(self._path_mappings))
            except Exception as err:
                logger.error("AutoWash：历史删源联动中止，下载器不可用：%s", err)
                return
            lib_inodes = scan_library_inodes(library_dirs)
            removable, skipped = find_orphan_torrents_for_deleted_src(
                deleted_src=src,
                all_torrents=all_torrents,
                lib_inodes=lib_inodes,
                allowed_src_dirs=allowed_src_dirs,
                exclude_dirs=exclude_dirs,
            )
            if not removable:
                if skipped:
                    logger.info("AutoWash：历史删源联动跳过种子 %s：%s", os.path.basename(src), "; ".join(skipped[:3]))
                return
            if self._dry_run:
                logger.info("AutoWash：[干跑] 历史删源联动拟移除 %d 个种子 (%s)", len(removable), os.path.basename(src))
                return

            by_dl: Dict[str, List[Any]] = defaultdict(list)
            for tr in removable:
                by_dl[tr.downloader].append(int(tr.tid) if tr.dl_type == "transmission" else tr.tid)
            removed_cnt = 0
            for dl_name, ids in by_dl.items():
                _, inst = instances[dl_name]
                try:
                    ok = inst.delete_torrents(delete_file=False, ids=ids)
                    if ok is not False:
                        removed_cnt += len(ids)
                except Exception as err:
                    logger.error("AutoWash：历史删源移除 %s 种子失败：%s", dl_name, err)
            if removed_cnt:
                prev_stats = self.get_data("stats") or {}
                self.save_data("stats", {
                    "total_files": int(prev_stats.get("total_files", 0)),
                    "total_bytes": int(prev_stats.get("total_bytes", 0)),
                    "total_torrents": int(prev_stats.get("total_torrents", 0)) + removed_cnt,
                })
                msg = f"历史删源联动：已移除 {removed_cnt} 个关联种子（{os.path.basename(src)}）。"
                logger.info("AutoWash：%s", msg)
                if self._notify:
                    self.post_message(mtype=NotificationType.Plugin, title="【洗版自动清理】联动删种完成", text=msg)

    def _list_downloader_options(self) -> List[Dict[str, str]]:
        options: List[Dict[str, str]] = []
        try:
            services = DownloaderHelper().get_services() or {}
            for name, info in services.items():
                dl_type = getattr(info, "type", "") or ""
                if dl_type in ("qbittorrent", "transmission"):
                    options.append({"title": f"{name} ({dl_type})", "value": name})
        except Exception as err:
            logger.warning("AutoWash：读取下载器列表失败：%s", err)
        return options

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        dl_options = self._list_downloader_options()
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
                                                "配合目录「按最新覆盖 (latest)」使用：当新版替换掉媒体库旧版硬链接后，"
                                                "按 (st_dev, st_ino) 精确匹配并清理旧版源文件及 qB/TR 全部关联辅种（免疫群晖 #recycle 残留硬链）。"
                                                "建议先开启「干跑模式」运行观察，确认无误后再关闭干跑。"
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
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "enabled", "label": "启用插件"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "dry_run",
                                            "label": "干跑模式（仅预览）",
                                            "color": "warning",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "notify", "label": "发送通知（去重）"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "onlyonce", "label": "立即运行一次"},
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VCronField",
                                        "props": {
                                            "model": "cron",
                                            "label": "定时扫描周期 (Cron)",
                                            "placeholder": "30 4 * * *",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "downloaders",
                                            "label": "关联下载器（留空则检查全部已启用 qB/TR）",
                                            "items": dl_options,
                                            "multiple": True,
                                            "chips": True,
                                            "clearable": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "grace_hours",
                                            "label": "新版入库缓冲（小时）",
                                            "type": "number",
                                            "placeholder": "24",
                                            "hint": "新版入库满该时长后才清理旧版",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "min_seed_days",
                                            "label": "H&R 最低保种（天）",
                                            "type": "number",
                                            "placeholder": "0",
                                            "hint": "按全部辅种中最短做种天数计算",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "max_groups",
                                            "label": "单次最多清理组数",
                                            "type": "number",
                                            "placeholder": "0",
                                            "hint": "0 表示不限；同季包按 1 组原子处理",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "event_delay",
                                            "label": "事件触发防抖（秒）",
                                            "type": "number",
                                            "placeholder": "60",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "allowed_src_dirs",
                                            "label": "允许清理的源目录白名单（必填，每行一个容器路径）",
                                            "rows": 3,
                                            "placeholder": "/downloads/media/Movie\n/downloads/media/Drama",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "exclude_dirs",
                                            "label": "硬排除目录黑名单（每行一个，如原盘收藏目录）",
                                            "rows": 3,
                                            "placeholder": "/downloads/media/Collection\n/downloads/other",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "library_dirs",
                                            "label": "媒体库目录（必填，每行一个容器路径）",
                                            "rows": 3,
                                            "placeholder": "/downloads/media/library",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "path_mappings",
                                            "label": "下载器路径映射（可选，每行 下载器路径:容器路径）",
                                            "rows": 3,
                                            "placeholder": "路径一致时留空即可，例如 /data:/downloads",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "event_trigger", "label": "整理完成事件触发"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "clean_library_sidecars", "label": "清理库内孤立 nfo/字幕"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "clean_history", "label": "同步删除旧整理记录"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "allow_disc", "label": "允许清理原盘 (慎用)"},
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "wash_enabled", "label": "启用洗版旧版清理"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "orphan_audit", "label": "启用整包未做种审计"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "orphan_min_size_mb",
                                            "label": "审计最小资源包体积 (MB)",
                                            "type": "number",
                                            "placeholder": "50",
                                            "hint": "按整包体积过滤，0 表示不限",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "notify_empty", "label": "无候选项时发送通知"},
                                    }
                                ],
                            },
                        ],
                    },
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
                                            "type": "warning",
                                            "variant": "tonal",
                                            "density": "compact",
                                            "text": (
                                                "同步删除联动：在 Emby/Jellyfin 配置 Webhook（"
                                                "http://<MoviePilot地址>:3002/api/v1/webhook/?token=<API_TOKEN>&source=emby"
                                                "，注意保留末尾斜杠，Emby 请求格式选择 multipart/form-data）并勾选项目删除事件（library.deleted）后，"
                                                "删除媒体时将按 inode 联动移除整理记录、源文件及 qB/TR 全部关联辅种；合集/季包若尚有其他活跃文件将自动保留。"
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
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "webhook_sync_del", "label": "Emby/Jellyfin 删除联动"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "history_del_sync", "label": "历史删源联动删种"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "webhook_clean_history", "label": "联动清除整理记录"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "webhook_respect_hr", "label": "删片遵循 H&R 天数"},
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "mediaserver_path_mappings",
                                            "label": "媒体服务器路径映射（可选，每行 媒体服务器路径:容器路径）",
                                            "rows": 2,
                                            "placeholder": "/media:/downloads/media",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "webhook_delay",
                                            "label": "删除事件批量防抖（秒）",
                                            "type": "number",
                                            "placeholder": "10",
                                            "hint": "合并整季删除的连续事件，避免误判残余",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                ],
            }
        ]
        defaults = {
            "enabled": False,
            "wash_enabled": True,
            "dry_run": True,
            "onlyonce": False,
            "notify": True,
            "notify_empty": False,
            "event_trigger": False,
            "event_delay": 60,
            "cron": "30 4 * * *",
            "downloaders": [],
            "allowed_src_dirs": "",
            "exclude_dirs": "",
            "library_dirs": "",
            "path_mappings": "",
            "mediaserver_path_mappings": "",
            "grace_hours": 24,
            "min_seed_days": 0,
            "max_groups": 0,
            "allow_disc": False,
            "clean_library_sidecars": True,
            "clean_history": False,
            "orphan_audit": True,
            "orphan_min_size_mb": 50,
            "webhook_sync_del": False,
            "webhook_delay": 10,
            "webhook_clean_history": True,
            "webhook_respect_hr": False,
            "history_del_sync": False,
        }
        return form, defaults

    def get_page(self) -> List[dict]:
        report = self.get_data("last_report") or {}
        stats = self.get_data("stats") or {}
        history = self.get_data("history") or []
        summary = report.get("summary") or {}
        notice = self._get_active_notice()
        armed_group = self._get_armed_group()

        ready_cnt = int(summary.get("READY", 0))
        ready_bytes = int(report.get("ready_total_bytes", 0))
        ready_tors = int(report.get("ready_total_torrents", 0))
        wait_cnt = int(summary.get("WAIT_GRACE", 0)) + int(summary.get("WAIT_HR", 0))
        skip_cnt = (
            int(summary.get("SKIP_PACK", 0))
            + int(summary.get("SKIP_DISC", 0))
            + int(summary.get("SKIP_PROTECTED", 0))
            + int(summary.get("SKIP_IN_LIBRARY", 0))
        )
        total_freed = int(stats.get("total_bytes", 0))
        total_files = int(stats.get("total_files", 0))
        total_tors = int(stats.get("total_torrents", 0))
        orphan = report.get("orphan_audit") or {}
        ul_files = int(orphan.get("unlinked_file_count", 0))
        ul_bytes = int(orphan.get("unlinked_disk_bytes", orphan.get("unlinked_total_bytes", 0)))
        ul_grp_cnt = int(orphan.get("unlinked_group_count", 0))
        lk_bytes = int(orphan.get("linked_disk_bytes", orphan.get("linked_total_bytes", 0)))
        lk_grp_cnt = int(orphan.get("linked_group_count", 0))
        min_mb = orphan.get("min_size_mb", self._orphan_min_size_mb)

        mode_raw = str(report.get("mode") or ("DRY-RUN" if self._dry_run else "APPLY"))
        mode_label = "干跑预览" if mode_raw == "DRY-RUN" else "正式清理"
        mode_color = "warning" if mode_raw == "DRY-RUN" else "primary"

        def kpi_card(title: str, value: str, sub: str, color: str) -> dict:
            return {
                "component": "VCol",
                "props": {"cols": 12, "sm": 6, "md": 3},
                "content": [
                    {
                        "component": "VCard",
                        "props": {"variant": "tonal", "color": color, "rounded": "lg", "class": "h-100"},
                        "content": [
                            {
                                "component": "VCardText",
                                "props": {"class": "pa-4"},
                                "content": [
                                    {"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": title},
                                    {
                                        "component": "div",
                                        "props": {"class": "text-h5 font-weight-bold my-1", "style": "font-variant-numeric: tabular-nums;"},
                                        "text": value,
                                    },
                                    {"component": "div", "props": {"class": "text-caption text-medium-emphasis text-truncate"}, "text": sub},
                                ],
                            }
                        ],
                    }
                ],
            }

        def th(text: str, width: Optional[str] = None, align: str = "left") -> dict:
            styles = ["white-space: nowrap;"]
            if width:
                styles.append(f"width: {width}; min-width: {width};")
            if align == "right":
                styles.append("text-align: right;")
            elif align == "center":
                styles.append("text-align: center;")
            return {
                "component": "th",
                "props": {"class": "text-caption font-weight-medium text-no-wrap", "style": " ".join(styles)},
                "text": text,
            }

        def empty_box(text: str) -> dict:
            return {
                "component": "div",
                "props": {"class": "text-center text-body-2 text-medium-emphasis py-5"},
                "text": text,
            }

        # 顶部状态栏（含「立即扫描」按钮）
        status_text = (
            f"最近扫描：{report.get('timestamp')}  ·  耗时 {report.get('elapsed_sec', 0)}s  ·  "
            f"已索引 {report.get('torrent_count', 0)} 个种子 / {report.get('library_inode_count', 0)} 个活跃视频"
            if report.get("timestamp")
            else "尚未执行扫描。请先在设置中配置源目录白名单与媒体库目录，随后点击「立即扫描」。"
        )
        elements: List[dict] = [
            {
                "component": "VRow",
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VCard",
                                "props": {"variant": "tonal", "color": "error" if report.get("error") else "surface-variant", "rounded": "lg"},
                                "content": [
                                    {
                                        "component": "VCardText",
                                        "props": {"class": "d-flex flex-wrap align-center justify-space-between ga-3 py-3 px-4"},
                                        "content": [
                                            {
                                                "component": "div",
                                                "props": {"class": "d-flex flex-wrap align-center ga-2"},
                                                "content": [
                                                    {
                                                        "component": "VChip",
                                                        "props": {"size": "x-small", "color": mode_color, "variant": "flat", "class": "text-no-wrap"},
                                                        "text": mode_label,
                                                    },
                                                    *(
                                                        [{
                                                            "component": "VChip",
                                                            "props": {"size": "x-small", "color": "info", "variant": "tonal", "class": "text-no-wrap"},
                                                            "text": "同步删除联动已启用",
                                                        }]
                                                        if (self._webhook_sync_del or self._history_del_sync)
                                                        else []
                                                    ),
                                                    {
                                                        "component": "span",
                                                        "props": {"class": "text-body-2 text-medium-emphasis"},
                                                        "text": f"{status_text}" + (f"  ·  异常：{report['error']}" if report.get("error") else ""),
                                                    },
                                                ],
                                            },
                                            {
                                                "component": "VBtn",
                                                "props": {
                                                    "size": "small",
                                                    "color": "primary",
                                                    "variant": "tonal",
                                                    "prepend-icon": "mdi-refresh",
                                                    "class": "text-no-wrap",
                                                },
                                                "text": "立即扫描",
                                                "events": {
                                                    "click": {
                                                        "api": "plugin/AutoWash/rescan",
                                                        "method": "get",
                                                        "params": {},
                                                    }
                                                },
                                            },
                                        ],
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        ]

        if notice:
            elements.append({
                "component": "VRow",
                "props": {"class": "mt-1"},
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VAlert",
                                "props": {
                                    "type": notice.get("type", "info"),
                                    "variant": "tonal",
                                    "density": "compact",
                                    "rounded": "lg",
                                    "text": str(notice.get("text") or ""),
                                },
                            }
                        ],
                    }
                ],
            })

        if armed_group:
            armed_name, _ = split_group_display(armed_group)
            elements.append({
                "component": "VRow",
                "props": {"class": "mt-1"},
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VAlert",
                                "props": {
                                    "type": "warning",
                                    "variant": "tonal",
                                    "density": "compact",
                                    "rounded": "lg",
                                    "text": (
                                        f"待确认删除：「{armed_name}」。请在 60 秒内点击对应行的「确认删除」执行整包移除；"
                                        "执行前将实时复核所有下载器（无做种）与媒体库（无视频引用），已硬链的字幕副本不受影响。"
                                    ),
                                },
                            }
                        ],
                    }
                ],
            })

        # KPI 卡片行
        elements.append({
            "component": "VRow",
            "props": {"class": "mt-1"},
            "content": [
                kpi_card("待清理旧版", f"{ready_cnt} 项", f"{fmt_size(ready_bytes)} · {ready_tors} 个唯一辅种", "error" if ready_cnt else "success"),
                kpi_card("保护与跳过", f"{wait_cnt + skip_cnt} 项", f"冷却 {wait_cnt} · 安全跳过 {skip_cnt}", "warning" if wait_cnt else "secondary"),
                kpi_card(
                    "整包未做种未入库",
                    fmt_size(ul_bytes) if orphan else "未启用",
                    f"{ul_grp_cnt} 个资源包 · {ul_files} 个视频" if orphan else "可在配置中开启审计",
                    "warning" if ul_grp_cnt else "success",
                ),
                kpi_card("累计已清理", fmt_size(total_freed), f"{total_files} 个文件 · {total_tors} 个种子", "primary"),
            ],
        })

        # 1. 本次扫描候选项（已替换旧版）
        cands_data = report.get("candidates") or []
        cand_rows = []
        for c in cands_data[:100]:
            label, chip_color = ACTION_META.get(c.get("action", ""), (c.get("action", ""), "default"))
            ep = f"{c.get('seasons', '')}{c.get('episodes', '')}".strip()
            title_text = f"{c.get('title', '')}" + (f" {ep}" if ep else "")
            t_list = c.get("torrents") or []
            cand_rows.append({
                "component": "tr",
                "content": [
                    {
                        "component": "td",
                        "props": {"style": "white-space: nowrap;"},
                        "content": [
                            {
                                "component": "VChip",
                                "props": {"size": "x-small", "color": chip_color, "variant": "flat", "class": "text-no-wrap"},
                                "text": label,
                            }
                        ],
                    },
                    {
                        "component": "td",
                        "props": {"class": "py-2", "style": "word-break: break-word;"},
                        "content": [
                            {"component": "div", "props": {"class": "text-body-2 font-weight-medium"}, "text": title_text},
                            {"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": os.path.basename(c.get("old_src", ""))},
                        ],
                    },
                    {
                        "component": "td",
                        "props": {"class": "text-body-2 text-no-wrap", "style": "text-align: center;"},
                        "text": f"{len(t_list)} 个",
                    },
                    {
                        "component": "td",
                        "props": {"class": "text-body-2 text-no-wrap", "style": "text-align: right; font-variant-numeric: tabular-nums;"},
                        "text": fmt_size(c.get("old_size", 0)),
                    },
                    {
                        "component": "td",
                        "props": {"class": "text-caption text-medium-emphasis", "style": "word-break: break-word;"},
                        "text": c.get("reason", ""),
                    },
                ],
            })

        cand_body = (
            {
                "component": "VTable",
                "props": {
                    "density": "comfortable",
                    "hover": True,
                    **({"height": "320", "fixed-header": True} if len(cand_rows) > 6 else {}),
                },
                "content": [
                    {
                        "component": "thead",
                        "content": [
                            {
                                "component": "tr",
                                "content": [
                                    th("状态", "92px"),
                                    th("媒体 / 旧源文件"),
                                    th("辅种", "68px", "center"),
                                    th("体积", "96px", "right"),
                                    th("说明", "200px"),
                                ],
                            }
                        ],
                    },
                    {"component": "tbody", "content": cand_rows},
                ],
            }
            if cand_rows
            else empty_box("当前无待清理的已替换旧版文件")
        )
        elements.append({
            "component": "VRow",
            "props": {"class": "mt-2"},
            "content": [
                {
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [
                        {
                            "component": "VCard",
                            "props": {
                                "rounded": "lg",
                                "title": f"本次扫描候选项（{len(cands_data)}）",
                                "subtitle": "由媒体库覆盖入库触发识别的旧版本；关闭干跑模式后将自动连同全部关联辅种清理。",
                            },
                            "content": [{"component": "VCardText", "props": {"class": "pt-1"}, "content": [cand_body]}],
                        }
                    ],
                }
            ],
        })

        # 2. 整包未做种且未入库审计（支持两步安全删除）
        unlinked_data = (orphan.get("unlinked_groups") or [])[:MAX_ORPHAN_GROUPS]
        unlinked_rows = []
        for g in unlinked_data:
            gkey = str(g.get("group") or "")
            pkg_name, parent_label = split_group_display(gkey)
            kind = g.get("pkg_kind", "main")
            rel_label, rel_color = ("含正片包", "warning") if kind == "main" else ("无正片残余", "secondary")
            disk_sz = int(g.get("disk_bytes", g.get("total_bytes", 0)))
            non_vid = int(g.get("non_video_bytes", 0))
            nl_val = int(g.get("max_nlink", 1))
            sub_parts = [parent_label] if parent_label else []
            if non_vid >= 10 * 1024 * 1024:
                sub_parts.append(f"含非视频附属 {fmt_size(non_vid)}")
            if nl_val > 1:
                sub_parts.append(f"含其他硬链 (nl={nl_val})")

            main_c = int(g.get("main_file_count", 0))
            extra_c = int(g.get("extra_file_count", 0))
            comp_text = f"正片 {main_c} · 附属 {extra_c}" if (main_c or extra_c) else f"{g.get('file_count', 0)} 个视频"

            is_armed = armed_group == gkey
            if is_armed:
                action_nodes = [
                    {
                        "component": "VBtn",
                        "props": {"size": "x-small", "color": "error", "variant": "flat", "class": "text-no-wrap"},
                        "text": "确认删除",
                        "events": {
                            "click": {
                                "api": "plugin/AutoWash/delete_package",
                                "method": "get",
                                "params": {"group": gkey},
                            }
                        },
                    },
                    {
                        "component": "VBtn",
                        "props": {"size": "x-small", "variant": "text", "class": "text-no-wrap ms-1"},
                        "text": "取消",
                        "events": {
                            "click": {
                                "api": "plugin/AutoWash/cancel_delete",
                                "method": "get",
                                "params": {},
                            }
                        },
                    },
                ]
            else:
                action_nodes = [
                    {
                        "component": "VBtn",
                        "props": {"size": "x-small", "color": "error", "variant": "tonal", "class": "text-no-wrap"},
                        "text": "删除整包",
                        "events": {
                            "click": {
                                "api": "plugin/AutoWash/arm_delete",
                                "method": "get",
                                "params": {"group": gkey},
                            }
                        },
                    }
                ]

            unlinked_rows.append({
                "component": "tr",
                "content": [
                    {
                        "component": "td",
                        "props": {"style": "white-space: nowrap;"},
                        "content": [
                            {
                                "component": "VChip",
                                "props": {"size": "x-small", "color": rel_color, "variant": "tonal", "class": "text-no-wrap"},
                                "text": rel_label,
                            }
                        ],
                    },
                    {
                        "component": "td",
                        "props": {"class": "py-2", "style": "word-break: break-word;"},
                        "content": [
                            {"component": "div", "props": {"class": "text-body-2 font-weight-medium"}, "text": pkg_name},
                            *(
                                [{"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": " · ".join(sub_parts)}]
                                if sub_parts
                                else []
                            ),
                        ],
                    },
                    {
                        "component": "td",
                        "props": {"class": "text-body-2 text-no-wrap", "style": "text-align: center;"},
                        "text": comp_text,
                    },
                    {
                        "component": "td",
                        "props": {"class": "text-body-2 font-weight-medium text-no-wrap", "style": "text-align: right; font-variant-numeric: tabular-nums;"},
                        "text": fmt_size(disk_sz),
                    },
                    {
                        "component": "td",
                        "props": {"style": "white-space: nowrap; text-align: right;"},
                        "content": [
                            {
                                "component": "div",
                                "props": {"class": "d-inline-flex align-center justify-end flex-nowrap"},
                                "content": action_nodes,
                            }
                        ],
                    },
                ],
            })

        unlinked_body = (
            {
                "component": "VTable",
                "props": {
                    "density": "comfortable",
                    "hover": True,
                    **({"height": "360", "fixed-header": True} if len(unlinked_rows) > 8 else {}),
                },
                "content": [
                    {
                        "component": "thead",
                        "content": [
                            {
                                "component": "tr",
                                "content": [
                                    th("类型", "96px"),
                                    th("资源包目录"),
                                    th("视频构成", "124px", "center"),
                                    th("整包体积", "96px", "right"),
                                    th("操作", "132px", "right"),
                                ],
                            }
                        ],
                    },
                    {"component": "tbody", "content": unlinked_rows},
                ],
            }
            if unlinked_rows
            else empty_box("当前无整包未做种且未入库的资源" if orphan else "未启用未做种文件审计")
        )
        elements.append({
            "component": "VRow",
            "props": {"class": "mt-2"},
            "content": [
                {
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [
                        {
                            "component": "VCard",
                            "props": {
                                "rounded": "lg",
                                "title": f"整包未做种且未入库（{ul_grp_cnt} 个资源包 · {fmt_size(ul_bytes)}）",
                                "subtitle": (
                                    f"按整包统计（阈值 ≥ {min_mb:g} MB），不参与自动删除；"
                                    "支持二次确认手动整包删除（执行前实时复核下载器与媒体库）。"
                                ),
                            },
                            "content": [{"component": "VCardText", "props": {"class": "pt-1"}, "content": [unlinked_body]}],
                        }
                    ],
                }
            ],
        })

        # 3. 整包未做种但已入库审计（严格只读，去除冗长代表文件列防止挤压）
        linked_data = (orphan.get("linked_groups") or [])[:MAX_ORPHAN_GROUPS]
        linked_rows = []
        for g in linked_data:
            pkg_name, parent_label = split_group_display(str(g.get("group") or ""))
            lib_c = int(g.get("library_file_count", g.get("file_count", 0)))
            ext_c = int(g.get("extra_file_count", 0))
            cnt_text = f"已入库 {lib_c}" + (f" · 附属 {ext_c}" if ext_c > 0 else "")
            linked_rows.append({
                "component": "tr",
                "content": [
                    {
                        "component": "td",
                        "props": {"class": "py-2", "style": "word-break: break-word;"},
                        "content": [
                            {"component": "div", "props": {"class": "text-body-2 font-weight-medium"}, "text": pkg_name},
                            *(
                                [{"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": parent_label}]
                                if parent_label
                                else []
                            ),
                        ],
                    },
                    {
                        "component": "td",
                        "props": {"class": "text-body-2 text-no-wrap", "style": "text-align: center;"},
                        "text": cnt_text,
                    },
                    {
                        "component": "td",
                        "props": {"class": "text-body-2 font-weight-medium text-no-wrap", "style": "text-align: right; font-variant-numeric: tabular-nums;"},
                        "text": fmt_size(g.get("disk_bytes", g.get("total_bytes", 0))),
                    },
                ],
            })

        linked_body = (
            {
                "component": "VTable",
                "props": {
                    "density": "comfortable",
                    "hover": True,
                    **({"height": "360", "fixed-header": True} if len(linked_rows) > 8 else {}),
                },
                "content": [
                    {
                        "component": "thead",
                        "content": [
                            {
                                "component": "tr",
                                "content": [
                                    th("资源包目录"),
                                    th("视频构成", "156px", "center"),
                                    th("整包体积", "108px", "right"),
                                ],
                            }
                        ],
                    },
                    {"component": "tbody", "content": linked_rows},
                ],
            }
            if linked_rows
            else empty_box("当前无整包未做种但已入库的资源" if orphan else "未启用未做种文件审计")
        )
        elements.append({
            "component": "VRow",
            "props": {"class": "mt-2"},
            "content": [
                {
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [
                        {
                            "component": "VCard",
                            "props": {
                                "rounded": "lg",
                                "title": f"整包未做种但已入库（{lk_grp_cnt} 个资源包 · {fmt_size(lk_bytes)}）",
                                "subtitle": (
                                    f"只读清单（阈值 ≥ {min_mb:g} MB）：主文件已由媒体库硬链引用，同包花絮/样片完整保留，"
                                    "可正常播放且不占额外空间，可用于排查可补充辅种的资源。"
                                ),
                            },
                            "content": [{"component": "VCardText", "props": {"class": "pt-1"}, "content": [linked_body]}],
                        }
                    ],
                }
            ],
        })

        # 4. 最近清理历史（底部留白避开右下角悬浮设置按钮）
        hist_rows = []
        for h in history[:50]:
            ep = f"{h.get('seasons', '')}{h.get('episodes', '')}".strip()
            title_text = f"{h.get('title', '')}" + (f" {ep}" if ep else "")
            hist_rows.append({
                "component": "tr",
                "content": [
                    {"component": "td", "props": {"class": "text-caption text-medium-emphasis text-no-wrap"}, "text": h.get("time", "")},
                    {
                        "component": "td",
                        "props": {"class": "py-2", "style": "word-break: break-word;"},
                        "content": [
                            {"component": "div", "props": {"class": "text-body-2 font-weight-medium"}, "text": title_text},
                            {"component": "div", "props": {"class": "text-caption text-medium-emphasis"}, "text": os.path.basename(h.get("old_src", ""))},
                        ],
                    },
                    {"component": "td", "props": {"class": "text-body-2 text-no-wrap", "style": "text-align: center;"}, "text": f"{h.get('removed_torrents', 0)} 个"},
                    {
                        "component": "td",
                        "props": {"class": "text-body-2 font-weight-medium text-no-wrap", "style": "text-align: right; font-variant-numeric: tabular-nums;"},
                        "text": fmt_size(h.get("size", 0)),
                    },
                ],
            })

        hist_body = (
            {
                "component": "VTable",
                "props": {
                    "density": "comfortable",
                    "hover": True,
                    **({"height": "300", "fixed-header": True} if len(hist_rows) > 6 else {}),
                },
                "content": [
                    {
                        "component": "thead",
                        "content": [
                            {
                                "component": "tr",
                                "content": [
                                    th("清理时间", "152px"),
                                    th("资源 / 源路径"),
                                    th("移除种子", "88px", "center"),
                                    th("释放体积", "104px", "right"),
                                ],
                            }
                        ],
                    },
                    {"component": "tbody", "content": hist_rows},
                ],
            }
            if hist_rows
            else empty_box("暂无实际清理记录")
        )
        elements.append({
            "component": "VRow",
            "props": {"class": "mt-2 pb-12"},
            "content": [
                {
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [
                        {
                            "component": "VCard",
                            "props": {"rounded": "lg", "title": f"最近清理历史（最多保留 {MAX_HISTORY_RECORDS} 条）"},
                            "content": [{"component": "VCardText", "props": {"class": "pt-1"}, "content": [hist_body]}],
                        }
                    ],
                }
            ],
        })

        return elements

    def _load_history_entries(self) -> List[HistoryEntry]:
        """兼容分页合同与 list_by_date 读取全部成功且具媒体身份的本地整理记录。"""
        oper = TransferHistoryOper()
        rows: List[Any] = []
        try:
            from app.schemas.query import QueryPageRequest, TransferHistoryFilter

            page = 1
            page_size = 1000
            while True:
                batch, total = oper.query(
                    TransferHistoryFilter(status=True, require_media_identity=True),
                    QueryPageRequest(page=page, count=page_size),
                )
                if not batch:
                    break
                rows.extend(batch)
                if len(rows) >= total or len(batch) < page_size:
                    break
                page += 1
        except Exception as err:
            logger.debug("AutoWash：query() 降级为 list_by_date：%s", err)
            rows = oper.list_by_date("1970-01-01") or []

        entries: List[HistoryEntry] = []
        for r in rows:
            if not getattr(r, "status", False):
                continue
            src_storage = getattr(r, "src_storage", "local") or "local"
            if src_storage != "local":
                continue
            media_source = getattr(r, "media_source", None)
            media_id = getattr(r, "media_id", None)
            src = getattr(r, "src", None)
            dest = getattr(r, "dest", None)
            if not (src and dest and media_source and media_id):
                continue
            entries.append(HistoryEntry(
                id=int(r.id),
                src=os.path.normpath(str(src)),
                dest=os.path.normpath(str(dest)),
                title=str(getattr(r, "title", "") or ""),
                media_type=str(getattr(r, "type", "") or ""),
                seasons=str(getattr(r, "seasons", "") or ""),
                episodes=str(getattr(r, "episodes", "") or ""),
                date=str(getattr(r, "date", "") or ""),
                media_source=str(media_source),
                media_id=str(media_id),
            ))
        return entries

    def _load_transmission_torrents(
        self,
        dl_name: str,
        instance: Any,
        mappings: List[Tuple[str, str]],
    ) -> List[TorrentRef]:
        """优先通过单次 Transmission RPC 批量拉取种子与文件清单（数千种子仅 ~1s）。"""
        trc = getattr(instance, "trc", None)
        if not trc and hasattr(instance, "reconnect"):
            instance.reconnect()
            trc = getattr(instance, "trc", None)

        raw_torrents: List[Any]
        used_bulk_rpc = False
        if trc is not None:
            raw_torrents = trc.get_torrents(
                arguments=[
                    "id", "hashString", "name", "downloadDir",
                    "addedDate", "doneDate", "files", "trackers",
                ]
            )
            used_bulk_rpc = True
        else:
            raw_torrents, err = instance.get_torrents()
            if err:
                raise RuntimeError(f"Transmission ({dl_name}) 查询种子列表失败")

        refs: List[TorrentRef] = []
        for t in raw_torrents or []:
            fields = getattr(t, "fields", None)
            if isinstance(fields, dict):
                tid = str(fields.get("id", getattr(t, "id", "")))
                infohash = str(fields.get("hashString") or getattr(t, "hashString", "") or "")
                name = str(fields.get("name") or getattr(t, "name", "") or "")
                save_path = str(fields.get("downloadDir") or getattr(t, "download_dir", "") or "")
                added_ts = to_timestamp(fields.get("addedDate"))
                done_ts = to_timestamp(fields.get("doneDate"))
                raw_files = fields.get("files") if used_bulk_rpc else None
                raw_trackers = fields.get("trackers") or []
                hosts = sorted({
                    extract_tracker_host(tr.get("announce", ""))
                    for tr in raw_trackers
                    if isinstance(tr, dict) and tr.get("announce")
                })
            else:
                tid = str(getattr(t, "id", ""))
                infohash = str(getattr(t, "hashString", "") or getattr(t, "hash_string", "") or "")
                name = str(getattr(t, "name", "") or "")
                save_path = str(getattr(t, "download_dir", "") or "")
                added_ts = to_timestamp(getattr(t, "added_date", None) or getattr(t, "date_added", None))
                done_ts = to_timestamp(getattr(t, "done_date", None) or getattr(t, "date_done", None))
                raw_files = None
                hosts = sorted({
                    extract_tracker_host(getattr(tr, "announce", ""))
                    for tr in (getattr(t, "trackers", None) or [])
                    if getattr(tr, "announce", "")
                })

            local_dd = apply_path_mapping(save_path, mappings)
            inodes: Set[Tuple[int, int]] = set()
            inode_paths: Dict[Tuple[int, int], List[str]] = defaultdict(list)
            file_paths: Set[str] = set()

            if raw_files is None:
                fetched = instance.get_files(tid=tid)
                if fetched is None:
                    raise RuntimeError(f"Transmission ({dl_name}) 读取种子 {tid} 文件清单失败")
                file_names = [str(getattr(f, "name", "") or "") for f in fetched]
            else:
                file_names = [str(f.get("name") or "") for f in raw_files if isinstance(f, dict)]

            for rel in file_names:
                if not rel:
                    continue
                fp = os.path.normpath(os.path.join(local_dd, rel))
                file_paths.add(fp)
                try:
                    st = os.stat(fp)
                    ik = (st.st_dev, st.st_ino)
                    inodes.add(ik)
                    inode_paths[ik].append(fp)
                except OSError:
                    continue

            refs.append(TorrentRef(
                downloader=dl_name,
                dl_type="transmission",
                tid=tid,
                infohash=infohash,
                name=name,
                save_path=save_path,
                local_save_path=local_dd,
                tracker_hosts=hosts,
                added_ts=added_ts,
                done_ts=done_ts,
                file_inodes=inodes,
                inode_paths=dict(inode_paths),
                file_paths=file_paths,
                file_count=len(file_names),
            ))
        return refs

    def _load_qb_torrents(
        self,
        dl_name: str,
        instance: Any,
        mappings: List[Tuple[str, str]],
    ) -> List[TorrentRef]:
        """读取 qBittorrent 全部种子及其文件 inode。"""
        raw_torrents, err = instance.get_torrents()
        if err:
            raise RuntimeError(f"qBittorrent ({dl_name}) 查询种子列表失败")

        refs: List[TorrentRef] = []
        for t in raw_torrents or []:
            h = str(t.get("hash") or "")
            if not h:
                continue
            save_path = str(t.get("save_path") or "").rstrip("/")
            local_sp = apply_path_mapping(save_path, mappings)
            files = instance.get_files(tid=h)
            if files is None:
                raise RuntimeError(f"qBittorrent ({dl_name}) 读取种子 {h[:10]} 文件清单失败")
            inodes: Set[Tuple[int, int]] = set()
            inode_paths: Dict[Tuple[int, int], List[str]] = defaultdict(list)
            file_paths: Set[str] = set()
            for f in files:
                rel = str(f.get("name") or "") if isinstance(f, dict) else str(getattr(f, "name", "") or "")
                if not rel:
                    continue
                fp = os.path.normpath(os.path.join(local_sp, rel))
                file_paths.add(fp)
                try:
                    st = os.stat(fp)
                    ik = (st.st_dev, st.st_ino)
                    inodes.add(ik)
                    inode_paths[ik].append(fp)
                except OSError:
                    continue
            tr_host = extract_tracker_host(str(t.get("tracker") or ""))
            refs.append(TorrentRef(
                downloader=dl_name,
                dl_type="qbittorrent",
                tid=h,
                infohash=h,
                name=str(t.get("name") or ""),
                save_path=save_path,
                local_save_path=local_sp,
                tracker_hosts=[tr_host] if tr_host else [],
                added_ts=to_timestamp(t.get("added_on")),
                done_ts=to_timestamp(t.get("completion_on")),
                file_inodes=inodes,
                inode_paths=dict(inode_paths),
                file_paths=file_paths,
                file_count=len(files),
            ))
        return refs

    def _collect_downloaders(
        self,
        mappings: List[Tuple[str, str]],
    ) -> Tuple[Dict[str, Tuple[str, Any]], List[TorrentRef]]:
        """加载目标下载器实例及全量种子索引；任一目标下载器不可用则抛错中止。"""
        services = DownloaderHelper().get_services() or {}
        selected = set(self._downloaders)
        instances: Dict[str, Tuple[str, Any]] = {}
        all_refs: List[TorrentRef] = []

        for name, info in services.items():
            if selected and name not in selected:
                continue
            dl_type = getattr(info, "type", "") or ""
            instance = getattr(info, "instance", None)
            if dl_type not in ("transmission", "qbittorrent") or instance is None:
                continue
            instances[name] = (dl_type, instance)
            if dl_type == "transmission":
                refs = self._load_transmission_torrents(name, instance, mappings)
            else:
                refs = self._load_qb_torrents(name, instance, mappings)
            logger.info("AutoWash：从 %s (%s) 加载 %d 个种子", name, dl_type, len(refs))
            all_refs.extend(refs)

        missing = [n for n in selected if n not in instances]
        if missing:
            raise RuntimeError(f"指定的下载器不可用或未启用：{', '.join(missing)}")
        if not instances:
            raise RuntimeError("未找到任何可用的 qBittorrent / Transmission 下载器")
        return instances, all_refs

    def run_task(self, force_notify: bool = False) -> Dict[str, Any]:
        """执行一次完整的洗版扫描（dry_run=False 时同步执行删除）。"""
        if not self._lock.acquire(blocking=False):
            logger.warning("AutoWash：上一次任务仍在运行，跳过本次触发")
            return {}
        try:
            return self._execute(force_notify=force_notify)
        finally:
            self._lock.release()

    def _execute(self, force_notify: bool = False) -> Dict[str, Any]:
        started = time.time()
        mode = "DRY-RUN" if self._dry_run else "APPLY"
        ts_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        allowed_src_dirs = parse_lines(self._allowed_src_dirs)
        exclude_dirs = parse_lines(self._exclude_dirs)
        library_dirs = parse_lines(self._library_dirs)
        mappings = parse_path_mappings(self._path_mappings)

        if not allowed_src_dirs or not library_dirs:
            msg = "未配置允许清理的源目录白名单或媒体库目录，已安全跳过。"
            logger.warning("AutoWash：%s", msg)
            report = {"timestamp": ts_str, "mode": mode, "error": msg, "summary": {}, "candidates": []}
            self.save_data("last_report", report)
            return report

        logger.info(
            "AutoWash：开始扫描 | mode=%s grace=%.1fh min_seed=%.1fd allow_disc=%s",
            mode, self._grace_hours, self._min_seed_days, self._allow_disc,
        )

        try:
            instances, all_torrents = self._collect_downloaders(mappings)
        except Exception as err:
            msg = f"下载器连接失败，为避免漏删辅种已中止：{err}"
            logger.error("AutoWash：%s", msg)
            report = {"timestamp": ts_str, "mode": mode, "error": msg, "summary": {}, "candidates": []}
            self.save_data("last_report", report)
            if self._notify:
                self.post_message(mtype=NotificationType.Plugin, title="【洗版自动清理】扫描中止", text=msg)
            return report

        inode_to_torrents: Dict[Tuple[int, int], List[TorrentRef]] = defaultdict(list)
        for tr in all_torrents:
            for ik in tr.file_inodes:
                inode_to_torrents[ik].append(tr)

        lib_inodes = scan_library_inodes(library_dirs)
        cands: List[WashCandidate] = []
        if self._wash_enabled:
            entries = self._load_history_entries()
            cands = discover_candidates(
                entries=entries,
                lib_inodes=lib_inodes,
                inode_to_torrents=inode_to_torrents,
                allowed_src_dirs=allowed_src_dirs,
                exclude_dirs=exclude_dirs,
                library_dirs=library_dirs,
                grace_hours=self._grace_hours,
                min_seed_days=self._min_seed_days,
                allow_disc=self._allow_disc,
            )

        by_action: Dict[str, List[WashCandidate]] = defaultdict(list)
        for c in cands:
            by_action[c.action].append(c)

        ready = by_action["READY"]
        ready_bytes = sum(c.old_size for c in ready)
        ready_unique_tors = count_unique_torrents(ready)
        elapsed = time.time() - started

        logger.info(
            "AutoWash：扫描完成 (%.2fs) | 种子=%d 活跃视频=%d | 候选=%d (READY=%d, %s, %d 唯一辅种 | 缓冲=%d | H&R=%d | 合集跳过=%d)",
            elapsed, len(all_torrents), len(lib_inodes), len(cands),
            len(ready), fmt_size(ready_bytes), ready_unique_tors,
            len(by_action["WAIT_GRACE"]), len(by_action["WAIT_HR"]), len(by_action["SKIP_PACK"]),
        )

        applied_records: List[Dict[str, Any]] = []
        removed_tor_keys: Set[Tuple[str, str]] = set()
        freed_bytes = 0

        if not self._dry_run and ready:
            to_process = select_atomic_groups(ready, self._max_groups)
            planned_tor_keys = {(t["downloader"], t["tid"]) for c in to_process for t in c.torrents}
            remaining_inodes: Set[Tuple[int, int]] = set()
            for tr in all_torrents:
                if (tr.downloader, tr.tid) not in planned_tor_keys:
                    remaining_inodes.update(tr.file_inodes)

            hist_oper = TransferHistoryOper() if self._clean_history else None
            for cand in to_process:
                per_dl_new: Dict[str, List[Any]] = defaultdict(list)
                for t in cand.torrents:
                    key = (t["downloader"], t["tid"])
                    if key in removed_tor_keys:
                        continue
                    dl_type, _ = instances[t["downloader"]]
                    per_dl_new[t["downloader"]].append(int(t["tid"]) if dl_type == "transmission" else t["tid"])

                tor_ok = True
                newly_removed_here = 0
                for dl_name, ids in per_dl_new.items():
                    _, inst = instances[dl_name]
                    try:
                        ok = inst.delete_torrents(delete_file=False, ids=ids)
                        if ok is False:
                            raise RuntimeError("delete_torrents 返回 False")
                        for tid_v in ids:
                            removed_tor_keys.add((dl_name, str(tid_v)))
                        newly_removed_here += len(ids)
                        logger.info("AutoWash：已移除 %s 的 %d 个种子 (%s)", dl_name, len(ids), cand.title)
                    except Exception as err:
                        logger.error("AutoWash：移除 %s 种子失败 (%s)，保留源文件：%s", dl_name, cand.title, err)
                        tor_ok = False
                        break

                if not tor_ok:
                    continue

                removed_files = delete_candidate_files(
                    cand=cand,
                    allowed_src_dirs=allowed_src_dirs,
                    exclude_dirs=exclude_dirs,
                    library_dirs=library_dirs,
                    remaining_torrent_inodes=remaining_inodes,
                    clean_library_sidecars=self._clean_library_sidecars,
                )
                if hist_oper is not None:
                    try:
                        hist_oper.delete(cand.history_id)
                    except Exception as err:
                        logger.warning("AutoWash：删除旧整理记录 %d 失败：%s", cand.history_id, err)

                freed_bytes += cand.old_size
                applied_records.append({
                    "time": ts_str,
                    "history_id": cand.history_id,
                    "title": cand.title,
                    "seasons": cand.seasons,
                    "episodes": cand.episodes,
                    "size": cand.old_size,
                    "old_src": cand.old_src,
                    "removed_torrents": newly_removed_here,
                    "removed_files_count": len(removed_files),
                })
                logger.info(
                    "AutoWash：已清理 %s %s%s (%s, 移除文件 %d 个)",
                    cand.title, cand.seasons, cand.episodes, fmt_size(cand.old_size), len(removed_files),
                )

            if applied_records:
                prev_hist = self.get_data("history") or []
                self.save_data("history", (applied_records + prev_hist)[:MAX_HISTORY_RECORDS])
                prev_stats = self.get_data("stats") or {}
                self.save_data("stats", {
                    "total_files": int(prev_stats.get("total_files", 0)) + len(applied_records),
                    "total_bytes": int(prev_stats.get("total_bytes", 0)) + freed_bytes,
                    "total_torrents": int(prev_stats.get("total_torrents", 0)) + len(removed_tor_keys),
                })

        # 实际执行后将已成功清理的条目从当前待清理列表剔除，便于详情页即时准确展示
        cleaned_ids = {rec["history_id"] for rec in applied_records}
        remaining_cands = [c for c in cands if c.history_id not in cleaned_ids]
        rem_summary: Dict[str, int] = defaultdict(int)
        for c in remaining_cands:
            rem_summary[c.action] += 1
        rem_ready = [c for c in remaining_cands if c.action == "READY"]

        orphan_report: Dict[str, Any] = {}
        if self._orphan_audit:
            active_seeded_inodes: Set[Tuple[int, int]] = set()
            for tr in all_torrents:
                if (tr.downloader, tr.tid) not in removed_tor_keys:
                    active_seeded_inodes.update(tr.file_inodes)
            orphan_report = scan_orphan_source_files(
                allowed_src_dirs=allowed_src_dirs,
                exclude_dirs=exclude_dirs,
                seeded_inodes=active_seeded_inodes,
                lib_inodes=lib_inodes,
                min_size_mb=self._orphan_min_size_mb,
            )
            logger.info(
                "AutoWash：整包未做种只读审计完成 | 未入库=%d 包 (%s) | 已入库=%d 包 (%s) | 阈值>=%gMB",
                orphan_report["unlinked_group_count"],
                fmt_size(orphan_report["unlinked_disk_bytes"]),
                orphan_report["linked_group_count"],
                fmt_size(orphan_report["linked_disk_bytes"]),
                self._orphan_min_size_mb,
            )

        elapsed = time.time() - started
        report = {
            "timestamp": ts_str,
            "mode": mode,
            "elapsed_sec": round(elapsed, 2),
            "torrent_count": len(all_torrents),
            "library_inode_count": len(lib_inodes),
            "grace_hours": self._grace_hours,
            "min_seed_days": self._min_seed_days,
            "summary": dict(rem_summary),
            "ready_total_bytes": sum(c.old_size for c in rem_ready),
            "ready_total_torrents": count_unique_torrents(rem_ready),
            "last_applied_count": len(applied_records),
            "last_applied_bytes": freed_bytes,
            "last_applied_torrents": len(removed_tor_keys),
            "candidates": [asdict(c) for c in remaining_cands],
            "orphan_audit": orphan_report,
        }
        self.save_data("last_report", report)

        self._send_notification(
            mode=mode,
            cands=cands,
            ready=ready,
            ready_bytes=ready_bytes,
            ready_unique_tors=ready_unique_tors,
            applied_records=applied_records,
            freed_bytes=freed_bytes,
            removed_tor_cnt=len(removed_tor_keys),
            force_notify=force_notify,
        )
        return report

    def _send_notification(
        self,
        mode: str,
        cands: List[WashCandidate],
        ready: List[WashCandidate],
        ready_bytes: int,
        ready_unique_tors: int,
        applied_records: List[Dict[str, Any]],
        freed_bytes: int,
        removed_tor_cnt: int,
        force_notify: bool,
    ) -> None:
        if not self._notify:
            return
        if not cands and not applied_records and not self._notify_empty:
            return

        fp_payload = json.dumps(
            [(c.action, c.history_id, c.old_src, len(c.torrents)) for c in cands],
            ensure_ascii=False,
        )
        fp = hashlib.sha256(f"{mode}:{fp_payload}".encode("utf-8")).hexdigest()[:16]
        last_fp = str(self.get_data("last_notify_fp") or "")
        if not force_notify and not applied_records and fp == last_fp:
            logger.debug("AutoWash：通知指纹未变 (%s)，跳过重复推送", fp)
            return

        if applied_records:
            title = f"【洗版自动清理】已清理 {len(applied_records)} 项（{fmt_size(freed_bytes)} / {removed_tor_cnt} 种）"
            lines = [
                f"• {r['title']}{' ' + r['seasons'] + r['episodes'] if (r['seasons'] or r['episodes']) else ''} · {fmt_size(r['size'])}"
                for r in applied_records[:12]
            ]
            if len(applied_records) > 12:
                lines.append(f"... 共清理 {len(applied_records)} 项")
            skipped = [c for c in cands if c.action != "READY"]
            if skipped:
                lines.append(f"\n另有 {len(skipped)} 项处于缓冲/H&R/合集跳过状态，详见插件详情页。")
        elif cands:
            title = f"【洗版清理预览】待清理 {len(ready)} 项（{fmt_size(ready_bytes)} / {ready_unique_tors} 种）"
            lines = []
            for c in cands[:12]:
                label = ACTION_META.get(c.action, (c.action, ""))[0]
                ep = f" {c.seasons}{c.episodes}" if (c.seasons or c.episodes) else ""
                lines.append(f"• [{label}] {c.title}{ep} · {fmt_size(c.old_size)} · {len(c.torrents)}种")
            if len(cands) > 12:
                lines.append(f"... 共 {len(cands)} 项，详见插件详情页")
        else:
            title = f"【洗版自动清理】无待清理项（{mode}）"
            lines = ["当前媒体库无被新版替换的旧版源文件。"]

        self.post_message(
            mtype=NotificationType.Plugin,
            title=title,
            text="\n".join(lines),
        )
        self.save_data("last_notify_fp", fp)
