"""Token 记账本：记录每个会话每轮请求的真实 prompt token、缓存命中、上下文载入与工具定义占用估算。

数据视图（插件页 views/inspector）：
- 概览：真实 prompt/completion token、缓存命中(A)、耗时、分段估算、工具明细
- 上下文载入：会话存储历史 vs 本轮载入上下文(B)
- 存储状态：本插件记录缓存情况(C)
- 偷偷用的：主库 chat_request_stats 里本插件没记下来的调用(D)
"""

import inspect
import json
import re
import sqlite3
import time
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star, StarTools, register

PLUGIN_NAME = "astrbot_plugin_context_inspector"
PENDING_KEY = "_context_inspector_pending"
START_KEY = "_context_inspector_start"
HISTORY_VIEW_LIMIT = 200  # 单次接口返回的流水条数上限
HISTORY_HARD_CAP = 100000  # 流水绝对上限（磁盘保险丝，一般碰不到）
RANK_LIMIT = 200  # 会话/用户消耗榜最多返回多少条（界面自己滚动）
SHADOW_DAYS_MAX = 365  # 偷偷用的最多回溯多少天


# ---------- 通用小工具 ----------


async def _maybe_await(value: Any) -> Any:
    """兼容同步/异步的 AstrBot 管理器接口。"""
    if inspect.isawaitable(value):
        return await value
    return value


def _query_get(name: str, default=None):
    """从当前 Web API 请求里取 query 参数；无请求环境下（如单测）返回默认值。"""
    try:
        from astrbot.api.web import request

        return request.query.get(name, default)
    except Exception:
        try:
            from quart import request as qrequest

            return qrequest.args.get(name, default)
        except Exception:
            return default


async def _read_json_body() -> dict:
    """读取 POST JSON 请求体；兼容新版 astrbot.api.web 与旧版 quart。"""
    payload: Any = {}
    try:
        from astrbot.api.web import request

        payload = await request.json(default={})
    except Exception:
        try:
            from quart import request as qrequest

            payload = await qrequest.get_json(force=True, silent=True) or {}
        except Exception:
            payload = {}
    return payload if isinstance(payload, dict) else {}


def _text_of(content: Any) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, dict):
                parts.append(str(item.get("text") or item.get("content") or ""))
            else:
                parts.append(str(getattr(item, "text", "") or ""))
        return "".join(parts)
    return str(content)


def _msg_text(msg: Any) -> str:
    if isinstance(msg, dict):
        return _text_of(msg.get("content"))
    return _text_of(getattr(msg, "content", None))


def _est_tokens(text: str) -> int:
    """粗略估算 token 数：CJK 约 0.9 token/字，其他约 1/3.6 token/字符。"""
    if not text:
        return 0
    cjk = 0
    for ch in text:
        code = ord(ch)
        if 0x4E00 <= code <= 0x9FFF or 0x3000 <= code <= 0x303F or 0xFF00 <= code <= 0xFFEF:
            cjk += 1
    other = max(0, len(text) - cjk)
    return int(cjk * 0.9 + other / 3.6) + 1


def _plugin_folder_from_module(module_path: str) -> str:
    """从 handler 模块路径里认出插件目录名（data.plugins.<目录>.xxx）。"""
    parts = [p for p in str(module_path or "").split(".") if p]
    if not parts:
        return ""
    if "plugins" in parts:
        i = parts.index("plugins")
        if i + 1 < len(parts):
            return parts[i + 1]
    display_names = _plugin_display_names()
    for part in parts:
        if display_names.get(part):
            return part
    return ""


def _tool_source(name: str, module_path: str = "") -> str:
    if name.startswith("mcp__"):
        server = name.split("__")[1] if name.count("__") >= 2 else ""
        return f"MCP · {server}" if server else "MCP 工具"
    if name in ("send_message_to_user", "future_task"):
        return "AstrBot 主动型能力"
    if name.startswith("astrbot_"):
        return "AstrBot 电脑能力"
    if name == "breeze_blue_tts":
        return "Breeze Blue 语音"
    folder = _plugin_folder_from_module(module_path)
    if folder:
        display = _plugin_display_names().get(folder)
        if display:
            return display
    if str(module_path or "").startswith("astrbot."):
        return "AstrBot 内置"
    if name in ("send_meme", "preview_memes", "search_memes"):
        return "表情包管理器"
    return "其他插件"


def _tool_schema(tool: Any) -> dict:
    params = getattr(tool, "parameters", None)
    if params is None:
        params = {}
    try:
        params = json.loads(json.dumps(params, ensure_ascii=False, default=str))
    except Exception:
        params = {"_raw": str(params)}
    return {
        "name": str(getattr(tool, "name", "") or ""),
        "description": str(getattr(tool, "description", "") or ""),
        "parameters": params,
    }


def _pick(obj: Any, *names: str) -> int | None:
    """从 dict / 任意对象中取第一个可转 int 的字段。"""
    for name in names:
        value = obj.get(name) if isinstance(obj, dict) else getattr(obj, name, None)
        if value is None:
            continue
        try:
            return int(value)
        except (TypeError, ValueError):
            continue
    return None


def _get(obj: Any, name: str) -> Any:
    return obj.get(name) if isinstance(obj, dict) else getattr(obj, name, None)


# ---------- 会话分类：群聊 / 私聊 / 用户 ----------


def _group_id_from_umo(umo: str) -> str:
    """从 unified_msg_origin 里尽力抠出群号（旧记录没有 group_id 时的兑底）。"""
    tail = (umo or "").rsplit(":", 1)[-1].strip()
    if tail.isdigit():
        return tail
    if "_" in tail and tail.replace("_", "").isdigit():
        return tail.split("_")[-1]
    return ""


def _infer_chat_type(obj: Any) -> str:
    """推断会话类型：group / private / unknown（兼容旧记录没有 chat_type 的情况）。"""
    ct = str(_get(obj, "chat_type") or "")
    if ct in ("group", "private", "unknown"):
        return ct
    if str(_get(obj, "group_id") or ""):
        return "group"
    umo = str(_get(obj, "umo") or "").lower()
    if any(k in umo for k in ("group", "guild", "channel")):
        return "group"
    if any(k in umo for k in ("private", "friend", "c2c", "direct", "dm")):
        return "private"
    return "unknown"


def _normalize_record(obj: dict) -> dict:
    """补齐分类字段（旧记录兼容）：chat_type / group_id / sender_name / session_label。

    - chat_type：群聊 / 私聊 / 未知
    - sender_name：这轮消息的发送者（用户维度）
    - session_label：会话展示名，群聊显示「群 <群号>」，私聊显示对方昵称
    """
    chat_type = _infer_chat_type(obj)
    obj["chat_type"] = chat_type
    sender_name = str(obj.get("sender_name") or obj.get("display") or "")
    if not obj.get("sender_name"):
        obj["sender_name"] = sender_name
    group_id = str(obj.get("group_id") or "")
    if chat_type == "group" and not group_id:
        group_id = _group_id_from_umo(str(obj.get("umo") or ""))
    if not obj.get("group_id"):
        obj["group_id"] = group_id
    if not obj.get("session_label"):
        if chat_type == "group":
            obj["session_label"] = f"群 {group_id}" if group_id else str(obj.get("display") or obj.get("umo") or "")
        else:
            obj["session_label"] = str(obj.get("display") or obj.get("umo") or "")
    return obj


# ---------- A：缓存命中 / 未命中 ----------


def _collect_cache(usage: Any) -> dict | None:
    """从 usage 中提取 prompt 缓存命中信息（OpenAI / DeepSeek / Anthropic 等口径）。"""
    if usage is None:
        return None

    cached = None
    for details_name in ("prompt_tokens_details", "input_tokens_details", "prompt_tokens_detail"):
        details = _get(usage, details_name)
        if details is not None:
            cached = _pick(details, "cached_tokens", "cache_read_input_tokens", "cache_read_tokens")
            if cached is not None:
                break
    if cached is None:
        cached = _pick(usage, "cached_tokens", "prompt_cache_hit_tokens", "cache_read_input_tokens", "cache_read_tokens")
    hit = _pick(usage, "prompt_cache_hit_tokens", "cache_read_input_tokens")
    if cached is None:
        cached = hit

    prompt = _pick(usage, "prompt_tokens", "input_tokens", "prompt_token_count")
    miss = _pick(usage, "prompt_cache_miss_tokens")

    uncached = None
    if prompt is not None and cached is not None:
        uncached = max(prompt - cached, 0)
    elif miss is not None:
        uncached = miss

    if cached is None and uncached is None:
        return None

    total = (cached or 0) + (uncached or 0)
    hit_rate = round(cached / total, 4) if (cached is not None and total > 0) else None
    return {
        "cached_tokens": cached,
        "uncached_tokens": uncached,
        "hit_rate": hit_rate,
    }


def _collect_usage(resp: Any) -> dict | None:
    """从 LLM 响应中提取真实用量：prompt/completion + 缓存命中(A)。"""
    candidates = [
        getattr(resp, "usage", None),
        getattr(getattr(resp, "raw_completion", None), "usage", None),
        getattr(resp, "raw_completion", None),
    ]
    for usage in candidates:
        if usage is None:
            continue
        prompt = _pick(usage, "prompt_tokens", "input_tokens", "prompt_token_count")
        completion = _pick(usage, "completion_tokens", "output_tokens", "completion_token_count")
        cache = _collect_cache(usage)
        if prompt is not None or completion is not None or cache is not None:
            result = {"prompt_tokens": prompt, "completion_tokens": completion}
            result.update(cache or {"cached_tokens": None, "uncached_tokens": None, "hit_rate": None})
            return result
    return None


# ---------- B：历史存储 vs 载入 ----------


def _history_stats(raw: Any) -> dict:
    """解析 Conversation.history（JSON 字符串），统计存储的条数/字符/token。"""
    data: Any = raw
    if isinstance(raw, str):
        try:
            data = json.loads(raw) if raw.strip() else []
        except Exception:
            # 不是 JSON：按纯文本兜底
            return {"stored_messages": 1 if raw else 0, "stored_tokens": _est_tokens(raw), "stored_chars": len(raw)}
    if isinstance(data, dict):
        data = data.get("history") or data.get("messages") or []
    if not isinstance(data, list):
        return {"stored_messages": 0, "stored_tokens": 0, "stored_chars": 0}
    tokens = 0
    chars = 0
    for msg in data:
        text = _msg_text(msg)
        chars += len(text)
        tokens += _est_tokens(text)
    return {"stored_messages": len(data), "stored_tokens": tokens, "stored_chars": chars}


# ---------- C：插件自身记录缓存 ----------


def _resolve_data_dir() -> Path:
    try:
        if StarTools is not None:
            return Path(StarTools.get_data_dir(PLUGIN_NAME))
    except Exception:
        pass
    try:
        from astrbot.api.util import get_astrbot_plugin_data_path

        return Path(get_astrbot_plugin_data_path()) / PLUGIN_NAME
    except Exception:
        pass
    return Path(__file__).parent / "data"


# ---------- D：主库暗账（chat_request_stats，只读） ----------


def _resolve_db_path() -> Path | None:
    """定位 AstrBot 主库 data_v4.db；找不到返回 None。"""
    candidates: list[Path] = []
    try:
        from astrbot.core.config.default import DB_PATH

        candidates.append(Path(DB_PATH))
    except Exception:
        pass
    try:
        from astrbot.api.util import get_astrbot_data_path

        candidates.append(Path(get_astrbot_data_path()) / "data_v4.db")
    except Exception:
        pass
    for path in candidates:
        try:
            if path.is_file():
                return path
        except OSError:
            continue
    return None


def _open_readonly(db_path: Path) -> sqlite3.Connection:
    """只读打开主库：优先 mode=ro；WAL 库在 -shm 缺失时退回到 query_only 连接。"""
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True, timeout=10)
        conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        return conn
    except Exception:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    conn = sqlite3.connect(str(db_path), timeout=10)
    try:
        conn.execute("PRAGMA query_only=ON")
    except Exception:
        pass
    return conn


_PLUGIN_NAME_CACHE: dict[str, Any] = {"at": 0.0, "map": {}}


def _plugins_dir() -> Path | None:
    """AstrBot 插件目录（data/plugins）。"""
    try:
        from astrbot.core.utils.astrbot_path import get_astrbot_plugin_path

        return Path(get_astrbot_plugin_path())
    except Exception:
        pass
    try:
        from astrbot.api.util import get_astrbot_data_path

        return Path(get_astrbot_data_path()) / "plugins"
    except Exception:
        return None


def _yaml_scalar(text: str, key: str) -> str:
    """从 metadata.yaml 里取一个单行标量（够用就行，不引 yaml 依赖）。"""
    m = re.search(rf"^{re.escape(key)}\s*:\s*(.+?)\s*$", text, re.MULTILINE)
    if not m:
        return ""
    val = m.group(1).strip()
    if len(val) >= 2 and val[0] in "'\"" and val[-1] == val[0]:
        val = val[1:-1]
    return val


def _plugin_display_names() -> dict[str, str]:
    """插件目录名 → 插件页显示的 display_name；60 秒缓存，避免每次请求都扫目录。"""
    now = time.time()
    if now - float(_PLUGIN_NAME_CACHE["at"]) < 60:
        return _PLUGIN_NAME_CACHE["map"]  # type: ignore[return-value]
    names: dict[str, str] = {}
    base = _plugins_dir()
    if base is not None and base.is_dir():
        try:
            for folder in base.iterdir():
                meta = folder / "metadata.yaml"
                if not folder.is_dir() or not meta.is_file():
                    continue
                try:
                    text = meta.read_text(encoding="utf-8")
                except OSError:
                    continue
                display = _yaml_scalar(text, "display_name")
                if display:
                    names[folder.name] = display
        except OSError:
            pass
    _PLUGIN_NAME_CACHE["at"] = now
    _PLUGIN_NAME_CACHE["map"] = names
    return names


def _utc_to_local_date(ts: Any) -> str:
    """chat_request_stats.created_at 存的是 UTC 字符串，转成本地自然日。"""
    text = str(ts or "").strip()
    if len(text) < 10:
        return ""
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return text[:10]
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone().strftime("%Y-%m-%d")


def _local_since_utc(days: int) -> tuple[datetime, str]:
    """返回（本地起点 datetime, 用于 SQL 比较的 UTC 字符串）。"""
    now_local = datetime.now()
    since_local = (now_local - timedelta(days=max(0, days - 1))).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return since_local, since_local.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


@register(
    name=PLUGIN_NAME,
    desc="查看每个会话当前上下文占用、prompt 缓存命中、上下文载入、各工具定义 token 估算，以及主库里那些没记到的调用（偷偷用的）",
    author="local",
    version="1.3.6",
)
class ContextInspectorPlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config
        data_dir = _resolve_data_dir()
        self._file = Path(data_dir) / "records.json"
        self._meta_file = Path(data_dir) / "meta.json"
        self._history_file = Path(data_dir) / "history.jsonl"
        self._records: OrderedDict[str, dict] = OrderedDict()
        self._dropped_total = 0
        self._saved_at = ""
        self._history_count = 0
        self._load()
        self._register_web_apis()

    # ---------- 配置与持久化 ----------

    def _max_records(self) -> int:
        try:
            return max(5, int(self.config.get("max_records", 50)))
        except (TypeError, ValueError):
            return 50

    def _history_keep_days(self) -> int:
        """流水保留天数（按自然日滚动，最旧的整天先删）；0 表示不记录流水。"""
        try:
            return max(0, min(365, int(self.config.get("history_keep_days", 30))))
        except (TypeError, ValueError):
            return 30

    @staticmethod
    def _entry_date(line: str) -> str | None:
        """从流水行里取 YYYY-MM-DD 日期；取不到返回 None（保留该行）。"""
        try:
            obj = json.loads(line)
            ts = str(obj.get("updated_at", "") or "")
            return ts[:10] if len(ts) >= 10 and ts[4] == "-" else None
        except Exception:
            return None

    @classmethod
    def _trim_lines(cls, lines: list[str], keep_days: int) -> list[str]:
        """按自然日裁剪：保留今天及往前 keep_days-1 天，最旧的整天整天删。"""
        if keep_days <= 0:
            return []
        cutoff = time.strftime("%Y-%m-%d", time.localtime(time.time() - (keep_days - 1) * 86400))
        kept = [ln for ln in lines if (d := cls._entry_date(ln)) is None or d >= cutoff]
        if len(kept) > HISTORY_HARD_CAP:
            kept = kept[-HISTORY_HARD_CAP:]
        return kept

    def _load(self) -> None:
        # 顺序敏感：先恢复累计统计，再读记录做超限淘汰，
        # 否则淘汰计数会被 meta 里的旧值覆盖（丢弃数被吞）
        try:
            if self._meta_file.is_file():
                meta = json.loads(self._meta_file.read_text(encoding="utf-8"))
                if isinstance(meta, dict):
                    self._dropped_total = int(meta.get("dropped_total", 0) or 0)
                    self._saved_at = str(meta.get("saved_at", "") or "")
        except Exception as e:
            logger.warning(f"[context_inspector] 读取元数据失败: {e}")
        try:
            if self._history_file.is_file():
                lines = [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
            else:
                lines = []
            kept = self._trim_lines(lines, self._history_keep_days())
            if self._history_file.is_file() or kept:
                self._history_file.write_text("\n".join(kept) + ("\n" if kept else ""), encoding="utf-8")
            self._history_count = len(kept)
        except Exception as e:
            logger.warning(f"[context_inspector] 读取流水失败: {e}")
        try:
            if self._file.is_file():
                rows = json.loads(self._file.read_text(encoding="utf-8"))
                if isinstance(rows, list):
                    for row in rows:
                        if isinstance(row, dict) and row.get("umo"):
                            self._records[row["umo"]] = row
            # 配置调小后旧文件可能超限：按淘汰规则收尾并计数
            while len(self._records) > self._max_records():
                self._records.popitem()
                self._dropped_total += 1
        except Exception as e:
            logger.warning(f"[context_inspector] 读取记录失败: {e}")

    def _save(self) -> None:
        try:
            self._file.parent.mkdir(parents=True, exist_ok=True)
            rows = list(self._records.values())[: self._max_records()]
            self._file.write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")
            self._saved_at = time.strftime("%Y-%m-%d %H:%M:%S")
            meta = {"dropped_total": self._dropped_total, "saved_at": self._saved_at}
            self._meta_file.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
        except Exception as e:
            logger.warning(f"[context_inspector] 保存记录失败: {e}")

    def _history_append(self, record: dict) -> None:
        """每次模型运行完成后追加一条流水（JSONL 追加写，不重写整文件）。"""
        keep_days = self._history_keep_days()
        if keep_days <= 0:
            return
        try:
            self._history_file.parent.mkdir(parents=True, exist_ok=True)
            with self._history_file.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
            self._history_count += 1
            # 轻量检查：只有最早一条过期/超限时才全量重写
            need_trim = self._history_count > HISTORY_HARD_CAP
            if not need_trim:
                try:
                    with self._history_file.open("r", encoding="utf-8") as f:
                        first = f.readline()
                    if first.strip():
                        cutoff = time.strftime("%Y-%m-%d", time.localtime(time.time() - (keep_days - 1) * 86400))
                        d = self._entry_date(first)
                        need_trim = d is not None and d < cutoff
                except OSError:
                    need_trim = True
            if need_trim:
                lines = [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                kept = self._trim_lines(lines, keep_days)
                self._history_file.write_text("\n".join(kept) + ("\n" if kept else ""), encoding="utf-8")
                self._history_count = len(kept)
        except Exception as e:
            logger.warning(f"[context_inspector] 写入流水失败: {e}")

    # ---------- Web API（插件页通过 bridge 调用） ----------

    def _register_web_apis(self) -> None:
        routes = (
            ("records", self.api_records, ["GET"], "读取各会话上下文占用"),
            ("storage", self.api_storage, ["GET"], "读取插件记录缓存状态"),
            ("history", self.api_history, ["GET"], "读取运行流水（支持 date 参数按天查看）"),
            ("usage", self.api_usage, ["GET"], "读取 token 使用情况（按天/会话/用户聚合）"),
            ("shadow", self.api_shadow, ["GET"], "读取主库暗账（插件自发 / 无会话 / 工具循环调用）"),
            ("session", self.api_session, ["GET"], "读取单个会话详情（最近请求快照 + 运行流水）"),
            ("settings", self.api_settings, ["POST"], "保存流水保留天数"),
            ("clear", self.api_clear, ["POST"], "清空记录"),
        )
        for endpoint, handler, methods, description in routes:
            self.context.register_web_api(f"/{PLUGIN_NAME}/{endpoint}", handler, methods, description)

    async def api_records(self) -> dict:
        rows = sorted(
            (_normalize_record(r) for r in self._records.values()),
            key=lambda r: r.get("updated_at", ""),
            reverse=True,
        )
        return {"status": "ok", "data": rows}

    async def api_storage(self) -> dict:
        try:
            file_bytes = self._file.stat().st_size if self._file.is_file() else 0
        except OSError:
            file_bytes = 0
        # 记录体积统计：单条真实序列化大小（与落盘格式一致，indent=1）
        sizes = [len(json.dumps(r, ensure_ascii=False, indent=1).encode("utf-8")) for r in self._records.values()]
        legacy = sum(1 for r in self._records.values() if "ctx_load" not in r)
        count = len(self._records)
        avg = (sum(sizes) // count) if count else 0
        try:
            history_bytes = self._history_file.stat().st_size if self._history_file.is_file() else 0
        except OSError:
            history_bytes = 0
        return {
            "status": "ok",
            "data": {
                "count": count,
                "max_records": self._max_records(),
                "dropped_total": self._dropped_total,
                "file_bytes": file_bytes,
                "saved_at": self._saved_at,
                "record_bytes_avg": avg,
                "record_bytes_max": max(sizes) if sizes else 0,
                "projected_max_bytes": avg * self._max_records(),
                "legacy_count": legacy,
                "fresh_count": count - legacy,
                "history_count": self._history_count,
                "history_keep_days": self._history_keep_days(),
                "history_bytes": history_bytes,
            },
        }

    async def api_history(self) -> dict:
        """按天分组返回流水：days 为日期与分类统计，entries 为选中那天的条目（最新在前）。

        支持 chat_type 查询参数（group / private / unknown），服务端过滤后再取前 200 条。
        """
        lines: list[str] = []
        try:
            if self._history_file.is_file():
                lines = [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
        except Exception as e:
            logger.warning(f"[context_inspector] 读取流水失败: {e}")

        # 每行只需解析一次：日期 + 会话分类（群聊/私聊/未知）
        by_date: dict[str, list[tuple[str, str]]] = {}
        for ln in lines:
            obj: dict = {}
            try:
                parsed = json.loads(ln)
                if isinstance(parsed, dict):
                    obj = parsed
            except Exception:
                obj = {}
            d = str(obj.get("updated_at", "") or "")
            d = (d[:10] if len(d) >= 10 and d[4] == "-" else None) or "未知日期"
            by_date.setdefault(d, []).append((ln, _infer_chat_type(obj)))

        days = []
        for d, rows in sorted(by_date.items(), reverse=True):
            counts = {"group": 0, "private": 0, "unknown": 0}
            for _, ct in rows:
                counts[ct] = counts.get(ct, 0) + 1
            days.append(
                {
                    "date": d,
                    "count": len(rows),
                    "group_count": counts["group"],
                    "private_count": counts["private"],
                    "unknown_count": counts["unknown"],
                }
            )

        wanted = _query_get("date")
        if not wanted or wanted not in by_date:
            wanted = days[0]["date"] if days else None

        chat_type = str(_query_get("chat_type") or "all")
        if chat_type not in ("all", "group", "private", "unknown"):
            chat_type = "all"

        entries = []
        session_counts: dict[str, int] = {}
        selected_counts = {"count": 0, "group_count": 0, "private_count": 0, "unknown_count": 0}
        truncated = False
        if wanted:
            for day in days:
                if day["date"] == wanted:
                    selected_counts = {
                        "count": day["count"],
                        "group_count": day["group_count"],
                        "private_count": day["private_count"],
                        "unknown_count": day["unknown_count"],
                    }
                    break
            rows = by_date[wanted]
            if chat_type != "all":
                rows = [(ln, ct) for ln, ct in rows if ct == chat_type]
            # 每个会话这一天的真实条数：先按全量统计，再截断返回的明细。
            # 否则左栏条数会被 200 条上限截断，和右栏「该会话 N 次运行」对不上。
            for line, _ in rows:
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                umo = str(obj.get("umo") or "")
                if umo:
                    session_counts[umo] = session_counts.get(umo, 0) + 1
            truncated = len(rows) > HISTORY_VIEW_LIMIT
            for line, _ in rows[-HISTORY_VIEW_LIMIT:][::-1]:
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                if isinstance(obj, dict):
                    entries.append(_normalize_record(obj))

        entry_sizes = [len(json.dumps(e, ensure_ascii=False).encode("utf-8")) for e in entries]
        entry_avg = (sum(entry_sizes) // len(entry_sizes)) if entry_sizes else 0
        try:
            history_bytes = self._history_file.stat().st_size if self._history_file.is_file() else 0
        except OSError:
            history_bytes = 0
        return {
            "status": "ok",
            "data": {
                "days": days,
                "selected": wanted,
                "selected_counts": selected_counts,
                "chat_type": chat_type,
                "entries": entries,
                "session_counts": session_counts,
                "truncated": truncated,
                "view_limit": HISTORY_VIEW_LIMIT,
                "total": self._history_count,
                "keep_days": self._history_keep_days(),
                "history_bytes": history_bytes,
                "entry_bytes_avg": entry_avg,
            },
        }

    async def api_usage(self) -> dict:
        """token 使用情况：把运行流水按 天 / 会话 / 用户 聚合。

        支持两个查询参数：
        - umo：只聚合某个会话的流水（供会话走势图 / 会话活跃时段用）
        - date：只聚合某一天（YYYY-MM-DD），供「运行流水」页跟随当前选中的日期
        口径：优先用模型返回的实际用量（actual），模型没返回时用估算值兜底；
        estimated_runs 是走了估算兜底的运行条数，供界面标注口径。
        """
        only_umo = str(_query_get("umo") or "")
        only_date = str(_query_get("date") or "")
        if len(only_date) != 10 or only_date[4] != "-":
            only_date = ""
        lines: list[str] = []
        try:
            if self._history_file.is_file():
                lines = [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
        except Exception as e:
            logger.warning(f"[context_inspector] 读取流水失败: {e}")
        if only_umo or only_date:
            kept = []
            for ln in lines:
                try:
                    obj = json.loads(ln)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                if only_umo and str(obj.get("umo") or "") != only_umo:
                    continue
                if only_date and str(obj.get("updated_at") or "")[:10] != only_date:
                    continue
                kept.append(ln)
            lines = kept

        by_day: dict[str, dict] = {}
        by_session: dict[str, dict] = {}
        by_user: dict[str, dict] = {}
        hours = [0] * 24
        totals = {
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "cached_tokens": 0,
            "uncached_tokens": 0,
            "runs": 0,
            "estimated_runs": 0,
        }

        def _bump(bucket: dict, key: str, prompt: int, completion: int, cached: int | None, uncached: int | None) -> None:
            row = bucket.setdefault(
                key,
                {
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                    "uncached_tokens": 0,
                    "runs": 0,
                },
            )
            row["prompt_tokens"] += prompt
            row["completion_tokens"] += completion
            row["cached_tokens"] += cached or 0
            row["uncached_tokens"] += uncached or 0
            row["runs"] += 1

        for ln in lines:
            try:
                obj = json.loads(ln)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            actual = obj.get("actual") or {}
            prompt = _pick(actual, "prompt_tokens")
            completion = _pick(actual, "completion_tokens")
            estimated = False
            if prompt is None:
                est = obj.get("estimate") or {}
                prompt = _pick(est, "total") or 0
                estimated = True
            completion = completion or 0
            cache = obj.get("cache") or {}
            cached = _pick(cache, "cached_tokens")
            uncached = _pick(cache, "uncached_tokens")

            ts = str(obj.get("updated_at", "") or "")
            date = (ts[:10] if len(ts) >= 10 and ts[4] == "-" else None) or "未知日期"
            _bump(by_day, date, prompt, completion, cached, uncached)
            hour = ts[11:13] if len(ts) >= 13 else ""
            if hour.isdigit() and 0 <= int(hour) <= 23:
                hours[int(hour)] += 1

            norm = _normalize_record(obj)
            _bump(
                by_session,
                norm["umo"],
                prompt,
                completion,
                cached,
                uncached,
            )
            by_session[norm["umo"]].update(
                {
                    "session_label": norm["session_label"],
                    "chat_type": norm["chat_type"],
                    "platform": str(obj.get("platform", "") or ""),
                }
            )

            user = str(obj.get("sender_name") or obj.get("display") or obj.get("sender_id") or "未知用户")
            _bump(by_user, user, prompt, completion, cached, uncached)

            totals["prompt_tokens"] += prompt
            totals["completion_tokens"] += completion
            totals["cached_tokens"] += cached or 0
            totals["uncached_tokens"] += uncached or 0
            totals["runs"] += 1
            if estimated:
                totals["estimated_runs"] += 1

        days = []
        for d in sorted(by_day.keys()):
            days.append({"date": d, **by_day[d]})

        def _rank(bucket: dict, key_name: str, limit: int) -> tuple[list[dict], int]:
            rows = [{key_name: key, **val} for key, val in bucket.items()]
            rows.sort(key=lambda r: r["prompt_tokens"] + r["completion_tokens"], reverse=True)
            # 返回前 limit 条，同时给出总数：界面据此提示「还有多少没显示」
            return rows[:limit], len(rows)

        top_sessions, session_total = _rank(by_session, "umo", RANK_LIMIT)
        top_users, user_total = _rank(by_user, "user", RANK_LIMIT)

        return {
            "status": "ok",
            "data": {
                "days": days,
                "top_sessions": top_sessions,
                "top_users": top_users,
                "session_total": session_total,
                "user_total": user_total,
                "rank_limit": RANK_LIMIT,
                "totals": totals,
                "hours": hours,
            },
        }

    async def api_shadow(self) -> dict:
        """暗账：主库 chat_request_stats 里、本插件没记下来的那部分模型调用。

        分类：
        - plugin：plugin_id 有值（从绫、鱼的心这类插件自己发的请求）
        - nosession：plugin_id 为空且 umo 为空（后台无会话调用）
        - chat：其余主链路调用（含工具调用循环的中间轮，本插件只记最后一轮）

        暗账 = 主库合计 − 本插件流水合计；其中工具循环中间轮 = chat − 本插件流水。
        主库只读打开；created_at 是 UTC，按本地自然日归集（与仪表盘口径一致）。
        """
        try:
            days = int(_query_get("days") or 0)
        except (TypeError, ValueError):
            days = 0
        keep_days = self._history_keep_days()
        if days <= 0:
            days = keep_days if keep_days > 0 else 30
        days = max(1, min(SHADOW_DAYS_MAX, days))

        since_local, since_utc = _local_since_utc(days)
        since_date = since_local.strftime("%Y-%m-%d")

        # 本插件侧：按天汇总流水（口径同 usage：实际用量优先，缺失按估算兜底）
        insp_by_day: dict[str, dict] = {}
        insp_tokens = 0
        insp_runs = 0
        insp_estimated = 0
        try:
            lines = (
                [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                if self._history_file.is_file()
                else []
            )
        except Exception as e:
            logger.warning(f"[context_inspector] 读取流水失败: {e}")
            lines = []
        for ln in lines:
            try:
                obj = json.loads(ln)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            date = str(obj.get("updated_at") or "")[:10]
            if len(date) != 10 or date < since_date:
                continue
            actual = obj.get("actual") or {}
            prompt = _pick(actual, "prompt_tokens")
            completion = _pick(actual, "completion_tokens") or 0
            estimated = False
            if prompt is None:
                prompt = _pick(obj.get("estimate") or {}, "total") or 0
                estimated = True
            total = prompt + completion
            row = insp_by_day.setdefault(date, {"tokens": 0, "runs": 0})
            row["tokens"] += total
            row["runs"] += 1
            insp_tokens += total
            insp_runs += 1
            if estimated:
                insp_estimated += 1

        inspector = {"tokens": insp_tokens, "runs": insp_runs, "estimated_runs": insp_estimated}
        base = {
            "available": False,
            "reason": "",
            "days": days,
            "since": since_date,
            "history_keep_days": keep_days,
            "history_enabled": keep_days > 0,
            "inspector": inspector,
        }

        db_path = _resolve_db_path()
        if db_path is None:
            return {"status": "ok", "data": {**base, "reason": "找不到 AstrBot 主库 data_v4.db"}}

        try:
            conn = _open_readonly(db_path)
            try:
                rows = conn.execute(
                    "SELECT created_at, provider_model, umo, plugin_id, status,"
                    " token_input_other, token_input_cached, token_output"
                    " FROM chat_request_stats WHERE created_at >= ?",
                    (since_utc,),
                ).fetchall()
            finally:
                conn.close()
        except Exception as e:
            logger.warning(f"[context_inspector] 读取主库暗账失败: {e}")
            return {"status": "ok", "data": {**base, "reason": f"读取主库失败：{e}"}}

        totals = {
            "db_tokens": 0,
            "db_calls": 0,
            "chat_tokens": 0,
            "chat_calls": 0,
            "plugin_tokens": 0,
            "plugin_calls": 0,
            "nosession_tokens": 0,
            "nosession_calls": 0,
            "input_tokens": 0,
            "cached_tokens": 0,
            "output_tokens": 0,
            "failed_calls": 0,
        }
        by_day: dict[str, dict] = {}
        by_source: dict[str, dict] = {}
        by_model: dict[str, dict] = {}

        for created_at, model, umo, plugin_id, status, tin_other, tin_cached, tout in rows:
            date = _utc_to_local_date(created_at)
            if not date:
                continue
            other = int(tin_other or 0)
            cached = int(tin_cached or 0)
            out = int(tout or 0)
            tokens = other + cached + out

            plugin = str(plugin_id or "").strip()
            session = str(umo or "").strip()
            if plugin:
                kind = "plugin"
                source = plugin
            elif not session:
                kind = "nosession"
                source = "（无会话调用）"
            else:
                kind = "chat"
                source = "主对话链路"

            day = by_day.setdefault(
                date,
                {
                    "date": date,
                    "db_tokens": 0,
                    "db_calls": 0,
                    "chat_tokens": 0,
                    "chat_calls": 0,
                    "plugin_tokens": 0,
                    "plugin_calls": 0,
                    "nosession_tokens": 0,
                    "nosession_calls": 0,
                },
            )
            day["db_tokens"] += tokens
            day["db_calls"] += 1
            day[f"{kind}_tokens"] += tokens
            day[f"{kind}_calls"] += 1

            if kind != "chat":
                src = by_source.setdefault(
                    source,
                    {
                        "source": source,
                        "kind": kind,
                        "tokens": 0,
                        "calls": 0,
                        "input_tokens": 0,
                        "cached_tokens": 0,
                        "output_tokens": 0,
                    },
                )
                src["tokens"] += tokens
                src["calls"] += 1
                src["input_tokens"] += other + cached
                src["cached_tokens"] += cached
                src["output_tokens"] += out

                model_key = str(model or "未知模型")
                mrow = by_model.setdefault(model_key, {"model": model_key, "tokens": 0, "calls": 0})
                mrow["tokens"] += tokens
                mrow["calls"] += 1

            totals["db_tokens"] += tokens
            totals["db_calls"] += 1
            totals[f"{kind}_tokens"] += tokens
            totals[f"{kind}_calls"] += 1
            totals["input_tokens"] += other + cached
            totals["cached_tokens"] += cached
            totals["output_tokens"] += out
            if str(status or "") != "completed":
                totals["failed_calls"] += 1

        totals["inspector_tokens"] = insp_tokens
        totals["inspector_runs"] = insp_runs
        totals["hidden_tokens"] = totals["db_tokens"] - insp_tokens
        totals["toolloop_tokens"] = totals["chat_tokens"] - insp_tokens

        day_rows = []
        for date in sorted(set(by_day.keys()) | set(insp_by_day.keys()), reverse=True):
            db_row = by_day.get(date) or {}
            insp_row = insp_by_day.get(date) or {}
            insp_day_tokens = int(insp_row.get("tokens") or 0)
            db_day_tokens = int(db_row.get("db_tokens") or 0)
            day_rows.append(
                {
                    "date": date,
                    "db_tokens": db_day_tokens,
                    "db_calls": int(db_row.get("db_calls") or 0),
                    "chat_tokens": int(db_row.get("chat_tokens") or 0),
                    "plugin_tokens": int(db_row.get("plugin_tokens") or 0),
                    "nosession_tokens": int(db_row.get("nosession_tokens") or 0),
                    "inspector_tokens": insp_day_tokens,
                    "inspector_runs": int(insp_row.get("runs") or 0),
                    "hidden_tokens": db_day_tokens - insp_day_tokens,
                }
            )

        sources = sorted(by_source.values(), key=lambda r: r["tokens"], reverse=True)
        models = sorted(by_model.values(), key=lambda r: r["tokens"], reverse=True)

        # 来源是「作者/插件目录」，换成插件页里那个看得懂的名字
        display_names = _plugin_display_names()
        for r in sources:
            if r.get("kind") == "plugin":
                folder = str(r.get("source") or "").split("/")[-1].strip()
                r["display"] = display_names.get(folder, "")

        # 今日单独成块：会话与暗账各算各的，不做合并
        today_date = datetime.now().strftime("%Y-%m-%d")
        db_today = by_day.get(today_date) or {}
        insp_today = insp_by_day.get(today_date) or {}
        today = {
            "date": today_date,
            "db_tokens": int(db_today.get("db_tokens") or 0),
            "db_calls": int(db_today.get("db_calls") or 0),
            "chat_tokens": int(db_today.get("chat_tokens") or 0),
            "plugin_tokens": int(db_today.get("plugin_tokens") or 0),
            "nosession_tokens": int(db_today.get("nosession_tokens") or 0),
            "inspector_tokens": int(insp_today.get("tokens") or 0),
            "inspector_runs": int(insp_today.get("runs") or 0),
        }
        today["hidden_tokens"] = today["db_tokens"] - today["inspector_tokens"]
        today["toolloop_tokens"] = today["chat_tokens"] - today["inspector_tokens"]

        return {
            "status": "ok",
            "data": {
                "available": True,
                "reason": "",
                "db_path": str(db_path),
                "days": days,
                "since": since_date,
                "history_keep_days": keep_days,
                "history_enabled": keep_days > 0,
                "inspector": inspector,
                "totals": totals,
                "today": today,
                "day_rows": day_rows,
                "by_source": sources[:RANK_LIMIT],
                "source_total": len(sources),
                "by_model": models[:RANK_LIMIT],
                "model_total": len(models),
            },
        }

    async def api_session(self) -> dict:
        """单个会话详情（下钻视图）：最近一轮请求快照 + 该会话最近的运行流水。

        会话可能已被挤出记录上限（record 为空），但流水还在，照样返回。
        """
        umo = str(_query_get("umo") or "")
        record = None
        for r in self._records.values():
            if str(r.get("umo") or "") == umo:
                record = _normalize_record(dict(r))
                break

        runs: list[dict] = []
        try:
            if self._history_file.is_file():
                for ln in self._history_file.read_text(encoding="utf-8").splitlines():
                    if not ln.strip():
                        continue
                    try:
                        obj = json.loads(ln)
                    except Exception:
                        continue
                    if isinstance(obj, dict) and str(obj.get("umo") or "") == umo:
                        runs.append(_normalize_record(obj))
        except Exception as e:
            logger.warning(f"[context_inspector] 读取会话流水失败: {e}")
        runs.reverse()  # 文件按时间追加写：反转后最新在前
        return {
            "status": "ok",
            "data": {
                "umo": umo,
                "record": record,
                "runs": runs[:20],
                "total_runs": len(runs),
            },
        }

    async def api_settings(self) -> dict:
        """保存流水保留天数（界面上的输入框 + 保存按钮走这里）。"""
        payload = await _read_json_body()
        return self._apply_settings(payload)

    def _apply_settings(self, payload: dict) -> dict:
        try:
            days = int(payload.get("keep_days"))
        except (TypeError, ValueError):
            return {"status": "error", "message": "keep_days 必须是整数"}
        if days < 0 or days > 365:
            return {"status": "error", "message": "keep_days 需在 0~365 之间"}
        self.config["history_keep_days"] = days
        try:
            self.config.save_config()
        except Exception as e:
            logger.warning(f"[context_inspector] 保存配置失败: {e}")
        # 立即按新天数裁剪
        try:
            lines = (
                [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                if self._history_file.is_file()
                else []
            )
            kept = self._trim_lines(lines, days)
            self._history_file.write_text("\n".join(kept) + ("\n" if kept else ""), encoding="utf-8")
            self._history_count = len(kept)
        except Exception as e:
            logger.warning(f"[context_inspector] 裁剪流水失败: {e}")
        return {
            "status": "ok",
            "data": {"keep_days": days, "history_count": self._history_count},
        }

    async def api_clear(self) -> dict:
        self._records.clear()
        self._dropped_total = 0
        self._save()
        try:
            self._history_file.write_text("", encoding="utf-8")
            self._history_count = 0
        except Exception as e:
            logger.warning(f"[context_inspector] 清空流水失败: {e}")
        return {"status": "ok", "data": {}}

    # ---------- 数据采集 ----------

    def _collect_tools(self, req: Any) -> list[dict]:
        tool_set = getattr(req, "func_tool", None)
        tools = getattr(tool_set, "tools", None)
        if isinstance(tools, dict):
            tools = list(tools.values())
        if not isinstance(tools, list):
            tools = []
        result = []
        for tool in tools:
            if not getattr(tool, "active", True):
                continue
            schema = _tool_schema(tool)
            if not schema["name"]:
                continue
            tokens = _est_tokens(json.dumps(schema, ensure_ascii=False))
            module_path = str(getattr(tool, "handler_module_path", "") or "")
            source = _tool_source(schema["name"], module_path)
            result.append({"name": schema["name"], "tokens": tokens, "source": source})
        result.sort(key=lambda x: x["tokens"], reverse=True)
        return result

    async def _conversation_stats(self, event: AstrMessageEvent) -> dict | None:
        """读取会话当前对话的存储历史统计（B 功能）；失败时安静降级。"""
        try:
            mgr = getattr(self.context, "conversations", None) or getattr(self.context, "conversation_manager", None)
            if mgr is None:
                return None
            uid = str(getattr(event, "unified_msg_origin", "") or "")
            if not uid:
                return None
            get_curr = getattr(mgr, "get_curr_conversation_id", None)
            get_conv = getattr(mgr, "get_conversation", None)
            if get_curr is None or get_conv is None:
                return None
            cid = await _maybe_await(get_curr(uid))
            if not cid:
                return None
            conv = await _maybe_await(get_conv(uid, cid))
            if conv is None:
                return None
            return _history_stats(getattr(conv, "history", "") or "")
        except Exception as e:
            logger.debug(f"[context_inspector] 读取会话历史失败: {e}")
            return None

    @filter.on_llm_request(priority=-500)
    async def capture_request(self, event: AstrMessageEvent, req):
        try:
            umo = str(getattr(event, "unified_msg_origin", "") or "")
            if not umo:
                return
            system_prompt = str(getattr(req, "system_prompt", "") or "")
            prompt = str(getattr(req, "prompt", "") or "")
            extra = ""
            for part in (getattr(req, "extra_user_content_parts", None) or []):
                extra += _text_of(part)

            history_tokens = 0
            history_chars = 0
            history_count = 0
            for msg in (getattr(req, "contexts", None) or []):
                text = _msg_text(msg)
                history_chars += len(text)
                history_tokens += _est_tokens(text)
                history_count += 1

            tools = self._collect_tools(req)
            tools_tokens = sum(t["tokens"] for t in tools)

            estimate = {
                "system": _est_tokens(system_prompt),
                "history": history_tokens,
                "extra": _est_tokens(extra),
                "prompt": _est_tokens(prompt),
                "tools": tools_tokens,
            }
            estimate["total"] = sum(estimate.values())

            # B：会话存储历史 vs 本轮载入上下文
            stored = await self._conversation_stats(event)
            ctx_load: dict[str, Any] = {
                "loaded_messages": history_count,
                "loaded_tokens": history_tokens,
                "stored_messages": None,
                "stored_tokens": None,
                "unloaded_messages": None,
                "unloaded_tokens": None,
            }
            if stored is not None:
                ctx_load["stored_messages"] = stored["stored_messages"]
                ctx_load["stored_tokens"] = stored["stored_tokens"]
                ctx_load["unloaded_messages"] = max(stored["stored_messages"] - history_count, 0)
                ctx_load["unloaded_tokens"] = max(stored["stored_tokens"] - history_tokens, 0)

            sender_name = ""
            sender_id = ""
            try:
                sender_name = str(event.get_sender_name() or "")
            except Exception:
                pass
            try:
                sender_id = str(event.get_sender_id() or "")
            except Exception:
                pass
            platform = ""
            try:
                platform = str(event.get_platform_name() or "")
            except Exception:
                pass

            group_id = ""
            try:
                group_id = str(event.get_group_id() or "")
            except Exception:
                pass
            chat_type = "group" if group_id else "private"

            record = {
                "umo": umo,
                "display": sender_name or sender_id or umo,
                "sender_id": sender_id,
                "sender_name": sender_name,
                "platform": platform,
                "chat_type": chat_type,
                "group_id": group_id,
                "session_label": (
                    f"群 {group_id}" if group_id else (sender_name or sender_id or umo)
                ),
                "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "estimate": estimate,
                "actual": None,
                "cache": None,
                "ctx_load": ctx_load,
                "tools": tools,
                "history_messages": history_count,
                "history_chars": history_chars,
            }
            self._records[umo] = record
            self._records.move_to_end(umo, last=False)
            while len(self._records) > self._max_records():
                self._records.popitem()
                self._dropped_total += 1
            self._save()
            event.set_extra(PENDING_KEY, umo)
            if not event.get_extra(START_KEY):
                event.set_extra(START_KEY, time.monotonic())
        except Exception as e:
            logger.error(f"[context_inspector] 采集请求失败: {e}", exc_info=True)

    @filter.on_llm_response(priority=-500)
    async def attach_usage(self, event: AstrMessageEvent, resp):
        try:
            umo = event.get_extra(PENDING_KEY)
            if not umo:
                return
            record = self._records.get(umo)
            if not record:
                return
            if getattr(resp, "tools_call_name", None):
                # 工具调用中间响应：等链路最后一次响应再记
                return
            started = event.get_extra(START_KEY)
            if started:
                record["duration_ms"] = int((time.monotonic() - started) * 1000)
                event.set_extra(START_KEY, None)
            usage = _collect_usage(resp)
            if usage:
                record["actual"] = {
                    "prompt_tokens": usage["prompt_tokens"],
                    "completion_tokens": usage["completion_tokens"],
                }
                if usage["cached_tokens"] is not None or usage["uncached_tokens"] is not None:
                    record["cache"] = {
                        "cached_tokens": usage["cached_tokens"],
                        "uncached_tokens": usage["uncached_tokens"],
                        "hit_rate": usage["hit_rate"],
                    }
            self._history_append(record)
            self._save()
            event.set_extra(PENDING_KEY, None)
        except Exception as e:
            logger.error(f"[context_inspector] 记录 usage 失败: {e}", exc_info=True)
