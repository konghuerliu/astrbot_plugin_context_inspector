"""Token 记账本：记录每个会话每轮请求的真实 prompt token、缓存命中、上下文载入与工具定义占用估算。

数据视图（插件页 views/inspector）：
- 概览：真实 prompt/completion token、缓存命中(A)、耗时、分段估算、工具明细
- 上下文载入：会话存储历史 vs 本轮载入上下文(B)
- 存储状态：本插件记录缓存情况(C)
- 偷偷用的：主库 chat_request_stats 里本插件没记下来的调用(D)
"""

import asyncio
import hashlib
import inspect
import json
import os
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
CHAIN_KEY = "_context_inspector_chain"
BEGIN_KEY = "_context_inspector_begin"
IMAGE_EST_TOKENS = 512  # 单张图片视觉 token 估算补偿基准
SAVE_DEBOUNCE_SEC = 1.5  # 高频请求防抖落盘延迟（秒）
HISTORY_VIEW_LIMIT = 200  # 单次接口返回的流水条数上限
HISTORY_HARD_CAP = 100000  # 流水绝对上限（磁盘保险丝，一般碰不到）
HISTORY_CACHE_MAX_BYTES = 16 * 1024 * 1024  # 解析结果只在文件小于这个体积时缓存，避免长期占内存
RANK_LIMIT = 200  # 会话/用户消耗榜最多返回多少条（界面自己滚动）
SHADOW_DAYS_MAX = 365  # 偷偷用的最多回溯多少天
USAGE_CACHE_MAX = 8  # usage 聚合缓存多少个（文件指纹 + 筛选）组合，流水一变自动失效
TOOLS_REF_MAX = 200  # 工具定义按 hash 存几份（每个会话的工具集基本固定，几十份足够）
DB_ROWS_TTL = 30  # 主库 chat_request_stats 查询结果的复用秒数（shadow 与 trend 共用一次查询）

# on_agent_done 是唯一能看到「整条工具链跑了几轮」的地方：
# on_llm_response 只在最终无工具回复时触发，工具中间轮不会触发。
_AGENT_DONE_HOOK = callable(getattr(filter, "on_agent_done", None))


# ---------- 通用小工具 ----------


async def _maybe_await(value: Any) -> Any:
    """兼容同步/异步的 AstrBot 管理器接口。"""
    if inspect.isawaitable(value):
        return await value
    return value


def _hook(name: str, **kwargs):
    """挂可选钩子：AstrBot 版本里没有这个装饰器时原样返回函数（不注册、不报错）。"""
    deco = getattr(filter, name, None)
    if not callable(deco):
        return lambda fn: fn
    try:
        return deco(**kwargs)
    except Exception:
        return lambda fn: fn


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


def _tool_call_text(call: Any) -> str:
    """一次工具调用会进 prompt 的文本：函数名 + 参数。"""
    fn = call.get("function") if isinstance(call, dict) else getattr(call, "function", None)
    name = ""
    args: Any = None
    if fn is not None:
        if isinstance(fn, dict):
            name = str(fn.get("name") or "")
            args = fn.get("arguments")
        else:
            name = str(getattr(fn, "name", "") or "")
            args = getattr(fn, "arguments", None)
    if args is None:
        args = call.get("arguments") if isinstance(call, dict) else getattr(call, "arguments", None)
    if args is not None and not isinstance(args, str):
        try:
            args = json.dumps(args, ensure_ascii=False)
        except Exception:
            args = str(args)
    return f"{name} {args or ''}".strip()


def _msg_text(msg: Any) -> str:
    """一条消息里真正会进 prompt 的文本：正文 + 推理内容 + 工具调用参数。

    只读 content 会漏掉 assistant 的 tool_calls / reasoning_content（两者都会回传给模型），
    估算合计会明显低于实际输入。
    """

    def pick(name: str) -> Any:
        return msg.get(name) if isinstance(msg, dict) else getattr(msg, name, None)

    parts = [_text_of(pick("content"))]
    for key in ("reasoning_content", "reasoning"):
        val = pick(key)
        if val:
            parts.append(_text_of(val))
    for call in pick("tool_calls") or []:
        parts.append(_tool_call_text(call))
    return " ".join(p for p in parts if p)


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


def _count_images_in_content(content: Any) -> int:
    """统计单条消息 content 中的图片/多模态视觉块数量。"""
    if not isinstance(content, list):
        return 0
    count = 0
    for item in content:
        if isinstance(item, dict):
            itype = str(item.get("type") or "").lower()
            if itype in ("image", "image_url", "input_image") or "image_url" in item:
                count += 1
        else:
            itype = str(getattr(item, "type", "") or "").lower()
            if itype in ("image", "image_url", "input_image") or getattr(item, "image_url", None) is not None:
                count += 1
    return count


def _msg_image_count(msg: Any) -> int:
    content = msg.get("content") if isinstance(msg, dict) else getattr(msg, "content", None)
    return _count_images_in_content(content)


def _count_image_urls(items: Any) -> int:
    """统计 req.image_urls 里的图片数：这个字段里每一项就是一张图。

    项可能是 URL 字符串，也可能是图片对象/字典。以前只走 `_count_images_in_content`，
    字符串项会被当成纯文本漏掉，导致「图片视觉」估算永远是 0。
    """
    if not isinstance(items, (list, tuple)):
        return 0
    count = 0
    for item in items:
        if item:
            count += 1
    return count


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
    # 下面是兜底：上面按 module_path + metadata 认不出来时，退回旧版的「查工具名」办法
    display = _TOOL_NAME_FALLBACKS.get(name)
    if display:
        return display
    for prefix, fallback_display in _TOOL_NAME_PREFIX_FALLBACKS:
        if str(name).startswith(prefix):
            return fallback_display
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


def _row_cost(
    prompt: int | None, cached: int | None, completion: int | None, prices: tuple[float, float, float]
) -> float:
    """一行消耗的费用（元）：未命中×输入价 + 命中×缓存价 + 输出×输出价。

    prices 是（输入, 缓存, 输出）单价，单位 元 / 百万 token。
    没报缓存拆分的行，输入按「全部未命中」保守计价（命中数封顶到输入总数）。
    口径与前端 costOf() 保持一致，费用榜排序才不会和显示对不上。
    """
    p = max(0, int(prompt or 0))
    c = min(int(cached or 0), p)
    u = p - c
    o = max(0, int(completion or 0))
    pin, pcache, pout = prices
    return (u * pin + c * pcache + o * pout) / 1_000_000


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
    obj.setdefault("umo", "")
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


def _usage_from_token_usage(usage: Any) -> dict | None:
    """AstrBot 统一好的 TokenUsage（input_other / input_cached / output）。

    各家口径已经在 provider 里对齐过，和 AstrBot 总账用的是同一套数，所以优先用它。
    全 0 说明这家没报用量，返回 None 让后面去翻原始字段，别把「没报」记成「用了 0」。
    """
    other = _pick(usage, "input_other")
    cached = _pick(usage, "input_cached")
    out = _pick(usage, "output")
    if other is None and cached is None and out is None:
        return None
    if (other or 0) + (cached or 0) + (out or 0) <= 0:
        return None
    prompt = (other or 0) + (cached or 0)
    return {
        "prompt_tokens": prompt,
        "completion_tokens": out or 0,
        "cached_tokens": cached,
        "uncached_tokens": other,
        # cached=0 也是有效数据（报了缓存但一个都没命中），命中率是 0.0 而不是「—」
        "hit_rate": round(cached / prompt, 4) if (cached is not None and prompt > 0) else None,
    }


def _raw_usage(usage: Any) -> dict | None:
    """从各家原始 usage 字段里拼出 总输入 / 输出 / 命中 / 未命中。

    三种口径：
    - OpenAI / DeepSeek：prompt_tokens 已含命中，未命中 = 总数 − 命中
    - Gemini：prompt_token_count 已含命中，工具提示另算；输出要加上思考 token
    - Anthropic：input_tokens 不含缓存读和缓存写，两样都要加回来
    """
    cached = None
    for details_name in ("prompt_tokens_details", "input_tokens_details", "prompt_tokens_detail"):
        details = _get(usage, details_name)
        if details is not None:
            cached = _pick(details, "cached_tokens", "cache_read_input_tokens", "cache_read_tokens")
            if cached is not None:
                break
    if cached is None:
        cached = _pick(
            usage,
            "cached_tokens",
            "prompt_cache_hit_tokens",
            "cache_read_input_tokens",
            "cache_read_tokens",
            "cached_content_token_count",
        )

    openai_prompt = _pick(usage, "prompt_tokens")
    gemini_prompt = _pick(usage, "prompt_token_count")
    anthropic_input = _pick(usage, "input_tokens")
    creation = _pick(usage, "cache_creation_input_tokens") or 0

    if openai_prompt is not None:
        prompt = openai_prompt
    elif gemini_prompt is not None:
        prompt = gemini_prompt + (_pick(usage, "tool_use_prompt_token_count") or 0)
    elif anthropic_input is not None:
        prompt = anthropic_input + creation + (cached or 0)
    else:
        prompt = None

    completion = _pick(usage, "completion_tokens", "output_tokens", "completion_token_count")
    gemini_out = _pick(usage, "candidates_token_count")
    if gemini_out is not None:
        # Gemini 的 candidates 不含思考 token，但思考是按输出计费的
        completion = gemini_out + (_pick(usage, "thoughts_token_count") or 0)

    if anthropic_input is not None and openai_prompt is None and gemini_prompt is None:
        uncached = anthropic_input + creation
    elif prompt is not None and cached is not None:
        uncached = max(prompt - cached, 0)
    else:
        uncached = _pick(usage, "prompt_cache_miss_tokens")

    if prompt is None and completion is None and cached is None and uncached is None:
        return None

    total = (cached or 0) + (uncached or 0)
    return {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "cached_tokens": cached,
        "uncached_tokens": uncached,
        "hit_rate": round(cached / total, 4) if (cached is not None and total > 0) else None,
    }


def _resp_model(resp: Any) -> str:
    """从响应里取这次实际用的模型名（OpenAI/Anthropic 用 model，Gemini 用 model_version）。"""
    for src in (resp, getattr(resp, "raw_completion", None)):
        if src is None:
            continue
        for name in ("model", "model_version", "model_name"):
            val = getattr(src, name, None)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return ""


def _collect_usage(resp: Any) -> dict | None:
    """从 LLM 响应中提取真实用量：prompt/completion + 缓存命中(A)。"""
    raw = getattr(resp, "raw_completion", None)
    usage_candidates = [getattr(resp, "usage", None), getattr(raw, "usage", None)]
    for usage in usage_candidates:
        if usage is None:
            continue
        result = _usage_from_token_usage(usage)
        if result:
            return result
    for usage in [*usage_candidates, raw, getattr(raw, "usage_metadata", None)]:
        if usage is None:
            continue
        result = _raw_usage(usage)
        if result:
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

# 自动反推插件目录失败时的兜底：照旧版「工具名查表」的思路补名字
# 只在 module_path / metadata 都认不出来时才用，不影响已能正确识别的工具
_TOOL_NAME_FALLBACKS: dict[str, str] = {
    "send_payment_qr": "收款码助手（payqr）",
}
_TOOL_NAME_PREFIX_FALLBACKS: tuple[tuple[str, str], ...] = (
    ("congling_", "从绫开始"),
)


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


def _parse_local_ts(text: Any) -> datetime | None:
    """流水里的 updated_at 是本地时间字符串，解析成本地 datetime。"""
    raw = str(text or "").strip()
    if len(raw) < 10:
        return None
    try:
        return datetime.fromisoformat(raw)
    except ValueError:
        try:
            return datetime.strptime(raw[:19], "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return None


def _utc_to_local_dt(ts: Any) -> datetime | None:
    """主库 created_at（UTC）转本地 datetime，用来跟流水时间比先后。"""
    text = str(ts or "").strip()
    if len(text) < 10:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone().replace(tzinfo=None)


def _local_since_utc(days: int) -> tuple[datetime, str]:
    """返回（本地起点 datetime, 用于 SQL 比较的 UTC 字符串）。"""
    now_local = datetime.now()
    since_local = (now_local - timedelta(days=max(0, days - 1))).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return since_local, since_local.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


@register(
    name=PLUGIN_NAME,
    desc="聊天/后台/总账 token 记账 + 缓存命中 + 僵尸工具，一页看清钱花在哪",
    author="konghuerliu",
    version="1.7.2",
)
class ContextInspectorPlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config
        data_dir = _resolve_data_dir()
        self._file = Path(data_dir) / "records.json"
        self._meta_file = Path(data_dir) / "meta.json"
        self._history_file = Path(data_dir) / "history.jsonl"
        self._tools_ref_file = Path(data_dir) / "tools_refs.json"
        self._records: OrderedDict[str, dict] = OrderedDict()
        self._dropped_total = 0
        self._saved_at = ""
        self._history_count = 0
        self._history_cache: dict | None = None
        self._tools_refs: dict[str, list] | None = None
        self._db_rows_cache: dict | None = None
        self._usage_cache: OrderedDict[tuple, dict] = OrderedDict()
        self._dirty = False
        self._save_timer: asyncio.TimerHandle | None = None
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
        """从流水行里取 YYYY-MM-DD 日期；解析不了返回 None。"""
        try:
            obj = json.loads(line)
        except Exception:
            return None
        if not isinstance(obj, dict):
            return None
        ts = str(obj.get("updated_at", "") or "")
        return ts[:10] if len(ts) >= 10 and ts[4] == "-" else None

    @staticmethod
    def _parses(line: str) -> bool:
        """这一行是不是合法 JSON 对象（坏行裁剪时会被丢掉）。"""
        try:
            return isinstance(json.loads(line), dict)
        except Exception:
            return False

    @classmethod
    def _trim_lines(cls, lines: list[str], keep_days: int) -> list[str]:
        """按自然日裁剪：保留今天及往前 keep_days-1 天，最旧的整天整天删。

        解析不了的坏行直接丢掉（以前会一直留着）；能解析但没日期的行照旧保留。
        """
        if keep_days <= 0:
            return []
        cutoff = time.strftime("%Y-%m-%d", time.localtime(time.time() - (keep_days - 1) * 86400))
        kept = []
        for ln in lines:
            try:
                obj = json.loads(ln)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            d = str(obj.get("updated_at", "") or "")[:10]
            if len(d) == 10 and d[4] == "-" and d < cutoff:
                continue
            kept.append(ln)
        if len(kept) > HISTORY_HARD_CAP:
            kept = kept[-HISTORY_HARD_CAP:]
        return kept

    def _write_history(self, lines: list[str]) -> None:
        """整文件重写流水：先写临时文件再替换，中途断电不会留下半截文件。"""
        self._history_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._history_file.with_name(self._history_file.name + ".tmp")
        tmp.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
        os.replace(tmp, self._history_file)
        self._history_count = len(lines)
        self._history_cache = None

    def _history_objs(self) -> tuple[list[dict], str]:
        """读流水并解析成 dict 列表；文件没变就复用缓存，只是往后追加就只解析新增那段。

        返回（记录列表, 错误信息）：读失败时列表为空且错误信息非空，
        界面据此显示「读不到流水」而不是「0 条」。
        """
        try:
            stat = self._history_file.stat()
        except FileNotFoundError:
            self._history_cache = None
            return [], ""
        except OSError as e:
            return [], str(e)

        key = (stat.st_mtime_ns, stat.st_size)
        cached = self._history_cache
        if cached and cached.get("key") == key:
            return cached["objs"], cached["error"]

        # 增量解析：文件只是往后追加时，seek 到上次读完的位置，只解析新增的那几行，
        # 不再把 7.5MB 流水整文件读出来重新 json.loads 一遍。
        if (
            cached
            and isinstance(cached.get("objs"), list)
            and stat.st_size > int(cached.get("size") or 0)
            and stat.st_size <= HISTORY_CACHE_MAX_BYTES
        ):
            objs = cached["objs"]
            try:
                with self._history_file.open("rb") as f:
                    f.seek(int(cached.get("size") or 0))
                    tail = f.read()
            except OSError as e:
                return [], str(e)
            fresh: list[dict] = []
            for ln in tail.decode("utf-8", "ignore").splitlines():
                if not ln.strip():
                    continue
                try:
                    obj = json.loads(ln)
                except Exception:
                    continue
                if isinstance(obj, dict):
                    fresh.append(obj)
            self._attach_tools_refs(fresh)
            objs.extend(fresh)
            cached["key"] = key
            cached["size"] = stat.st_size
            return objs, cached.get("error") or ""

        try:
            text = self._history_file.read_text(encoding="utf-8")
        except Exception as e:
            logger.warning(f"[context_inspector] 读取流水失败: {e}")
            return [], str(e)

        objs: list[dict] = []
        for ln in text.splitlines():
            if not ln.strip():
                continue
            try:
                obj = json.loads(ln)
            except Exception:
                continue
            if isinstance(obj, dict):
                objs.append(obj)
        self._attach_tools_refs(objs)
        # 文件太大就不缓存：解析结果常驻内存不划算，宁可每次重读
        if stat.st_size <= HISTORY_CACHE_MAX_BYTES:
            self._history_cache = {"key": key, "size": stat.st_size, "objs": objs, "error": ""}
        return objs, ""

    # ---------- 工具定义按 hash 存一份（流水瘦身） ----------

    def _load_tools_refs(self) -> dict[str, list]:
        """读工具定义字典表：hash -> 工具定义列表（同一套工具只存一份）。"""
        if self._tools_refs is not None:
            return self._tools_refs
        refs: dict[str, list] = {}
        try:
            if self._tools_ref_file.is_file():
                data = json.loads(self._tools_ref_file.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    refs = {str(k): v for k, v in data.items() if isinstance(v, list)}
        except Exception as e:
            logger.warning(f"[context_inspector] 读取工具定义表失败: {e}")
        self._tools_refs = refs
        return refs

    def _save_tools_refs(self) -> None:
        try:
            self._tools_ref_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._tools_ref_file.with_name(self._tools_ref_file.name + ".tmp")
            tmp.write_text(json.dumps(self._tools_refs or {}, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self._tools_ref_file)
        except Exception as e:
            logger.warning(f"[context_inspector] 保存工具定义表失败: {e}")

    def _tools_ref_put(self, tools: list) -> str:
        """把一套工具定义登记进字典表，返回 hash；已存在就复用。"""
        try:
            payload = json.dumps(tools, ensure_ascii=False, sort_keys=True)
        except Exception:
            payload = str(tools)
        ref = hashlib.sha1(payload.encode("utf-8", "ignore")).hexdigest()[:12]
        refs = self._load_tools_refs()
        if refs.get(ref) is None:
            refs[ref] = tools
            # 控制字典表体积：只留最近登记的那几套
            while len(refs) > TOOLS_REF_MAX:
                refs.pop(next(iter(refs)))
            self._save_tools_refs()
        return ref

    def _attach_tools_refs(self, objs: list[dict]) -> None:
        """把流水里的 tools_ref 还原成工具定义列表。

        同一个 hash 直接共享字典表里的那一个 list 对象，既不复制也不占额外内存。
        """
        refs: dict[str, list] | None = None
        for obj in objs:
            if "tools" in obj:
                continue
            ref = obj.get("tools_ref")
            if not isinstance(ref, str) or not ref:
                continue
            if refs is None:
                refs = self._load_tools_refs()
            tools = refs.get(ref)
            if isinstance(tools, list):
                obj["tools"] = tools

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
            # 只有真的少了行才重写：每次启动都整文件重写会白白磨损磁盘
            if len(kept) != len(lines):
                self._write_history(kept)
            else:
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
        if self._save_timer is not None:
            try:
                self._save_timer.cancel()
            except Exception:
                pass
            self._save_timer = None
        try:
            self._file.parent.mkdir(parents=True, exist_ok=True)
            rows = list(self._records.values())[: self._max_records()]
            tmp_file = self._file.with_name(self._file.name + ".tmp")
            tmp_file.write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")
            os.replace(tmp_file, self._file)

            self._saved_at = time.strftime("%Y-%m-%d %H:%M:%S")
            meta = {"dropped_total": self._dropped_total, "saved_at": self._saved_at}
            tmp_meta = self._meta_file.with_name(self._meta_file.name + ".tmp")
            tmp_meta.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp_meta, self._meta_file)
            self._dirty = False
        except Exception as e:
            logger.warning(f"[context_inspector] 保存记录失败: {e}")

    def _schedule_save(self, delay: float = SAVE_DEBOUNCE_SEC) -> None:
        """防抖异步落盘：合并高频并发请求，减少事件循环磁盘 I/O 阻塞。"""
        self._dirty = True
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._save()
            return
        if self._save_timer is not None:
            try:
                self._save_timer.cancel()
            except Exception:
                pass
        self._save_timer = loop.call_later(delay, self._save)

    async def terminate(self) -> None:
        """插件重载、卸载或 AstrBot 关闭时强制刷盘，确保最后几秒记录零丢失。"""
        if self._save_timer is not None:
            try:
                self._save_timer.cancel()
            except Exception:
                pass
            self._save_timer = None
        if self._dirty:
            self._save()

    def _history_append(self, record: dict) -> None:
        """每次模型运行完成后追加一条流水（JSONL 追加写，不重写整文件）。

        工具定义只按 hash 存一份引用（tools_ref + tools_refs.json），
        不再每轮把三十多个工具的完整定义重复写进流水（单条 2.9KB 里约 2.4KB 是它们）。
        """
        keep_days = self._history_keep_days()
        if keep_days <= 0:
            return
        try:
            self._history_file.parent.mkdir(parents=True, exist_ok=True)
            row = dict(record)
            tools = row.get("tools")
            if isinstance(tools, list) and tools:
                row["tools_ref"] = self._tools_ref_put(tools)
                row["tool_count"] = len(tools)
                row.pop("tools", None)
            line = json.dumps(row, ensure_ascii=False)
            with self._history_file.open("a", encoding="utf-8") as f:
                f.write(line + "\n")
            self._history_count += 1
            self._cache_append_line(line)
            # 轻量检查：只有最早一条过期/超限时才全量重写
            need_trim = self._history_count > HISTORY_HARD_CAP
            if not need_trim:
                try:
                    cutoff = time.strftime("%Y-%m-%d", time.localtime(time.time() - (keep_days - 1) * 86400))
                    with self._history_file.open("r", encoding="utf-8") as f:
                        # 开头几行可能是坏行：往后读到第一条能解析的为止；遇到坏行就整文件收拾一次
                        for _ in range(20):
                            first = f.readline()
                            if not first:
                                break
                            if not first.strip():
                                continue
                            d = self._entry_date(first)
                            if d is None:
                                if not self._parses(first):
                                    need_trim = True
                                continue
                            need_trim = need_trim or d < cutoff
                            break
                except OSError:
                    need_trim = True
            if need_trim:
                lines = [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                self._write_history(self._trim_lines(lines, keep_days))
        except Exception as e:
            logger.warning(f"[context_inspector] 写入流水失败: {e}")

    def _cache_append_line(self, line: str) -> None:
        """把刚追加的一行同步进解析缓存：下次读流水不用整文件重解析。"""
        cache = self._history_cache
        if not cache:
            return
        try:
            st = self._history_file.stat()
        except OSError:
            self._history_cache = None
            return
        objs = cache.get("objs")
        if st.st_size > HISTORY_CACHE_MAX_BYTES or not isinstance(objs, list):
            self._history_cache = None
            return
        try:
            obj = json.loads(line)
        except Exception:
            self._history_cache = None
            return
        if not isinstance(obj, dict):
            self._history_cache = None
            return
        objs.append(obj)
        self._attach_tools_refs([obj])
        cache["key"] = (st.st_mtime_ns, st.st_size)
        cache["size"] = st.st_size

    # ---------- Web API（插件页通过 bridge 调用） ----------

    def _register_web_apis(self) -> None:
        routes = (
            ("records", self.api_records, ["GET"], "读取各会话上下文占用"),
            ("storage", self.api_storage, ["GET"], "读取插件记录缓存状态"),
            ("history", self.api_history, ["GET"], "读取运行流水（支持 date 参数按天查看）"),
            ("usage", self.api_usage, ["GET"], "读取 token 使用情况（按天/会话/用户/模型聚合）"),
            ("trend", self.api_trend, ["GET"], "读取三张走势卡数据（记账本记到的 / 偷偷用的 / 两个加起来）"),
            ("shadow", self.api_shadow, ["GET"], "读取主库暗账（插件自发 / 无会话 / 工具循环调用）"),
            ("session", self.api_session, ["GET"], "读取单个会话详情（最近请求快照 + 运行流水）"),
            ("export", self.api_export, ["GET"], "把选中那天的运行流水导出成表格（CSV）"),
            ("settings", self.api_settings, ["POST"], "保存流水保留天数"),
            ("clear", self.api_clear, ["POST"], "清空记录"),
        )
        for endpoint, handler, methods, description in routes:
            self.context.register_web_api(f"/{PLUGIN_NAME}/{endpoint}", handler, methods, description)

    async def api_records(self) -> dict:
        rows = sorted(
            (_normalize_record(dict(r)) for r in self._records.values()),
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
        objs, history_error = self._history_objs()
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
                "history_count": len(objs),
                "history_keep_days": self._history_keep_days(),
                "history_bytes": history_bytes,
                "history_error": history_error,
                "write_mode": "debounced_atomic",
                "dirty_pending": self._dirty,
            },
        }

    async def api_history(self) -> dict:
        """按天分组返回流水：days 为日期与分类统计，entries 为选中那天的条目（最新在前）。

        支持 chat_type 查询参数（group / private / unknown），服务端过滤后再取前 200 条。
        """
        objs, history_error = self._history_objs()

        # 每条只解析一次（_history_objs 已缓存）：日期 + 会话分类（群聊/私聊/未知）
        by_date: dict[str, list[dict]] = {}
        for obj in objs:
            d = str(obj.get("updated_at", "") or "")
            d = (d[:10] if len(d) >= 10 and d[4] == "-" else None) or "未知日期"
            by_date.setdefault(d, []).append(obj)

        # 真实日期从新到旧排；「未知日期」放最后——否则它会顶掉默认选中的最近一天
        ordered = sorted(by_date.items(), reverse=True)
        ordered.sort(key=lambda kv: kv[0] == "未知日期")

        days = []
        for d, rows in ordered:
            counts = {"group": 0, "private": 0, "unknown": 0}
            for obj in rows:
                ct = _infer_chat_type(obj)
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
                rows = [obj for obj in rows if _infer_chat_type(obj) == chat_type]
            # 每个会话这一天的真实条数：先按全量统计，再截断返回的明细。
            # 否则左栏条数会被 200 条上限截断，和右栏「该会话 N 次运行」对不上。
            for obj in rows:
                umo = str(obj.get("umo") or "")
                if umo:
                    session_counts[umo] = session_counts.get(umo, 0) + 1
            truncated = len(rows) > HISTORY_VIEW_LIMIT
            for obj in rows[-HISTORY_VIEW_LIMIT:][::-1]:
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
                "total": len(objs),
                "keep_days": self._history_keep_days(),
                "history_bytes": history_bytes,
                "entry_bytes_avg": entry_avg,
                "error": history_error,
            },
        }

    async def api_usage(self) -> dict:
        """token 使用情况：把运行流水按 天 / 会话 / 用户 / 模型 聚合。

        支持的查询参数：
        - umo：只聚合某个会话的流水（供会话走势图 / 会话活跃时段用）
        - date：只聚合某一天（YYYY-MM-DD），供「运行流水」页跟随当前选中的日期
        - sort：tokens（默认）或 cost —— cost 时会话/用户/模型榜按费用从高到低排
        - price_in / price_cache / price_out：单价（元 / 百万 token），供 cost 排序用
        口径：优先用模型返回的实际用量（actual），模型没返回时用估算值兜底；
        estimated_runs 是走了估算兜底的运行条数，供界面标注口径。

        聚合结果按流水文件（修改时间 + 大小）缓存：前端 5 秒轮询不会反复重算全量流水。
        """
        only_umo = str(_query_get("umo") or "")
        only_date = str(_query_get("date") or "")
        if len(only_date) != 10 or only_date[4] != "-":
            only_date = ""
        try:
            prices = tuple(
                max(0.0, float(_query_get(p) or 0)) for p in ("price_in", "price_cache", "price_out")
            )
        except (TypeError, ValueError):
            prices = (0.0, 0.0, 0.0)
        sort_by = "cost" if str(_query_get("sort") or "").strip() == "cost" else "tokens"
        # 单价全 0 时按费用排序每行都是 0，等于没排；退回 token 口径，别假装排过
        if sort_by == "cost" and not any(prices):
            sort_by = "tokens"

        base = self._usage_base(only_umo, only_date)

        def _rank(bucket: dict, key_name: str, limit: int) -> tuple[list[dict], int]:
            rows = [{key_name: key, **val} for key, val in bucket.items()]
            if sort_by == "cost":
                rows.sort(
                    key=lambda r: _row_cost(
                        r["prompt_tokens"], r["cached_tokens"], r["completion_tokens"], prices
                    ),
                    reverse=True,
                )
            else:
                rows.sort(key=lambda r: r["prompt_tokens"] + r["completion_tokens"], reverse=True)
            # 返回前 limit 条，同时给出总数：界面据此提示「还有多少没显示」
            return rows[:limit], len(rows)

        def _rank_tools(bucket: dict, limit: int) -> tuple[list[dict], int]:
            rows = [{"name": k, **v} for k, v in bucket.items()]
            rows.sort(key=lambda r: (r["calls"], r["tokens"]), reverse=True)
            return rows[:limit], len(rows)

        def _zombies(carried: dict) -> tuple[list[dict], int, int]:
            """僵尸工具：注入了工具定义但整段时间一次都没被调用的工具。

            返回（列表, 全部个数, 浪费的定义 token 合计）——这些定义每轮都进 prompt，
            却从没产出过一次调用，纯属白占上下文。
            """
            rows = [
                {"name": k, **v}
                for k, v in carried.items()
                if int(v.get("called_runs") or 0) <= 0
            ]
            rows.sort(key=lambda r: (r["waste_tokens"], r["carried_runs"]), reverse=True)
            return rows[:RANK_LIMIT], len(rows), sum(int(r["waste_tokens"] or 0) for r in rows)

        top_sessions, session_total = _rank(base["by_session"], "umo", RANK_LIMIT)
        top_users, user_total = _rank(base["by_user"], "user_id", RANK_LIMIT)
        top_models, model_total = _rank(base["by_model"], "model", RANK_LIMIT)
        top_tools, tool_total = _rank_tools(base["by_tool"], RANK_LIMIT)
        zombie_tools, zombie_total, zombie_waste = _zombies(base["tool_carried"])

        # 带筛选时（流水页按日期/会话查）今天没有意义，直接不给
        today_block = None
        if not only_umo and not only_date:
            t_sessions, t_session_total = _rank(base["by_session_today"], "umo", RANK_LIMIT)
            t_users, t_user_total = _rank(base["by_user_today"], "user_id", RANK_LIMIT)
            t_models, t_model_total = _rank(base["by_model_today"], "model", RANK_LIMIT)
            t_tools, t_tool_total = _rank_tools(base["by_tool_today"], RANK_LIMIT)
            z_tools, z_total, z_waste = _zombies(base["tool_carried_today"])
            today_block = {
                "date": base["today_str"],
                "top_sessions": t_sessions,
                "session_total": t_session_total,
                "top_users": t_users,
                "user_total": t_user_total,
                "top_models": t_models,
                "model_total": t_model_total,
                "top_tools": t_tools,
                "tool_total": t_tool_total,
                "zombie_tools": z_tools,
                "zombie_total": z_total,
                "zombie_waste_tokens": z_waste,
            }

        # days 行每次现拼，别把缓存里的可变字典直接交出去
        days = [{"date": d, **row} for d, row in base["sorted_days"]]

        return {
            "status": "ok",
            "data": {
                "days": days,
                "top_sessions": top_sessions,
                "top_users": top_users,
                "top_models": top_models,
                "top_tools": top_tools,
                "zombie_tools": zombie_tools,
                "session_total": session_total,
                "user_total": user_total,
                "model_total": model_total,
                "tool_total": tool_total,
                "zombie_total": zombie_total,
                "zombie_waste_tokens": zombie_waste,
                "unknown_model_runs": base["unknown_model_runs"],
                "today": today_block,
                "rank_limit": RANK_LIMIT,
                "totals": base["totals"],
                "hours": base["hours"],
                "error": base["error"],
            },
        }

    def _usage_base(self, only_umo: str, only_date: str) -> dict:
        """聚合结果缓存：key 是（流水文件指纹, 会话筛选, 日期筛选, 今天），文件一变自动失效。

        「今天」也要进 key：页面开着跨午夜、又恰好没有新流水时，
        否则「今天」榜会一直停留在昨天（today_str 是在建缓存时就定死的）。
        """
        try:
            st = self._history_file.stat()
            fkey = (st.st_mtime_ns, st.st_size)
        except OSError:
            fkey = (0, 0)
        key = (fkey, only_umo, only_date, datetime.now().strftime("%Y-%m-%d"))
        cached = self._usage_cache.get(key)
        if cached is not None:
            self._usage_cache.move_to_end(key)
            return cached
        base = self._aggregate_history(only_umo, only_date)
        self._usage_cache[key] = base
        while len(self._usage_cache) > USAGE_CACHE_MAX:
            self._usage_cache.popitem(last=False)
        return base

    def _aggregate_history(self, only_umo: str, only_date: str) -> dict:
        """把流水全量跑一遍，产出各维度聚合桶（贵的部分，配合 _usage_base 做缓存）。"""
        objs, history_error = self._history_objs()
        if only_umo or only_date:
            objs = [
                obj
                for obj in objs
                if (not only_umo or str(obj.get("umo") or "") == only_umo)
                and (not only_date or str(obj.get("updated_at") or "")[:10] == only_date)
            ]

        by_day: dict[str, dict] = {}
        by_session: dict[str, dict] = {}
        by_user: dict[str, dict] = {}
        by_model: dict[str, dict] = {}
        # 今天单独一份排行：同一次遍历里顺手算，不额外再读一遍流水文件
        today_str = datetime.now().strftime("%Y-%m-%d")
        by_session_today: dict[str, dict] = {}
        by_user_today: dict[str, dict] = {}
        by_model_today: dict[str, dict] = {}
        hours = [0] * 24
        by_tool: dict[str, dict] = {}
        by_tool_today: dict[str, dict] = {}
        # 僵尸工具账本：每条流水里注入的工具定义（携带次数 + 定义 token 总量 + 被调用次数）
        tool_carried: dict[str, dict] = {}
        tool_carried_today: dict[str, dict] = {}
        totals = {
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "cached_tokens": 0,
            "uncached_tokens": 0,
            "runs": 0,
            "estimated_runs": 0,
            "cache_runs": 0,
            "tool_rounds_total": 0,
        }

        def _bump(
            bucket: dict,
            key: str,
            prompt: int,
            completion: int,
            cached: int | None,
            uncached: int | None,
            duration: int | None = None,
        ) -> None:
            row = bucket.setdefault(
                key,
                {
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                    "uncached_tokens": 0,
                    "runs": 0,
                    "cache_runs": 0,
                    "duration_sum": 0,
                    "duration_runs": 0,
                },
            )
            row["prompt_tokens"] += prompt
            row["completion_tokens"] += completion
            row["cached_tokens"] += cached or 0
            row["uncached_tokens"] += uncached or 0
            row["runs"] += 1
            # 只有报了缓存数据的运行才能算命中率：没报的那几条不能当成「0% 命中」
            if cached is not None or uncached is not None:
                row["cache_runs"] += 1
            if duration:
                row["duration_sum"] += duration
                row["duration_runs"] += 1

        def _name_user(row: dict, name: str, ts: str) -> None:
            """同一 sender_id 改过昵称时，只留最近一次的名字。"""
            if name and str(ts or "") >= str(row.get("name_at") or ""):
                row["user"] = name
                row["name_at"] = str(ts or "")

        def _carry(row: dict, name: str, tokens: int) -> None:
            row["carried_runs"] += 1
            row["waste_tokens"] += tokens

        for obj in objs:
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
            duration = _pick(obj, "duration_ms")

            ts = str(obj.get("updated_at", "") or "")
            date = (ts[:10] if len(ts) >= 10 and ts[4] == "-" else None) or "未知日期"
            _bump(by_day, date, prompt, completion, cached, uncached)
            hour = ts[11:13] if len(ts) >= 13 else ""
            if hour.isdigit() and 0 <= int(hour) <= 23:
                hours[int(hour)] += 1

            norm = _normalize_record(obj)
            sess_umo = str(norm.get("umo") or "").strip() or "未知会话"
            _bump(
                by_session,
                sess_umo,
                prompt,
                completion,
                cached,
                uncached,
                duration,
            )
            by_session[sess_umo].update(
                {
                    "session_label": norm["session_label"],
                    "chat_type": norm["chat_type"],
                    "platform": str(obj.get("platform", "") or ""),
                }
            )

            # 同一个人可能改昵称：按 sender_id 归并，只显示最近一次的名字
            user_id = str(obj.get("sender_id") or "").strip()
            user_name = str(obj.get("sender_name") or obj.get("display") or "").strip()
            user_key = user_id or user_name or "未知用户"
            _bump(by_user, user_key, prompt, completion, cached, uncached, duration)
            _name_user(by_user[user_key], user_name, ts)

            # 模型名只有新版本记得到；老流水没这个字段，单独归到「没记到模型名」
            model_key = str(obj.get("model") or "").strip() or "没记到模型名"
            _bump(by_model, model_key, prompt, completion, cached, uncached, duration)

            called_tools = obj.get("called_tools") or []
            unique_tools: list[str] = []
            if isinstance(called_tools, list):
                unique_tools = [
                    t for t in dict.fromkeys(str(tname or "").strip() for tname in called_tools) if t
                ]
                tool_defs = {
                    str(td.get("name") or ""): str(td.get("source") or "")
                    for td in (obj.get("tools") or [])
                    if isinstance(td, dict)
                }
                if unique_tools:
                    req_tokens = prompt + completion
                    share_tokens = round(req_tokens / len(unique_tools))
                    for tkey in unique_tools:
                        trow = by_tool.setdefault(
                            tkey,
                            {
                                "calls": 0,
                                "tokens": 0,
                                "raw_tokens": 0,
                                "source": tool_defs.get(tkey) or _tool_source(tkey),
                            },
                        )
                        trow["calls"] += 1
                        trow["tokens"] += share_tokens
                        trow["raw_tokens"] += req_tokens
                        if date == today_str:
                            trow_t = by_tool_today.setdefault(
                                tkey,
                                {
                                    "calls": 0,
                                    "tokens": 0,
                                    "raw_tokens": 0,
                                    "source": tool_defs.get(tkey) or _tool_source(tkey),
                                },
                            )
                            trow_t["calls"] += 1
                            trow_t["tokens"] += share_tokens
                            trow_t["raw_tokens"] += req_tokens

            # 僵尸工具账本：本轮注入了哪些工具定义（无论是否被调用都先记「携带」）
            called_set = set(unique_tools)
            for td in obj.get("tools") or []:
                if not isinstance(td, dict):
                    continue
                tname = str(td.get("name") or "").strip()
                if not tname:
                    continue
                tdef_tokens = int(td.get("tokens") or 0)
                crow = tool_carried.setdefault(
                    tname,
                    {
                        "source": str(td.get("source") or "") or _tool_source(tname),
                        "carried_runs": 0,
                        "waste_tokens": 0,
                        "called_runs": 0,
                    },
                )
                _carry(crow, tname, tdef_tokens)
                if tname in called_set:
                    crow["called_runs"] += 1
                if date == today_str:
                    crow_t = tool_carried_today.setdefault(
                        tname,
                        {
                            "source": str(td.get("source") or "") or _tool_source(tname),
                            "carried_runs": 0,
                            "waste_tokens": 0,
                            "called_runs": 0,
                        },
                    )
                    _carry(crow_t, tname, tdef_tokens)
                    if tname in called_set:
                        crow_t["called_runs"] += 1

            t_rounds = _pick(obj, "tool_rounds") or 0
            totals["tool_rounds_total"] += max(0, t_rounds)

            if date == today_str:
                _bump(by_session_today, sess_umo, prompt, completion, cached, uncached, duration)
                by_session_today[sess_umo].update(
                    {
                        "session_label": norm["session_label"],
                        "chat_type": norm["chat_type"],
                        "platform": str(obj.get("platform", "") or ""),
                    }
                )
                _bump(by_user_today, user_key, prompt, completion, cached, uncached, duration)
                _name_user(by_user_today[user_key], user_name, ts)
                _bump(by_model_today, model_key, prompt, completion, cached, uncached, duration)
            totals["prompt_tokens"] += prompt
            totals["completion_tokens"] += completion
            totals["cached_tokens"] += cached or 0
            totals["uncached_tokens"] += uncached or 0
            totals["runs"] += 1
            if cached is not None or uncached is not None:
                totals["cache_runs"] += 1
            if estimated:
                totals["estimated_runs"] += 1

        return {
            "sorted_days": [(d, by_day[d]) for d in sorted(by_day.keys())],
            "by_session": by_session,
            "by_user": by_user,
            "by_model": by_model,
            "by_tool": by_tool,
            "tool_carried": tool_carried,
            "by_session_today": by_session_today,
            "by_user_today": by_user_today,
            "by_model_today": by_model_today,
            "by_tool_today": by_tool_today,
            "tool_carried_today": tool_carried_today,
            "totals": totals,
            "hours": hours,
            "unknown_model_runs": int((by_model.get("没记到模型名") or {}).get("runs") or 0),
            "today_str": today_str,
            "error": history_error,
        }

    def _chat_request_rows(self, since_utc: str) -> tuple[list[tuple], str]:
        """读主库 chat_request_stats（只读），带 30 秒缓存。

        走势页和暗账页要的是同一批行，以前各自扫一遍主库；
        现在合并成一次查询加短缓存，两个接口在同一个刷新里只会真正查一次。
        返回（行列表, 错误信息）；没找到主库或查询失败时行列表为空、错误信息非空。
        """
        now = time.time()
        cached = self._db_rows_cache
        if (
            cached is not None
            and cached.get("since") == since_utc
            and now - float(cached.get("at") or 0) < DB_ROWS_TTL
        ):
            return cached["rows"], cached["error"]

        rows: list[tuple] = []
        error = ""
        db_path = _resolve_db_path()
        if db_path is None:
            error = "找不到 AstrBot 主库 data_v4.db"
        else:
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
                logger.warning(f"[context_inspector] 读取主库失败: {e}")
                error = f"读取主库失败：{e}"
                rows = []

        self._db_rows_cache = {"since": since_utc, "at": now, "rows": rows, "error": error}
        return rows, error

    async def api_trend(self) -> dict:
        """三张走势卡的数据源：记账本记到的 / 偷偷用的 / 两个加起来（前端把前两个相加）。

        - ledger：流水按天聚合（口径同 usage：实际用量优先，缺失按估算兜底）
        - hidden：主库里最早一条流水之后的调用 − 记账本（同 shadow 口径），按天给出
          输入（命中缓存）/ 输入（未命中缓存）/ 输出 / 调用次数，以及
          插件自己调的、工具循环中间轮、查不到来源三段
        - 记账本记的比主库还多时（两边口径对不上）按 0 算，并把原始负值和天数带出去，
          界面好说明「这块算不出来」，不假装是 0
        """
        try:
            days = int(_query_get("days") or 0)
        except (TypeError, ValueError):
            days = 0
        if days <= 0:
            days = 30
        days = max(1, min(SHADOW_DAYS_MAX, days))

        since_local, since_utc = _local_since_utc(days)
        since_date = since_local.strftime("%Y-%m-%d")

        ledger_by_day: dict[str, dict] = {}
        first_record_dt: datetime | None = None
        estimated_runs = 0
        history_objs, history_error = self._history_objs()
        for obj in history_objs:
            ts = str(obj.get("updated_at") or "")
            rec_dt = _parse_local_ts(ts)
            if rec_dt is not None and (first_record_dt is None or rec_dt < first_record_dt):
                first_record_dt = rec_dt
            date = ts[:10]
            if len(date) != 10 or date < since_date:
                continue
            actual = obj.get("actual") or {}
            prompt = _pick(actual, "prompt_tokens")
            completion = _pick(actual, "completion_tokens") or 0
            if prompt is None:
                prompt = _pick(obj.get("estimate") or {}, "total") or 0
                estimated_runs += 1
            cache = obj.get("cache") or {}
            cached = _pick(cache, "cached_tokens")
            uncached = _pick(cache, "uncached_tokens")
            row = ledger_by_day.setdefault(
                date,
                {
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                    "uncached_tokens": 0,
                    "runs": 0,
                    "cache_runs": 0,
                },
            )
            row["prompt_tokens"] += prompt
            row["completion_tokens"] += completion
            row["cached_tokens"] += cached or 0
            row["uncached_tokens"] += uncached or 0
            row["runs"] += 1
            if cached is not None or uncached is not None:
                row["cache_runs"] += 1

        scoped_by_day: dict[str, dict] = {}
        unrecorded_tokens = 0
        unrecorded_calls = 0
        # 与暗账页查的是同一批行：合并成一次查询 + 30 秒缓存，别让两个接口各扫一遍主库
        db_rows, db_error = self._chat_request_rows(since_utc)
        if db_error:
            db_rows = []
        else:
            for created_at, _model, umo, plugin_id, status, tin_other, tin_cached, tout in db_rows:
                date = _utc_to_local_date(created_at)
                if not date:
                    continue
                other = int(tin_other or 0)
                cached = int(tin_cached or 0)
                out = int(tout or 0)
                tokens = other + cached + out
                completed = str(status or "") == "completed"

                # 最早一条流水之前的主库调用，记账本根本没可能记到，不算「偷偷用的」
                row_dt = _utc_to_local_dt(created_at)
                if first_record_dt is None or row_dt is None or row_dt < first_record_dt:
                    unrecorded_tokens += tokens
                    if completed:
                        unrecorded_calls += 1
                    continue

                plugin = str(plugin_id or "").strip()
                session = str(umo or "").strip()
                kind = "plugin" if plugin else ("nosession" if not session else "chat")
                row = scoped_by_day.setdefault(
                    date,
                    {
                        "other": 0,
                        "cached": 0,
                        "out": 0,
                        "calls": 0,
                        "cache_calls": 0,
                        "chat_tokens": 0,
                        "plugin_tokens": 0,
                        "nosession_tokens": 0,
                    },
                )
                row["other"] += other
                row["cached"] += cached
                row["out"] += out
                row[f"{kind}_tokens"] += tokens
                if completed:
                    row["calls"] += 1
                    # 主库这一行报了缓存字段才进命中率分母（没报不能当成 0% 命中）
                    if tin_cached is not None:
                        row["cache_calls"] += 1

        ledger_days: list[dict] = []
        hidden_days: list[dict] = []
        clamped_days = 0
        for date in sorted(set(ledger_by_day.keys()) | set(scoped_by_day.keys())):
            led = ledger_by_day.get(date) or {}
            sc = scoped_by_day.get(date) or {}
            l_prompt = int(led.get("prompt_tokens") or 0)
            l_comp = int(led.get("completion_tokens") or 0)
            l_cached = int(led.get("cached_tokens") or 0)
            l_uncached = int(led.get("uncached_tokens") or 0)
            l_runs = int(led.get("runs") or 0)
            l_total = l_prompt + l_comp

            raw_cached = int(sc.get("cached") or 0) - l_cached
            raw_other = int(sc.get("other") or 0) - l_uncached
            raw_out = int(sc.get("out") or 0) - l_comp
            raw_calls = int(sc.get("calls") or 0) - l_runs
            raw_cache_runs = int(sc.get("cache_calls") or 0) - int(led.get("cache_runs") or 0)
            if min(raw_cached, raw_other, raw_out, raw_calls) < 0:
                clamped_days += 1
            h_cached = max(raw_cached, 0)
            h_other = max(raw_other, 0)
            h_out = max(raw_out, 0)
            h_calls = max(raw_calls, 0)

            ledger_days.append(
                {
                    "date": date,
                    "prompt_tokens": l_prompt,
                    "completion_tokens": l_comp,
                    "cached_tokens": l_cached,
                    "uncached_tokens": l_uncached,
                    "runs": l_runs,
                    "cache_runs": int(led.get("cache_runs") or 0),
                }
            )
            hidden_days.append(
                {
                    "date": date,
                    "prompt_tokens": h_cached + h_other,
                    "completion_tokens": h_out,
                    "cached_tokens": h_cached,
                    "uncached_tokens": h_other,
                    "runs": h_calls,
                    "cache_runs": max(raw_cache_runs, 0),
                    "plugin_tokens": int(sc.get("plugin_tokens") or 0),
                    "nosession_tokens": int(sc.get("nosession_tokens") or 0),
                    "toolloop_tokens": max(int(sc.get("chat_tokens") or 0) - l_total, 0),
                }
            )

        today_date = datetime.now().strftime("%Y-%m-%d")
        ledger_today = next((r for r in ledger_days if r["date"] == today_date), None)
        hidden_today = next((r for r in hidden_days if r["date"] == today_date), None)

        return {
            "status": "ok",
            "data": {
                "days": days,
                "since": since_date,
                "available": not db_error,
                "reason": db_error,
                "history_error": history_error,
                "first_record_at": first_record_dt.strftime("%Y-%m-%d %H:%M") if first_record_dt else "",
                "ledger": ledger_days,
                "hidden": hidden_days,
                "today": {"date": today_date, "ledger": ledger_today, "hidden": hidden_today},
                "notes": {
                    "estimated_runs": estimated_runs,
                    "clamped_days": clamped_days,
                    "unrecorded_tokens": unrecorded_tokens,
                    "unrecorded_calls": unrecorded_calls,
                },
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
        first_record_dt: datetime | None = None
        history_objs, history_error = self._history_objs()
        for obj in history_objs:
            ts = str(obj.get("updated_at") or "")
            rec_dt = _parse_local_ts(ts)
            if rec_dt is not None and (first_record_dt is None or rec_dt < first_record_dt):
                first_record_dt = rec_dt
            date = ts[:10]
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
            "history_error": history_error,
            "first_record_at": first_record_dt.strftime("%Y-%m-%d %H:%M") if first_record_dt else "",
            "inspector": inspector,
        }

        # 与走势页共用同一次查询（30 秒内不重复扫主库）
        rows, db_error = self._chat_request_rows(since_utc)
        if db_error:
            return {"status": "ok", "data": {**base, "reason": db_error}}
        db_path = _resolve_db_path() or ""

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
            "scoped_tokens": 0,
            "unrecorded_tokens": 0,
            "unrecorded_calls": 0,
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
            completed = str(status or "") == "completed"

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
                    "failed_calls": 0,
                    "scoped_tokens": 0,
                    "chat_tokens": 0,
                    "chat_calls": 0,
                    "plugin_tokens": 0,
                    "plugin_calls": 0,
                    "nosession_tokens": 0,
                    "nosession_calls": 0,
                },
            )
            day["db_tokens"] += tokens
            totals["db_tokens"] += tokens
            totals["input_tokens"] += other + cached
            totals["cached_tokens"] += cached
            totals["output_tokens"] += out
            if completed:
                day["db_calls"] += 1
                totals["db_calls"] += 1
            else:
                day["failed_calls"] += 1
                totals["failed_calls"] += 1

            # 最早一条流水之前的主库调用，记账本根本没可能记到，不能算「偷偷用的」
            row_dt = _utc_to_local_dt(created_at)
            if first_record_dt is None or row_dt is None or row_dt < first_record_dt:
                totals["unrecorded_tokens"] += tokens
                if completed:
                    totals["unrecorded_calls"] += 1
                continue

            day["scoped_tokens"] += tokens
            day[f"{kind}_tokens"] += tokens
            totals["scoped_tokens"] += tokens
            totals[f"{kind}_tokens"] += tokens
            if completed:
                day[f"{kind}_calls"] += 1
                totals[f"{kind}_calls"] += 1

            if kind != "chat":
                src = by_source.setdefault(
                    source,
                    {
                        "source": source,
                        "kind": kind,
                        "tokens": 0,
                        "calls": 0,
                        "failed_calls": 0,
                        "input_tokens": 0,
                        "cached_tokens": 0,
                        "output_tokens": 0,
                    },
                )
                src["tokens"] += tokens
                src["input_tokens"] += other + cached
                src["cached_tokens"] += cached
                src["output_tokens"] += out
                if completed:
                    src["calls"] += 1
                else:
                    src["failed_calls"] += 1

                model_key = str(model or "未知模型")
                mrow = by_model.setdefault(
                    model_key, {"model": model_key, "tokens": 0, "calls": 0, "failed_calls": 0}
                )
                mrow["tokens"] += tokens
                if completed:
                    mrow["calls"] += 1
                else:
                    mrow["failed_calls"] += 1

        totals["inspector_tokens"] = insp_tokens
        totals["inspector_runs"] = insp_runs
        totals["hidden_tokens"] = max(totals["scoped_tokens"] - insp_tokens, 0)
        # 中间轮是差值：记账本记的比主库对话还多时（口径对不上）会出现负数，
        # 这时按 0 展示并把原值带出去，让界面能说明「这块算不出来」
        totals["toolloop_raw"] = totals["chat_tokens"] - insp_tokens
        totals["toolloop_tokens"] = max(totals["toolloop_raw"], 0)

        day_rows = []
        for date in sorted(set(by_day.keys()) | set(insp_by_day.keys()), reverse=True):
            db_row = by_day.get(date) or {}
            insp_row = insp_by_day.get(date) or {}
            insp_day_tokens = int(insp_row.get("tokens") or 0)
            db_day_tokens = int(db_row.get("db_tokens") or 0)
            scoped_day_tokens = int(db_row.get("scoped_tokens") or 0)
            day_rows.append(
                {
                    "date": date,
                    "db_tokens": db_day_tokens,
                    "db_calls": int(db_row.get("db_calls") or 0),
                    "failed_calls": int(db_row.get("failed_calls") or 0),
                    "chat_tokens": int(db_row.get("chat_tokens") or 0),
                    "plugin_tokens": int(db_row.get("plugin_tokens") or 0),
                    "nosession_tokens": int(db_row.get("nosession_tokens") or 0),
                    "inspector_tokens": insp_day_tokens,
                    "inspector_runs": int(insp_row.get("runs") or 0),
                    "unrecorded_tokens": db_day_tokens - scoped_day_tokens,
                    "recorded": bool(insp_row) or scoped_day_tokens > 0,
                    "hidden_tokens": max(scoped_day_tokens - insp_day_tokens, 0),
                }
            )

        today_date_str = datetime.now().strftime("%Y-%m-%d")
        by_source_today: dict[str, dict] = {}
        by_model_today: dict[str, dict] = {}
        for created_at, model, umo, plugin_id, status, tin_other, tin_cached, tout in rows:
            if _utc_to_local_date(created_at) != today_date_str:
                continue
            row_dt = _utc_to_local_dt(created_at)
            if first_record_dt is None or row_dt is None or row_dt < first_record_dt:
                continue
            plugin = str(plugin_id or "").strip()
            session = str(umo or "").strip()
            if not plugin and session:
                continue
            other = int(tin_other or 0)
            cached = int(tin_cached or 0)
            out = int(tout or 0)
            tokens = other + cached + out
            completed = str(status or "") == "completed"
            kind = "plugin" if plugin else "nosession"
            source = plugin if plugin else "（无会话调用）"
            srow = by_source_today.setdefault(source, {"source": source, "kind": kind, "tokens": 0, "calls": 0, "failed_calls": 0})
            srow["tokens"] += tokens
            if completed:
                srow["calls"] += 1
            else:
                srow["failed_calls"] += 1
            mkey = str(model or "未知模型")
            mrow = by_model_today.setdefault(mkey, {"model": mkey, "tokens": 0, "calls": 0, "failed_calls": 0})
            mrow["tokens"] += tokens
            if completed:
                mrow["calls"] += 1
            else:
                mrow["failed_calls"] += 1

        sources = sorted(by_source.values(), key=lambda r: r["tokens"], reverse=True)
        models = sorted(by_model.values(), key=lambda r: r["tokens"], reverse=True)
        sources_today = sorted(by_source_today.values(), key=lambda r: r["tokens"], reverse=True)
        models_today = sorted(by_model_today.values(), key=lambda r: r["tokens"], reverse=True)

        # 来源是「作者/插件目录」，换成插件页里那个看得懂的名字
        display_names = _plugin_display_names()
        for r in (*sources, *sources_today):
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
            "failed_calls": int(db_today.get("failed_calls") or 0),
            "chat_tokens": int(db_today.get("chat_tokens") or 0),
            "plugin_tokens": int(db_today.get("plugin_tokens") or 0),
            "nosession_tokens": int(db_today.get("nosession_tokens") or 0),
            "inspector_tokens": int(insp_today.get("tokens") or 0),
            "inspector_runs": int(insp_today.get("runs") or 0),
        }
        today_scoped = int(db_today.get("scoped_tokens") or 0)
        today["unrecorded_tokens"] = today["db_tokens"] - today_scoped
        today["recorded"] = bool(insp_today) or today_scoped > 0
        today["hidden_tokens"] = max(today_scoped - today["inspector_tokens"], 0)
        today["toolloop_tokens"] = max(today["chat_tokens"] - today["inspector_tokens"], 0)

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
                "history_error": history_error,
                "first_record_at": first_record_dt.strftime("%Y-%m-%d %H:%M") if first_record_dt else "",
                "inspector": inspector,
                "totals": totals,
                "today": today,
                "day_rows": day_rows,
                "by_source": sources[:RANK_LIMIT],
                "source_total": len([r for r in sources if r.get("kind") == "plugin"]),
                "by_model": models[:RANK_LIMIT],
                "model_total": len(models),
                "by_source_today": sources_today[:RANK_LIMIT],
                "source_total_today": len([r for r in sources_today if r.get("kind") == "plugin"]),
                "by_model_today": models_today[:RANK_LIMIT],
                "model_total_today": len(models_today),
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
        objs, _ = self._history_objs()
        total_runs = 0
        # 文件按时间追加写：从尾部往前扫，凑够 20 条就只计数、不再解析整条记录。
        # 以前是整文件遍历 + 每条完整 normalize + reverse，流水一长就跟着线性变慢。
        for obj in reversed(objs):
            if str(obj.get("umo") or "") != umo:
                continue
            total_runs += 1
            if len(runs) < 20:
                runs.append(_normalize_record(obj))
        return {
            "status": "ok",
            "data": {
                "umo": umo,
                "record": record,
                "runs": runs,
                "total_runs": total_runs,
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
            self._write_history(self._trim_lines(lines, days))
        except Exception as e:
            logger.warning(f"[context_inspector] 裁剪流水失败: {e}")
        return {
            "status": "ok",
            "data": {"keep_days": days, "history_count": self._history_count},
        }

    async def api_export(self) -> dict:
        """把某一天的运行流水导出成表格（CSV 文本，前端自己下载）。

        支持 date（默认最近一天）和 chat_type（all/group/private/unknown）。
        """
        objs, history_error = self._history_objs()
        if history_error:
            return {"status": "error", "message": f"读不到流水：{history_error}"}

        wanted = str(_query_get("date") or "")
        dates = {
            d
            for d in ((str(obj.get("updated_at") or "")[:10] or "未知日期") for obj in objs)
            if len(d) == 10 and d[4] == "-"
        }
        if not wanted or wanted not in dates:
            wanted = max(dates) if dates else ""

        chat_type = str(_query_get("chat_type") or "all")
        if chat_type not in ("all", "group", "private", "unknown"):
            chat_type = "all"

        rows = []
        for obj in objs:
            if wanted and (str(obj.get("updated_at") or "")[:10] or "未知日期") != wanted:
                continue
            if chat_type != "all" and _infer_chat_type(obj) != chat_type:
                continue
            rows.append(_normalize_record(obj))

        header = [
            "时间",
            "会话",
            "类型",
            "用户",
            "模型",
            "输入 token",
            "输出 token",
            "缓存命中",
            "缓存未命中",
            "耗时(秒)",
            "估算合计",
            "工具调用次数",
            "实际调用工具",
        ]

        def cell(value: Any) -> str:
            text = "" if value is None else str(value)
            # 防公式注入：会话名/昵称/工具名可能以 = + - @ 开头，Excel 会当公式执行
            if text[:1] in ("=", "+", "-", "@", "\t", "\r"):
                text = "'" + text
            if any(ch in text for ch in ',"\n'):
                return '"' + text.replace('"', '""') + '"'
            return text

        lines = [",".join(header)]
        for r in rows:
            actual = r.get("actual") or {}
            cache = r.get("cache") or {}
            est = r.get("estimate") or {}
            dur = r.get("duration_ms")
            called = r.get("called_tools") or []
            called_str = " / ".join(str(x) for x in called) if isinstance(called, list) else ""
            lines.append(
                ",".join(
                    [
                        cell(r.get("updated_at")),
                        cell(r.get("session_label") or r.get("display") or r.get("umo")),
                        cell({"group": "群聊", "private": "私聊"}.get(r.get("chat_type"), "其他")),
                        cell(r.get("sender_name") or r.get("display") or r.get("sender_id")),
                        cell(r.get("model") or ""),
                        cell(_pick(actual, "prompt_tokens")),
                        cell(_pick(actual, "completion_tokens")),
                        cell(_pick(cache, "cached_tokens")),
                        cell(_pick(cache, "uncached_tokens")),
                        cell(f"{(int(dur) / 1000):.1f}" if dur else ""),
                        cell(_pick(est, "total")),
                        cell(_pick(r, "tool_rounds") or 0),
                        cell(called_str),
                    ]
                )
            )

        return {
            "status": "ok",
            "data": {
                "date": wanted,
                "chat_type": chat_type,
                "count": len(rows),
                # 带 BOM：Excel 直接双击打开不会乱码
                "csv": "\ufeff" + "\n".join(lines) + "\n",
                "filename": f"token记账本_{wanted or '全部'}.csv",
            },
        }

    async def api_clear(self) -> dict:
        self._records.clear()
        self._dropped_total = 0
        self._save()
        try:
            self._write_history([])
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
        """LLM 请求时：抓取本轮请求快照（分段估算、工具定义、上下文载入），并挂上多轮工具链累计器。"""
        try:
            umo = str(getattr(event, "unified_msg_origin", "") or "")
            if not umo:
                return
            system_prompt = str(getattr(req, "system_prompt", "") or "")
            prompt = str(getattr(req, "prompt", "") or "")
            extra = ""
            image_count = 0
            extra_parts = getattr(req, "extra_user_content_parts", None) or []
            if extra_parts:
                image_count += _count_images_in_content(list(extra_parts))
                for part in extra_parts:
                    extra += _text_of(part)
            image_count += _count_image_urls(getattr(req, "image_urls", None) or [])

            history_tokens = 0
            history_chars = 0
            history_count = 0
            for msg in (getattr(req, "contexts", None) or []):
                text = _msg_text(msg)
                history_chars += len(text)
                history_tokens += _est_tokens(text)
                history_count += 1
                image_count += _msg_image_count(msg)

            tools = self._collect_tools(req)
            tools_tokens = sum(t["tokens"] for t in tools)
            media_tokens = image_count * IMAGE_EST_TOKENS

            estimate = {
                "system": _est_tokens(system_prompt),
                "history": history_tokens,
                "extra": _est_tokens(extra),
                "prompt": _est_tokens(prompt),
                "tools": tools_tokens,
                "media": media_tokens,
                "image_count": image_count,
            }
            estimate["total"] = (
                estimate["system"]
                + estimate["history"]
                + estimate["extra"]
                + estimate["prompt"]
                + estimate["tools"]
                + estimate["media"]
            )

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

            # 初始化或继承同一事件的多轮工具调用链累计器
            chain = event.get_extra(CHAIN_KEY)
            if not isinstance(chain, dict):
                chain = {
                    "rounds": 0,
                    "tool_rounds": 0,
                    "called_tools": [],
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                    "uncached_tokens": 0,
                    "has_usage": False,
                    "has_cache": False,
                    "estimate_sum": {
                        "system": 0,
                        "history": 0,
                        "extra": 0,
                        "prompt": 0,
                        "tools": 0,
                        "media": 0,
                        "image_count": 0,
                        "total": 0,
                    },
                }
                event.set_extra(CHAIN_KEY, chain)

            est_acc = chain.setdefault(
                "estimate_sum",
                {
                    "system": 0,
                    "history": 0,
                    "extra": 0,
                    "prompt": 0,
                    "tools": 0,
                    "media": 0,
                    "image_count": 0,
                    "total": 0,
                },
            )
            for k in ("system", "history", "extra", "prompt", "tools", "media", "image_count", "total"):
                est_acc[k] = int(est_acc.get(k) or 0) + int(estimate.get(k) or 0)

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
                "model": str(getattr(req, "model", "") or ""),
                "estimate": dict(est_acc),
                "estimate_last_round": estimate,
                "actual": None,
                "cache": None,
                "ctx_load": ctx_load,
                "tools": tools,
                "history_messages": history_count,
                "history_chars": history_chars,
                "llm_rounds": chain.get("rounds", 0) + 1,
                "tool_rounds": chain.get("tool_rounds", 0),
                "called_tools": list(chain.get("called_tools") or []),
            }
            self._records[umo] = record
            self._records.move_to_end(umo, last=False)
            while len(self._records) > self._max_records():
                self._records.popitem()
                self._dropped_total += 1
            self._schedule_save()
            event.set_extra(PENDING_KEY, umo)
            if not event.get_extra(START_KEY):
                event.set_extra(START_KEY, time.monotonic())
        except Exception as e:
            logger.error(f"[context_inspector] 采集请求失败: {e}", exc_info=True)

    @_hook("on_using_llm_tool")
    async def track_tool_call(self, event: AstrMessageEvent, tool: Any = None, tool_args: dict | None = None):
        """调用工具前：把工具名记进本轮工具链。

        on_llm_response 只在最终无工具回复时触发（工具轮不触发），所以工具调用
        必须在 on_using_llm_tool 这里采，否则 called_tools 恒为空、僵尸工具榜全误判。
        """
        try:
            umo = event.get_extra(PENDING_KEY)
            if not umo:
                return
            chain = event.get_extra(CHAIN_KEY)
            if not isinstance(chain, dict):
                return
            name = str(getattr(tool, "name", "") or _get(tool, "name") or "").strip()
            if not name:
                return
            called = chain.setdefault("called_tools", [])
            if name not in called:
                called.append(name)
            chain["tool_rounds"] = int(chain.get("tool_rounds") or 0) + 1
            record = self._records.get(umo)
            if record:
                record["tool_rounds"] = chain["tool_rounds"]
                record["called_tools"] = list(called)
                self._schedule_save()
        except Exception as e:
            logger.debug(f"[context_inspector] 记录工具调用失败: {e}")

    @filter.on_llm_response(priority=-500)
    async def attach_usage(self, event: AstrMessageEvent, resp):
        """LLM 响应后：把真实 token 用量与缓存命中记到会话记录，整链跑完再落一条运行流水。"""
        try:
            umo = event.get_extra(PENDING_KEY)
            if not umo:
                return
            record = self._records.get(umo)
            if not record:
                # 记录已被挤出上限：清掉待记标记，别让它一直挂着
                event.set_extra(PENDING_KEY, None)
                return

            chain = event.get_extra(CHAIN_KEY)
            if not isinstance(chain, dict):
                chain = {
                    "rounds": 0,
                    "tool_rounds": 0,
                    "called_tools": [],
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "cached_tokens": 0,
                    "uncached_tokens": 0,
                    "has_usage": False,
                    "has_cache": False,
                }
                event.set_extra(CHAIN_KEY, chain)

            chain["rounds"] = int(chain.get("rounds") or 0) + 1
            usage = _collect_usage(resp)
            if usage:
                chain["has_usage"] = True
                chain["prompt_tokens"] += int(usage.get("prompt_tokens") or 0)
                chain["completion_tokens"] += int(usage.get("completion_tokens") or 0)
                if usage.get("cached_tokens") is not None or usage.get("uncached_tokens") is not None:
                    chain["has_cache"] = True
                    chain["cached_tokens"] += int(usage.get("cached_tokens") or 0)
                    chain["uncached_tokens"] += int(usage.get("uncached_tokens") or 0)

            tc_raw = getattr(resp, "tools_call_name", None)
            if not tc_raw:
                raw_comp = getattr(resp, "raw_completion", None)
                choices = getattr(raw_comp, "choices", None) or []
                if choices:
                    first_choice = choices[0]
                    msg = (
                        first_choice.get("message")
                        if isinstance(first_choice, dict)
                        else getattr(first_choice, "message", None)
                    )
                    raw_tcs = (
                        (msg.get("tool_calls") if isinstance(msg, dict) else getattr(msg, "tool_calls", None))
                        or []
                    )
                    extracted = []
                    for tc in raw_tcs:
                        fn = tc.get("function") if isinstance(tc, dict) else getattr(tc, "function", None)
                        fname = (fn.get("name") if isinstance(fn, dict) else getattr(fn, "name", None)) or ""
                        if fname:
                            extracted.append(str(fname))
                    if extracted:
                        tc_raw = extracted
            if tc_raw:
                # 工具调用中间响应：记录触发的工具名与轮次，累计本轮 token 后继续等待后续轮次
                names = tc_raw if isinstance(tc_raw, (list, tuple)) else [tc_raw]
                called = chain.setdefault("called_tools", [])
                fresh = []
                for raw_name in names:
                    tname = str(raw_name or "").strip()
                    if tname and tname not in called:
                        called.append(tname)
                        fresh.append(tname)
                # 走 on_using_llm_tool 的 runner 已经在工具调用时记过轮次，这里不重复加
                if fresh:
                    chain["tool_rounds"] = int(chain.get("tool_rounds") or 0) + 1
                record["llm_rounds"] = chain["rounds"]
                record["tool_rounds"] = chain["tool_rounds"]
                record["called_tools"] = list(called)
                self._schedule_save()
                return

            started = event.get_extra(START_KEY)
            if started:
                record["duration_ms"] = int((time.monotonic() - started) * 1000)
                event.set_extra(START_KEY, None)
            # 响应里带的才是这次真正用的模型（请求里的 model 只是覆盖项，可能为空）
            model = _resp_model(resp)
            if model:
                record["model"] = model

            record["llm_rounds"] = chain["rounds"]
            record["tool_rounds"] = int(chain.get("tool_rounds") or 0)
            record["called_tools"] = list(chain.get("called_tools") or [])

            if chain.get("has_usage"):
                tot_prompt = int(chain["prompt_tokens"])
                tot_comp = int(chain["completion_tokens"])
                record["actual"] = {
                    "prompt_tokens": tot_prompt,
                    "completion_tokens": tot_comp,
                }
                if chain.get("has_cache"):
                    tot_cached = int(chain["cached_tokens"])
                    tot_uncached = int(chain["uncached_tokens"])
                    c_sum = tot_cached + tot_uncached
                    record["cache"] = {
                        "cached_tokens": tot_cached,
                        "uncached_tokens": tot_uncached,
                        "hit_rate": round(tot_cached / c_sum, 4) if c_sum > 0 else None,
                    }
            if _AGENT_DONE_HOOK:
                # 工具中间轮不会触发 on_llm_response，只有收尾的 on_agent_done 才看得到
                # 整条链究竟跑了几轮。这里先不落流水，把链留着交给 on_agent_done 统一收尾。
                chain["finished"] = True
                self._schedule_save()
                return
            self._history_append(record)
            self._schedule_save()
            event.set_extra(PENDING_KEY, None)
            event.set_extra(CHAIN_KEY, None)
        except Exception as e:
            logger.error(f"[context_inspector] 记录 usage 失败: {e}", exc_info=True)

    # ---------- 运行收尾：真实调用轮次 + 落流水 ----------

    @staticmethod
    def _count_assistant(run_context: Any) -> int:
        """数一数 run_context 里现在有多少条 assistant 消息（每轮 LLM 各追加一条）。"""
        total = 0
        for msg in getattr(run_context, "messages", None) or []:
            role = msg.get("role") if isinstance(msg, dict) else getattr(msg, "role", "")
            if str(role or "") == "assistant":
                total += 1
        return total

    @_hook("on_agent_begin")
    async def mark_run_begin(self, event: AstrMessageEvent, run_context: Any = None):
        """Agent 开跑前记下上下文里已有的 assistant 条数，用来算本轮真实调用轮次。"""
        try:
            event.set_extra(BEGIN_KEY, self._count_assistant(run_context))
        except Exception as e:
            logger.debug(f"[context_inspector] 记录初始轮次失败: {e}")

    @_hook("on_agent_done")
    async def finish_run(self, event: AstrMessageEvent, run_context: Any = None, response: Any = None):
        """Agent 跑完（含出错/取消）时收尾：算出真实 LLM 轮次，再落一条运行流水。

        工具调用链里每一轮都会往 run_context.messages 追加一条 assistant 消息，
        所以「结束时 assistant 条数 − 开跑时 assistant 条数」就是这条链真实的模型调用轮次。
        以前只在 on_llm_response 里累加，而它只在最终无工具回复时才触发，于是永远是 1。
        """
        try:
            umo = event.get_extra(PENDING_KEY)
            if not umo:
                return
            chain = event.get_extra(CHAIN_KEY)
            if not isinstance(chain, dict):
                chain = {}
            record = self._records.get(umo)
            if record is not None:
                rounds = max(1, int(chain.get("rounds") or 0))
                try:
                    base = int(event.get_extra(BEGIN_KEY) or 0)
                    rounds = max(rounds, self._count_assistant(run_context) - base)
                except Exception:
                    pass
                record["llm_rounds"] = rounds
                record["tool_rounds"] = int(chain.get("tool_rounds") or 0)
                record["called_tools"] = list(chain.get("called_tools") or [])
                # 只有拿到过最终回复（有真实用量）的运行才落流水，出错中断的和以前一样不记
                if chain.get("finished"):
                    self._history_append(record)
                self._schedule_save()
            event.set_extra(PENDING_KEY, None)
            event.set_extra(CHAIN_KEY, None)
            event.set_extra(BEGIN_KEY, None)
        except Exception as e:
            logger.error(f"[context_inspector] 收尾记录失败: {e}", exc_info=True)
