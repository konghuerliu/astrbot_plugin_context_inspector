"""Token 记账本：记录每个会话每轮请求的真实 prompt token、缓存命中、上下文载入与工具定义占用估算。

数据视图（插件页 views/inspector）：
- 概览：真实 prompt/completion token、缓存命中(A)、耗时、分段估算、工具明细
- 上下文载入：会话存储历史 vs 本轮载入上下文(B)
- 存储状态：本插件记录缓存情况(C)
- 偷偷用的：主库 chat_request_stats 里本插件没记下来的调用(D)
"""

import asyncio
import functools
import hashlib
import inspect
import json
import os
import re
import sqlite3
import threading
import time
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, filter

try:  # MessageChain 在部分老版本里不从 astrbot.api.event 导出
    from astrbot.api.event import MessageChain
except Exception:  # pragma: no cover
    try:
        from astrbot.core.message.message_event_result import MessageChain
    except Exception:
        MessageChain = None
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
HISTORY_CACHE_MAX_BYTES = 128 * 1024 * 1024  # 解析结果只在文件小于这个体积时缓存，避免长期占内存
RANK_LIMIT = 200  # 会话/用户消耗榜最多返回多少条（界面自己滚动）
SHADOW_DAYS_MAX = 365  # 偷偷用的最多回溯多少天
USAGE_CACHE_MAX = 8  # usage 聚合缓存多少个（文件指纹 + 筛选）组合，流水一变自动失效
TOOLS_REF_MAX = 500  # 工具定义按 hash 存几份，超了淘汰「最久没被登记」的那套（最近用过的保留）
DB_ROWS_TTL = 30  # 主库 chat_request_stats 查询结果的复用秒数（shadow 与 trend 共用一次查询）
BUDGET_PUSH_COOLDOWN = 120  # 超预算主动推送的检查间隔（秒），避免每条流水都算一遍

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


# ---------- 单价（按模型可单独定价）与长期按天账本 ----------

PRICE_FIELDS = ("in", "cache", "out")
DAILY_LEDGER_VERSION = 1
DAILY_LEDGER_MAX_MODELS = 500
PRICES_VERSION = 1

# 内置常见模型单价预设（元 / 百万 token：输入未命中 / 缓存命中 / 输出）。
# 按模型名（去掉 provider/ 前缀后）包含的前缀模糊匹配，取最长匹配；
# 用户填写的模型单价 > 用户默认单价 > 内置预设。数值为常见公开报价的近似值，可在界面覆盖。
PRICE_PRESETS: tuple[tuple[str, float, float, float], ...] = (
    ("deepseek-reasoner", 4.0, 1.0, 16.0),
    ("deepseek-r1", 4.0, 1.0, 16.0),
    ("deepseek-v3", 2.0, 0.5, 8.0),
    ("deepseek-chat", 2.0, 0.5, 8.0),
    ("deepseek", 2.0, 0.5, 8.0),
    ("gpt-4o-mini", 1.05, 0.53, 4.2),
    ("gpt-4o", 17.5, 8.75, 70.0),
    ("gpt-4.1-mini", 2.8, 0.7, 11.2),
    ("gpt-4.1", 14.0, 3.5, 56.0),
    ("gpt-4-turbo", 70.0, 35.0, 210.0),
    ("gpt-3.5", 3.5, 1.75, 10.5),
    ("gpt-5-mini", 1.75, 0.18, 14.0),
    ("gpt-5", 8.75, 0.88, 70.0),
    ("o4-mini", 7.7, 1.93, 30.8),
    ("o3-mini", 7.7, 1.93, 30.8),
    ("o3", 14.0, 3.5, 56.0),
    ("o1-mini", 7.7, 3.85, 30.8),
    ("o1", 105.0, 52.5, 420.0),
    ("gemini-2.5-pro", 8.75, 2.19, 70.0),
    ("gemini-2.5-flash", 2.1, 0.53, 17.5),
    ("gemini-2.0-flash", 0.7, 0.18, 2.8),
    ("gemini-1.5-pro", 8.75, 2.19, 35.0),
    ("gemini-1.5-flash", 0.53, 0.13, 2.1),
    ("gemini", 2.1, 0.53, 17.5),
    ("claude-3-5-haiku", 5.6, 0.56, 28.0),
    ("claude-3-5-sonnet", 21.0, 2.1, 105.0),
    ("claude-sonnet", 21.0, 2.1, 105.0),
    ("claude-opus", 105.0, 10.5, 525.0),
    ("claude-haiku", 5.6, 0.56, 28.0),
    ("claude", 21.0, 2.1, 105.0),
    ("qwen-max", 2.4, 0.6, 9.6),
    ("qwen-plus", 0.8, 0.2, 2.0),
    ("qwen-turbo", 0.3, 0.075, 0.6),
    ("qwen-long", 0.5, 0.1, 2.0),
    ("qwen3", 1.0, 0.25, 4.0),
    ("qwen", 0.8, 0.2, 2.0),
    ("glm-4-plus", 5.0, 1.0, 5.0),
    ("glm-4-flash", 0.0, 0.0, 0.0),
    ("glm-4", 2.0, 0.5, 8.0),
    ("glm", 2.0, 0.5, 8.0),
    ("kimi", 2.0, 0.5, 10.0),
    ("moonshot", 2.0, 0.5, 10.0),
    ("minimax", 1.0, 0.2, 8.0),
    ("doubao", 0.8, 0.2, 2.0),
    ("hunyuan", 0.8, 0.2, 2.0),
    ("ernie", 0.8, 0.2, 2.0),
    ("mistral", 2.5, 0.5, 10.0),
    ("llama", 2.5, 0.5, 10.0),
)


def _price_presets_payload() -> list[dict]:
    """内置单价预设（给前端 priceFor 同口径使用）。"""
    return [{"prefix": p, "in": i, "cache": c, "out": o} for p, i, c, o in PRICE_PRESETS]


def _preset_for(model: Any) -> tuple[float, float, float] | None:
    """按模型名前缀模糊匹配内置单价预设；取最长匹配，匹配不到返回 None。"""
    name = str(model or "").strip().lower()
    if not name:
        return None
    tail = name.rsplit("/", 1)[-1]
    best: tuple[float, float, float] | None = None
    best_len = 0
    for prefix, pin, pcache, pout in PRICE_PRESETS:
        if prefix in tail and len(prefix) > best_len:
            best = (pin, pcache, pout)
            best_len = len(prefix)
    return best


def _price_num(value: Any) -> float:
    """单价只接受非负有限数，坏值按 0。"""
    try:
        f = float(value)
    except (TypeError, ValueError):
        return 0.0
    if f != f or f in (float("inf"), float("-inf")) or f < 0:
        return 0.0
    return min(f, 1e9)


def _sanitize_prices(raw: Any) -> dict:
    """把单价设置整理成 {"default": {"in","cache","out"}, "models": {模型: {...}}}。

    模型条目里没填的字段留空，计价时回退到默认单价；
    扁平写法 {"in":..,"cache":..,"out":..} 兼容成默认单价。
    """
    out: dict = {"default": {"in": 0.0, "cache": 0.0, "out": 0.0}, "models": {}}
    if not isinstance(raw, dict):
        return out
    default = raw.get("default")
    if isinstance(default, dict):
        for k in PRICE_FIELDS:
            out["default"][k] = _price_num(default.get(k))
    elif any(k in raw for k in PRICE_FIELDS):
        for k in PRICE_FIELDS:
            out["default"][k] = _price_num(raw.get(k))
    models = raw.get("models")
    if isinstance(models, dict):
        for name, val in list(models.items())[:DAILY_LEDGER_MAX_MODELS]:
            key = str(name or "").strip()[:128]
            if not key or not isinstance(val, dict):
                continue
            entry: dict = {}
            for k in PRICE_FIELDS:
                if k in val and val.get(k) not in (None, ""):
                    entry[k] = _price_num(val.get(k))
            if entry:
                out["models"][key] = entry
    return out


def _price_for(prices: dict, model: Any = None) -> tuple[float, float, float]:
    """某个模型的实际单价（元 / 百万 token）：模型条目 > 用户默认单价 > 内置预设。"""
    default = prices.get("default") if isinstance(prices, dict) else None
    default = default if isinstance(default, dict) else {}
    key = str(model or "").strip()
    models = prices.get("models") if isinstance(prices, dict) else None
    entry = models.get(key) if isinstance(models, dict) and key else None
    entry = entry if isinstance(entry, dict) else {}
    preset = _preset_for(key)
    preset = preset or (0.0, 0.0, 0.0)
    idx = {"in": 0, "cache": 1, "out": 2}

    def pick(name: str) -> float:
        if name in entry:
            return _price_num(entry.get(name))
        dv = _price_num(default.get(name))
        if dv > 0:
            return dv
        return preset[idx[name]]

    return (pick("in"), pick("cache"), pick("out"))


def _has_prices(prices: dict) -> bool:
    """内置预设或默认/模型单价任一有值就算「有单价」（内置预设让它开箱即用）。"""
    if PRICE_PRESETS:
        return True
    if not isinstance(prices, dict):
        return False
    default = prices.get("default") or {}
    if any(_price_num(default.get(k)) > 0 for k in PRICE_FIELDS):
        return True
    for entry in (prices.get("models") or {}).values():
        if isinstance(entry, dict) and any(_price_num(entry.get(k)) > 0 for k in PRICE_FIELDS):
            return True
    return False


def _cost_of_row(row: Any, prices: dict, model: Any = None) -> float:
    """一行的费用：有 models 拆分就逐模型计价，否则按行上的 model（或给定 model）计价。"""
    if not isinstance(row, dict):
        return 0.0
    models = row.get("models")
    if isinstance(models, dict) and models:
        total = 0.0
        for mname, m in models.items():
            if not isinstance(m, dict):
                continue
            total += _row_cost(
                int(m.get("prompt_tokens") or 0),
                int(m.get("cached_tokens") or 0),
                int(m.get("completion_tokens") or 0),
                _price_for(prices, mname),
            )
        return total
    return _row_cost(
        int(row.get("prompt_tokens") or 0),
        int(row.get("cached_tokens") or 0),
        int(row.get("completion_tokens") or 0),
        _price_for(prices, model or row.get("model")),
    )


def _fmt_tokens(n: Any, decimals: int = 1) -> str:
    """token 数转成「万 / 亿」的短写法，聊天里好读。"""
    try:
        v = int(n or 0)
    except (TypeError, ValueError):
        v = 0
    if v >= 100_000_000:
        return f"{v / 100_000_000:.2f}亿"
    if v >= 10_000:
        return f"{v / 10_000:.{max(0, min(4, int(decimals)))}f}万"
    return str(v)


def _sanitize_daily_row(raw: Any) -> dict:
    """把长期账本的一天整理成固定结构；坏数据按 0 处理。"""

    def _int(v: Any) -> int:
        try:
            return max(0, int(v or 0))
        except (TypeError, ValueError):
            return 0

    row = {
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "cached_tokens": 0,
        "uncached_tokens": 0,
        "runs": 0,
        "cache_runs": 0,
        "models": {},
    }
    if not isinstance(raw, dict):
        return row
    for k in ("prompt_tokens", "completion_tokens", "cached_tokens", "uncached_tokens", "runs", "cache_runs"):
        row[k] = _int(raw.get(k))
    models = raw.get("models")
    if isinstance(models, dict):
        for name, m in list(models.items())[:DAILY_LEDGER_MAX_MODELS]:
            key = str(name or "").strip()[:128] or "没记到模型名"
            if not isinstance(m, dict):
                continue
            row["models"][key] = {
                "prompt_tokens": _int(m.get("prompt_tokens")),
                "completion_tokens": _int(m.get("completion_tokens")),
                "cached_tokens": _int(m.get("cached_tokens")),
                "runs": _int(m.get("runs")),
            }
    return row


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
    # 返回副本：调用方可能把缓存里的 dict 直接传进来，不能改共享缓存
    obj = dict(obj)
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


def _valid_date(value: Any) -> str:
    """校验 YYYY-MM-DD（必须是真实存在的日期）；不合法返回空串。"""
    text = str(value or "").strip()
    if (
        len(text) == 10
        and text[4] == "-"
        and text[7] == "-"
        and text[:4].isdigit()
        and text[5:7].isdigit()
        and text[8:].isdigit()
    ):
        try:
            datetime.strptime(text, "%Y-%m-%d")
        except ValueError:
            return ""
        return text
    return ""


def _obj_date(obj: Any) -> str:
    """一条流水的日期（YYYY-MM-DD），取不到时返回「未知日期」。"""
    d = str(_get(obj, "updated_at") or "")
    return (d[:10] if len(d) >= 10 and d[4] == "-" else None) or "未知日期"


def _date_in_range(d: str, date_from: str, date_to: str) -> bool:
    """日期是否落在 [date_from, date_to] 内；「未知日期」不参与区间。"""
    if d == "未知日期":
        return False
    if date_from and d < date_from:
        return False
    if date_to and d > date_to:
        return False
    return True


def _index_by_date(objs: list[dict]) -> dict[str, list[dict]]:
    """把流水按 updated_at 的日期分桶（只存引用，不复制内容）。

    大流水下「只要最近 31 天」这类查询不必再扫整份文件，直接取几天的桶即可。
    """
    index: dict[str, list[dict]] = {}
    for obj in objs:
        if not isinstance(obj, dict):
            continue
        index.setdefault(str(obj.get("updated_at") or "")[:10], []).append(obj)
    return index


def _session_key(obj: Any) -> str:
    """一条流水归属的会话键；旧记录没有 umo 时归到「（无会话）」一组，别让它从明细里消失。"""
    return str(_get(obj, "umo") or "").strip() or "（无会话）"


def _history_match(obj: Any, chat_type: str = "all", model: str = "", keyword: str = "") -> bool:
    """流水筛选：会话类型 / 模型 / 关键词（会话名、用户、模型、工具、会话 ID 任一包含即命中）。"""
    if chat_type != "all" and _infer_chat_type(obj) != chat_type:
        return False
    if model and str(_get(obj, "model") or "") != model:
        return False
    kw = (keyword or "").strip().lower()
    if kw:
        hay = [
            _get(obj, "session_label") or "",
            _get(obj, "display") or "",
            _get(obj, "umo") or "",
            _get(obj, "sender_name") or "",
            _get(obj, "sender_id") or "",
            _get(obj, "model") or "",
        ]
        called = _get(obj, "called_tools") or []
        if isinstance(called, list):
            hay.extend(called)
        elif isinstance(called, str):
            hay.append(called)
        if not any(kw in str(s).lower() for s in hay):
            return False
    return True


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
    version="2.2.5",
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
        self._daily_file = Path(data_dir) / "daily.json"
        self._prices_file = Path(data_dir) / "prices.json"
        self._backup_dir = Path(data_dir) / "backup"
        self._records: OrderedDict[str, dict] = OrderedDict()
        self._dropped_total = 0
        self._saved_at = ""
        self._history_count = 0
        self._history_cache: dict | None = None
        self._history_first_date: str | None = None
        # 读盘 / 聚合已经挪到线程池执行（不占 AstrBot 事件循环），
        # 这里用可重入锁保证同一时刻只有一个线程在解析流水、改缓存
        self._history_lock = threading.RLock()
        # 长期账本与记录落盘各用一把锁：账本可能被后台线程更新、也可能被事件循环的钩子更新
        self._daily_lock = threading.RLock()
        self._save_lock = threading.RLock()
        self._backup_lock = threading.RLock()
        self._tools_refs: dict[str, list] | None = None
        self._db_rows_cache: dict | None = None
        self._db_agg_cache: dict | None = None
        self._usage_cache: OrderedDict[tuple, dict] = OrderedDict()
        self._daily_ledger: dict[str, dict] = {}
        self._prices: dict = _sanitize_prices(None)
        self._dirty = False
        self._save_timer: asyncio.TimerHandle | None = None
        self._daily_dirty = False
        self._daily_timer: asyncio.TimerHandle | None = None
        self._budget_cache: dict | None = None
        self._budget_warned: set[str] = set()
        # 超预算主动推送：记住「上次在哪个会话发过看汇总」作为推送目标，并记录今天已经提醒过哪些档
        self._push_file = Path(data_dir) / "push_state.json"
        self._push_state: dict = {}
        self._budget_push_at = 0.0
        self._load()
        self._load_push_state()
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

    def _budget_cfg(self) -> tuple[float, float]:
        """日/月费用预算（元）；0 表示不设。"""
        def num(key: str) -> float:
            try:
                v = float(self.config.get(key, 0) or 0)
            except (TypeError, ValueError):
                return 0.0
            if v != v or v < 0:
                return 0.0
            return min(v, 1e9)
        return num("budget_daily"), num("budget_monthly")

    def _auto_backup(self) -> bool:
        try:
            return bool(self.config.get("auto_backup", True))
        except Exception:
            return True

    def _backup_keep(self) -> int:
        try:
            v = int(self.config.get("backup_keep", 7))
        except (TypeError, ValueError):
            v = 7
        return max(1, min(60, v))

    def _backup_files(self) -> list[Path]:
        if not self._backup_dir.is_dir():
            return []
        try:
            def key(p: Path):
                try:
                    return (p.stat().st_mtime, p.name)
                except OSError:
                    return (0.0, p.name)

            return sorted(self._backup_dir.glob("backup-*.zip"), key=key, reverse=True)
        except OSError:
            return []

    def _backup_info(self) -> dict:
        files = self._backup_files()
        if not files:
            return {"last": "", "at": "", "count": 0, "bytes": 0}
        try:
            at = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(files[0].stat().st_mtime))
        except OSError:
            at = ""
        total = 0
        for f in files:
            try:
                total += f.stat().st_size
            except OSError:
                pass
        return {"last": files[0].name, "at": at, "count": len(files), "bytes": total}

    def _write_backup(self, with_content: bool = False) -> dict:
        """把核心数据文件打成一个 zip 放进 backup/，按 backup_keep 清理旧备份。"""
        import base64
        import zipfile
        with self._backup_lock:
            if getattr(self, "_backup_busy", False):
                return {"ok": False, "error": "busy"}
            self._backup_busy = True
            try:
                # 先把防抖中的状态刷盘，备份里才是最新数据（_save 触发的自动备份会被 busy 挡掉）
                for flush in (self._save, self._save_daily, self._save_prices):
                    try:
                        flush()
                    except Exception:
                        pass
                self._backup_dir.mkdir(parents=True, exist_ok=True)
                stamp = time.strftime("%Y%m%d-%H%M%S")
                name = f"backup-{stamp}.zip"
                path = self._backup_dir / name
                seq = 1
                while path.exists():
                    name = f"backup-{stamp}-{seq}.zip"
                    path = self._backup_dir / name
                    seq += 1
                files = (
                    self._file,
                    self._history_file,
                    self._daily_file,
                    self._prices_file,
                    self._meta_file,
                )
                with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
                    for f in files:
                        if f.is_file():
                            zf.write(f, arcname=f.name)
                keep = self._backup_keep()
                for old in self._backup_files()[keep:]:
                    try:
                        old.unlink()
                    except OSError:
                        pass
                info = self._backup_info()
                out = {"ok": True, "filename": name, **info}
                try:
                    out["bytes"] = path.stat().st_size
                except OSError:
                    out["bytes"] = 0
                if with_content:
                    try:
                        out["content_b64"] = base64.b64encode(path.read_bytes()).decode("ascii")
                    except OSError:
                        out["content_b64"] = ""
                return out
            except Exception as e:
                logger.warning(f"[context_inspector] 写备份失败: {e}")
                return {"ok": False, "error": str(e)}
            finally:
                self._backup_busy = False

    def _maybe_auto_backup(self) -> None:
        """每天第一次写流水/记录时自动备份一次（同一天只备份一份）。"""
        try:
            if not self._auto_backup():
                return
            today = time.strftime("%Y%m%d")
            files = self._backup_files()
            if files and files[0].name.startswith(f"backup-{today}-"):
                return
            self._write_backup(False)
        except Exception as e:
            logger.warning(f"[context_inspector] 自动备份失败: {e}")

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
        with self._history_lock:
            self._history_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._history_file.with_name(self._history_file.name + ".tmp")
            tmp.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
            os.replace(tmp, self._history_file)
            self._history_count = len(lines)
            self._history_cache = None
            self._history_first_date = None

    def _history_objs(self) -> tuple[list[dict], str]:
        """解析流水（加锁入口）：读盘 + JSON 解析是重活，可能被线程池里的多个调用同时进来。

        返回列表的浅拷贝：缓存里的 list 会被后续追加（_cache_append_line）原地修改，
        调用方在锁外遍历时若拿到的是同一个 list，可能撞上「list changed size during iteration」。
        """
        with self._history_lock:
            objs, err = self._history_objs_unlocked()
            return list(objs), err

    def _history_objs_unlocked(self) -> tuple[list[dict], str]:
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
            by_date = cached.get("by_date")
            if isinstance(by_date, dict):
                for obj in fresh:
                    by_date.setdefault(str(obj.get("updated_at") or "")[:10], []).append(obj)
            else:
                cached["by_date"] = _index_by_date(objs)
            cached["key"] = key
            cached["size"] = stat.st_size
            return objs, cached.get("error") or ""

        try:
            text = self._history_file.read_text(encoding="utf-8")
        except Exception as e:
            logger.warning(f"[context_inspector] 读取流水失败: {e}")
            return [], str(e)

        objs: list[dict] = []
        by_date: dict[str, list[dict]] = {}
        for ln in text.splitlines():
            if not ln.strip():
                continue
            try:
                obj = json.loads(ln)
            except Exception:
                continue
            if isinstance(obj, dict):
                objs.append(obj)
                by_date.setdefault(str(obj.get("updated_at") or "")[:10], []).append(obj)
        self._attach_tools_refs(objs)
        # 文件太大就不缓存：解析结果常驻内存不划算，宁可每次重读
        if stat.st_size <= HISTORY_CACHE_MAX_BYTES:
            self._history_cache = {
                "key": key,
                "size": stat.st_size,
                "objs": objs,
                "by_date": by_date,
                "error": "",
            }
        return objs, ""

    def _history_rows_window(self, date_from: str = "", date_to: str = "") -> tuple[list[dict], str]:
        """按天索引取流水切片（date_from / date_to 为空表示该侧不限）。

        走索引时只遍历窗口内的那几天；文件大到不进缓存时退回全量筛选，结果一致。
        """
        with self._history_lock:
            objs, err = self._history_objs_unlocked()
            by_date = (self._history_cache or {}).get("by_date")
            if not isinstance(by_date, dict):
                return [
                    obj
                    for obj in objs
                    if (not date_from or str(obj.get("updated_at") or "")[:10] >= date_from)
                    and (not date_to or str(obj.get("updated_at") or "")[:10] <= date_to)
                ], err
            out: list[dict] = []
            for date, rows in by_date.items():
                if date_from and date < date_from:
                    continue
                if date_to and date > date_to:
                    continue
                out.extend(rows)
            return out, err

    def _history_rows_since(self, since_date: str) -> tuple[list[dict], str]:
        """只要 since_date（含）之后的流水。"""
        return self._history_rows_window(since_date, "")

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
        """把一套工具定义登记进字典表，返回 hash；已存在就复用（并把它挪到「最近用过」的位置）。

        淘汰按「最久没被登记」而不是「最早写入」：还在用的工具集不会被别的新工具集挤掉，
        否则老流水引用的 hash 一旦被删，那些记录里的工具名就永久消失了。
        """
        try:
            payload = json.dumps(tools, ensure_ascii=False, sort_keys=True)
        except Exception:
            payload = str(tools)
        ref = hashlib.sha1(payload.encode("utf-8", "ignore")).hexdigest()[:12]
        refs = self._load_tools_refs()
        if refs.get(ref) is not None:
            # 命中已有条目：挪到末尾（dict 保持插入顺序，pop 最前面的就是最久没用的）。
            # 挪完必须落盘，否则重启后淘汰顺序还是旧的，还在用的工具集会被挤掉。
            if next(reversed(refs)) != ref:
                refs[ref] = refs.pop(ref)
                self._save_tools_refs()
        else:
            refs[ref] = tools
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
            else:
                # 字典表里已经没有这套定义了（被淘汰 / 文件被清过）：明确标记，
                # 界面显示「工具定义已失效」，比默默少一截 token 更容易发现
                obj["tools_lost"] = True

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
        # 长期账本要在流水被裁掉之前读入并补齐：升级或调小保留天数时，
        # 超出保留期的旧流水若先被裁掉，就永远进不了账本了
        try:
            if self._daily_file.is_file():
                data = json.loads(self._daily_file.read_text(encoding="utf-8"))
                days = data.get("days") if isinstance(data, dict) else None
                if isinstance(days, dict):
                    for date, row in days.items():
                        key = str(date or "")
                        if len(key) == 10 and key[4] == "-" and key[7] == "-":
                            self._daily_ledger[key] = _sanitize_daily_row(row)
        except Exception as e:
            logger.warning(f"[context_inspector] 读取长期账本失败: {e}")
        self._daily_backfill()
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
                self._history_first_date = None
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
        try:
            if self._prices_file.is_file():
                self._prices = _sanitize_prices(json.loads(self._prices_file.read_text(encoding="utf-8")))
        except Exception as e:
            logger.warning(f"[context_inspector] 读取单价设置失败: {e}")

    def _daily_backfill(self) -> None:
        """用流水把长期账本补齐：升级前的历史流水、或漏记的日子，汇总进 daily.json。

        流水保留期内的日子以流水为准（流水是超集），流水过期后账本独立累计、永久保留；
        取两者较大值合并，重跑或崩溃重放都不会重复累加。
        """
        try:
            if not self._history_file.is_file():
                return
            objs, _err = self._history_objs()
            agg: dict[str, dict] = {}
            for obj in objs:
                if not isinstance(obj, dict):
                    continue
                ts = str(obj.get("updated_at") or "")
                date = ts[:10] if len(ts) >= 10 and ts[4] == "-" and ts[7] == "-" else ""
                if len(date) != 10:
                    continue
                actual = obj.get("actual") or {}
                prompt = _pick(actual, "prompt_tokens")
                if prompt is None:
                    prompt = _pick(obj.get("estimate") or {}, "total") or 0
                prompt = max(0, int(prompt or 0))
                completion = max(0, int(_pick(actual, "completion_tokens") or 0))
                cache = obj.get("cache") or {}
                cached = _pick(cache, "cached_tokens")
                uncached = _pick(cache, "uncached_tokens")
                row = agg.setdefault(
                    date,
                    {
                        "prompt_tokens": 0,
                        "completion_tokens": 0,
                        "cached_tokens": 0,
                        "uncached_tokens": 0,
                        "runs": 0,
                        "cache_runs": 0,
                        "models": {},
                    },
                )
                row["prompt_tokens"] += prompt
                row["completion_tokens"] += completion
                row["cached_tokens"] += int(cached or 0)
                row["uncached_tokens"] += int(uncached or 0)
                row["runs"] += 1
                if cached is not None or uncached is not None:
                    row["cache_runs"] += 1
                model = str(obj.get("model") or "").strip() or "没记到模型名"
                mrow = row["models"].setdefault(
                    model, {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0, "runs": 0}
                )
                mrow["prompt_tokens"] += prompt
                mrow["completion_tokens"] += completion
                mrow["cached_tokens"] += int(cached or 0)
                mrow["runs"] += 1
            changed = False
            for date, hist in agg.items():
                cur = self._daily_ledger.get(date)
                if cur is None:
                    self._daily_ledger[date] = hist
                    changed = True
                    continue
                for key in ("prompt_tokens", "completion_tokens", "cached_tokens", "uncached_tokens", "runs", "cache_runs"):
                    if hist[key] > int(cur.get(key) or 0):
                        cur[key] = hist[key]
                        changed = True
                for model, hrow in hist["models"].items():
                    crow = cur["models"].get(model)
                    if crow is None:
                        cur["models"][model] = hrow
                        changed = True
                        continue
                    for key in ("prompt_tokens", "completion_tokens", "cached_tokens", "runs"):
                        if hrow[key] > int(crow.get(key) or 0):
                            crow[key] = hrow[key]
                            changed = True
            if changed:
                self._schedule_daily_save()
        except Exception as e:
            logger.warning(f"[context_inspector] 用流水补齐长期账本失败: {e}")

    def _save(self) -> None:
        if self._save_timer is not None:
            try:
                self._save_timer.cancel()
            except Exception:
                pass
            self._save_timer = None
        with self._save_lock:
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
        self._maybe_auto_backup()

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

    def _save_daily(self) -> None:
        """长期按天账本原子落盘（daily.json）。"""
        if self._daily_timer is not None:
            try:
                self._daily_timer.cancel()
            except Exception:
                pass
            self._daily_timer = None
        with self._daily_lock:
            try:
                self._daily_file.parent.mkdir(parents=True, exist_ok=True)
                payload = {
                    "version": DAILY_LEDGER_VERSION,
                    "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "days": self._daily_ledger,
                }
                tmp_file = self._daily_file.with_name(self._daily_file.name + ".tmp")
                tmp_file.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
                os.replace(tmp_file, self._daily_file)
                self._daily_dirty = False
            except Exception as e:
                logger.warning(f"[context_inspector] 保存长期账本失败: {e}")

    def _schedule_daily_save(self, delay: float = SAVE_DEBOUNCE_SEC) -> None:
        """长期账本防抖落盘：跑得再快也不会每轮都写文件。"""
        self._daily_dirty = True
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._save_daily()
            return
        if self._daily_timer is not None:
            try:
                self._daily_timer.cancel()
            except Exception:
                pass
        self._daily_timer = loop.call_later(delay, self._save_daily)

    def _save_prices(self) -> None:
        """单价设置原子落盘（prices.json，服务端保存，所有浏览器共用）。"""
        try:
            self._prices_file.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "version": PRICES_VERSION,
                "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "default": self._prices.get("default", {}),
                "models": self._prices.get("models", {}),
            }
            tmp_file = self._prices_file.with_name(self._prices_file.name + ".tmp")
            tmp_file.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
            os.replace(tmp_file, self._prices_file)
        except Exception as e:
            logger.warning(f"[context_inspector] 保存单价设置失败: {e}")

    def _ledger_bump(self, record: dict) -> None:
        """把一次完成的运行累加进长期按天账本（永久保留，不随流水过期而丢）。"""
        try:
            with self._daily_lock:
                ts = str(record.get("updated_at") or "")
                date = ts[:10] if len(ts) >= 10 and ts[4] == "-" and ts[7] == "-" else time.strftime("%Y-%m-%d")
                actual = record.get("actual") or {}
                prompt = _pick(actual, "prompt_tokens")
                if prompt is None:
                    prompt = _pick(record.get("estimate") or {}, "total") or 0
                prompt = max(0, int(prompt or 0))
                completion = max(0, int(_pick(actual, "completion_tokens") or 0))
                cache = record.get("cache") or {}
                cached = _pick(cache, "cached_tokens")
                uncached = _pick(cache, "uncached_tokens")
                has_cache = cached is not None or uncached is not None
                row = self._daily_ledger.setdefault(
                    date,
                    {
                        "prompt_tokens": 0,
                        "completion_tokens": 0,
                        "cached_tokens": 0,
                        "uncached_tokens": 0,
                        "runs": 0,
                        "cache_runs": 0,
                        "models": {},
                    },
                )
                row["prompt_tokens"] += prompt
                row["completion_tokens"] += completion
                row["cached_tokens"] += int(cached or 0)
                row["uncached_tokens"] += int(uncached or 0)
                row["runs"] += 1
                if has_cache:
                    row["cache_runs"] += 1
                model = str(record.get("model") or "").strip() or "没记到模型名"
                mrow = row["models"].setdefault(
                    model, {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0, "runs": 0}
                )
                mrow["prompt_tokens"] += prompt
                mrow["completion_tokens"] += completion
                mrow["cached_tokens"] += int(cached or 0)
                mrow["runs"] += 1
                self._schedule_daily_save()
        except Exception as e:
            logger.warning(f"[context_inspector] 更新长期账本失败: {e}")

    def _daily_snapshot(self) -> dict:
        """长期账本的浅拷贝快照（持锁）：后台线程遍历时不会和事件循环的写入撞上。"""
        with self._daily_lock:
            return dict(self._daily_ledger)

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
        if self._daily_timer is not None:
            try:
                self._daily_timer.cancel()
            except Exception:
                pass
            self._daily_timer = None
        if self._daily_dirty:
            self._save_daily()

    def _history_append(self, record: dict) -> None:
        """每次模型运行完成后追加一条流水（JSONL 追加写，不重写整文件）。

        工具定义只按 hash 存一份引用（tools_ref + tools_refs.json），
        不再每轮把三十多个工具的完整定义重复写进流水（单条 2.9KB 里约 2.4KB 是它们）。
        """
        keep_days = self._history_keep_days()
        # 长期按天账本独立于流水：即使流水保留 0 天或过期删除，按天汇总也一直累计
        self._ledger_bump(record)
        if keep_days <= 0:
            return
        try:
            with self._history_lock:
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
                    cutoff = time.strftime("%Y-%m-%d", time.localtime(time.time() - (keep_days - 1) * 86400))
                    first_date = self._cached_first_date()
                    if first_date is None:
                        need_trim = True
                    elif first_date and first_date < cutoff:
                        need_trim = True
                if need_trim:
                    lines = [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                    self._write_history(self._trim_lines(lines, keep_days))
        except Exception as e:
            logger.warning(f"[context_inspector] 写入流水失败: {e}")
        self._maybe_auto_backup()
        self._schedule_budget_push()

    def _cached_first_date(self) -> str | None:
        """流水文件第一条可解析记录的日期（带缓存，避免每次追加都读文件首行）。

        返回 "" 表示文件为空或前 20 行都没有日期；返回 None 表示需要整文件检查/重写
        （文件不存在、读失败、或首部有坏行）。
        """
        if self._history_first_date is not None:
            return self._history_first_date
        try:
            with self._history_file.open("r", encoding="utf-8") as f:
                for _ in range(20):
                    first = f.readline()
                    if not first:
                        self._history_first_date = ""
                        break
                    if not first.strip():
                        continue
                    d = self._entry_date(first)
                    if d is None:
                        if not self._parses(first):
                            return None
                        continue
                    self._history_first_date = d
                    break
                else:
                    self._history_first_date = ""
        except OSError:
            return None
        return self._history_first_date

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
        by_date = cache.get("by_date")
        if isinstance(by_date, dict):
            by_date.setdefault(str(obj.get("updated_at") or "")[:10], []).append(obj)
        cache["key"] = (st.st_mtime_ns, st.st_size)
        cache["size"] = st.st_size

    # ---------- Web API（插件页通过 bridge 调用） ----------

    async def _run_blocking(self, func, *args):
        """把读盘 / 全量聚合这类同步重活挪到线程池。

        这些操作动辄 50~150ms（流水越长约久），直接在协程里跑会占住 AstrBot 的
        事件循环——面板一刷新，机器人回复就得排队。挪出去后事件循环立刻空出来。
        """
        to_thread = getattr(asyncio, "to_thread", None)
        if to_thread is not None:
            return await to_thread(func, *args)
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, functools.partial(func, *args))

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
            ("prices", self.api_prices, ["GET"], "读取单价设置（默认单价 + 按模型单价）"),
            ("prices_save", self.api_prices_save, ["POST"], "保存单价设置"),
            ("backup", self.api_backup, ["POST"], "立即备份核心数据文件并返回 zip"),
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
        objs, history_error = await self._run_blocking(self._history_objs)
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
                "daily_days": len(self._daily_ledger),
                "daily_since": min(self._daily_ledger) if self._daily_ledger else "",
                "daily_bytes": self._daily_file.stat().st_size if self._daily_file.is_file() else 0,
                "write_mode": "debounced_atomic",
                "dirty_pending": self._dirty,
                "budget_daily": self._budget_cfg()[0],
                "budget_monthly": self._budget_cfg()[1],
                "auto_backup": self._auto_backup(),
                "backup_keep": self._backup_keep(),
                "backup": self._backup_info(),
                "budget": await self._budget_status(self._prices),
            },
        }

    async def api_history(self) -> dict:
        """按天分组返回流水：days 为日期与分类统计，entries 为选中那天（或区间）的条目（最新在前）。

        支持的查询参数：
        - date：只看某一天（YYYY-MM-DD，默认最近一天）
        - date_from / date_to：看一个日期区间（含两端）；给了任一即进入区间模式
        - chat_type：会话类型（all / group / private / unknown）
        - model：只看某个模型
        - keyword：关键词，匹配会话名、用户、模型、工具名、会话 ID（不区分大小写）
        - umo：只返回某个会话的明细（entries）；sessions 始终是当前筛选下的全部会话摘要
        """
        objs, history_error = await self._run_blocking(self._history_objs)

        chat_type = str(_query_get("chat_type") or "all")
        if chat_type not in ("all", "group", "private", "unknown"):
            chat_type = "all"
        model = str(_query_get("model") or "").strip()
        keyword = str(_query_get("keyword") or "").strip()
        only_umo = str(_query_get("umo") or "").strip()

        date_from = _valid_date(_query_get("date_from"))
        date_to = _valid_date(_query_get("date_to"))
        if date_from and date_to and date_from > date_to:
            date_from, date_to = date_to, date_from
        range_mode = bool(date_from or date_to)

        # 一次遍历完成三件事：按天分组、模型候选计数、按模型/关键词筛选后的按天分组
        by_date: dict[str, list[dict]] = {}
        model_counts: dict[str, int] = {}
        by_date_filtered: dict[str, list[dict]] = {}
        for obj in objs:
            d = _obj_date(obj)
            by_date.setdefault(d, []).append(obj)
            m = str(obj.get("model") or "")
            if m:
                model_counts[m] = model_counts.get(m, 0) + 1
            if _history_match(obj, "all", model, keyword):
                by_date_filtered.setdefault(d, []).append(obj)

        # 真实日期从新到旧排；「未知日期」放最后——否则它会顶掉默认选中的最近一天
        ordered = sorted(by_date.items(), reverse=True)
        ordered.sort(key=lambda kv: kv[0] == "未知日期")

        # 模型筛选下拉的候选：按条数从多到少
        models = [m for m, _ in sorted(model_counts.items(), key=lambda kv: (-kv[1], kv[0]))]

        days = []
        for d, _rows in ordered:
            rows_f = by_date_filtered.get(d, [])
            counts = {"group": 0, "private": 0, "unknown": 0}
            for obj in rows_f:
                ct = _infer_chat_type(obj)
                counts[ct] = counts.get(ct, 0) + 1
            days.append(
                {
                    "date": d,
                    "count": len(rows_f),
                    "group_count": counts["group"],
                    "private_count": counts["private"],
                    "unknown_count": counts["unknown"],
                }
            )

        raw_wanted = str(_query_get("date") or "").strip()
        # 「未知日期」也是一天（没有时间戳的流水）：允许按它筛选，否则筛选只剩未知日期时
        # 前端自动跳日期会来回跳（选中被回退成最近一天 → 又跳回未知日期）。
        wanted = "未知日期" if raw_wanted == "未知日期" else _valid_date(raw_wanted)
        if range_mode:
            wanted = ""
        elif wanted == "未知日期":
            if "未知日期" not in by_date:
                wanted = days[0]["date"] if days else None
        elif not wanted or wanted not in by_date:
            wanted = days[0]["date"] if days else None

        entries = []
        session_counts: dict[str, int] = {}
        selected_counts = {"count": 0, "group_count": 0, "private_count": 0, "unknown_count": 0}
        truncated = False
        matched_total = 0
        sessions: list[dict] = []
        session_umo = ""

        rows: list[dict] = []
        if range_mode:
            for d, lst in by_date_filtered.items():
                if _date_in_range(d, date_from, date_to):
                    rows.extend(lst)
        elif wanted:
            rows = list(by_date_filtered.get(wanted, []))

        if range_mode or wanted:
            view_rows = rows
            view_ct: dict[int, str] = {}
            for obj in view_rows:
                ct = _infer_chat_type(obj)
                view_ct[id(obj)] = ct
                selected_counts["count"] += 1
                selected_counts[f"{ct}_count"] += 1
            if chat_type != "all":
                rows = [obj for obj in view_rows if view_ct[id(obj)] == chat_type]
            matched_total = len(rows)
            # 每个会话的真实条数 + 左栏会话摘要：都按全量统计，不随后面 200 条明细截断。
            # 左栏会话列表由 sessions 生成，区间里只出现在较早部分的会话也不会消失。
            agg: dict[str, dict] = {}
            for obj in rows:
                umo = _session_key(obj)
                ct = view_ct.get(id(obj)) or _infer_chat_type(obj)
                session_counts[umo] = session_counts.get(umo, 0) + 1
                ts = str(obj.get("updated_at") or "")
                s = agg.get(umo)
                if s is None:
                    s = {
                        "umo": umo,
                        "label": str(obj.get("session_label") or obj.get("display") or umo),
                        "chat_type": ct,
                        "platform": str(obj.get("platform") or ""),
                        "count": 0,
                        "last_at": ts,
                        "users": [],
                    }
                    agg[umo] = s
                s["count"] += 1
                if ts >= str(s["last_at"] or ""):
                    s["last_at"] = ts
                    s["label"] = str(obj.get("session_label") or obj.get("display") or umo)
                    s["platform"] = str(obj.get("platform") or s["platform"])
                    s["chat_type"] = ct
                sender = str(obj.get("sender_name") or obj.get("display") or obj.get("sender_id") or "")
                if sender and sender not in s["users"]:
                    s["users"].append(sender)
            sessions = sorted(agg.values(), key=lambda x: str(x.get("last_at") or ""), reverse=True)

            # 明细只返回当前选中会话的（默认最近活跃的那个）：左栏可以列出全部会话，
            # 右栏点谁就按 umo 拉谁的明细，不会被别的会话挤掉 200 条上限。
            if only_umo and only_umo in agg:
                session_umo = only_umo
            elif sessions:
                session_umo = sessions[0]["umo"]
            sess_rows = [obj for obj in rows if _session_key(obj) == session_umo] if session_umo else []
            sess_rows.sort(key=lambda o: str(o.get("updated_at") or ""))
            truncated = len(sess_rows) > HISTORY_VIEW_LIMIT
            for obj in sess_rows[-HISTORY_VIEW_LIMIT:][::-1]:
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
                "model": model,
                "keyword": keyword,
                "range": {"from": date_from, "to": date_to} if range_mode else None,
                "models": models,
                "entries": entries,
                "sessions": sessions,
                "session_umo": session_umo,
                "session_counts": session_counts,
                "matched_total": matched_total,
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
        - date_from / date_to：只聚合某个日期区间（含两端，倒序自动交换），供区间模式的汇总与活跃时段
        - sort：tokens（默认）或 cost —— cost 时会话/用户/模型榜按费用从高到低排
        - price_in / price_cache / price_out：旧版查询参数，仅服务端还没存单价时兜底；
          正常以服务端 prices.json 为准（所有浏览器共用）
        口径：优先用模型返回的实际用量（actual），模型没返回时用估算值兜底；
        estimated_runs 是走了估算兜底的运行条数，供界面标注口径。

        聚合结果按流水文件（修改时间 + 大小）缓存：前端 5 秒轮询不会反复重算全量流水。
        """
        only_umo = str(_query_get("umo") or "")
        only_date = str(_query_get("date") or "")
        if len(only_date) != 10 or only_date[4] != "-":
            only_date = ""
        date_from = _valid_date(_query_get("date_from"))
        date_to = _valid_date(_query_get("date_to"))
        if date_from and date_to and date_from > date_to:
            date_from, date_to = date_to, date_from
        range_mode = bool(date_from or date_to)
        if range_mode:
            only_date = ""
        # 单价以服务端 prices.json 为准（所有浏览器共用）；服务端还没填时兼容老前端用查询参数兜底
        prices = self._prices
        if not _has_prices(prices):
            try:
                legacy = tuple(
                    max(0.0, float(_query_get(p) or 0)) for p in ("price_in", "price_cache", "price_out")
                )
            except (TypeError, ValueError):
                legacy = (0.0, 0.0, 0.0)
            if any(legacy):
                prices = _sanitize_prices({"in": legacy[0], "cache": legacy[1], "out": legacy[2]})
        sort_by = "cost" if str(_query_get("sort") or "").strip() == "cost" else "tokens"
        # 单价全 0 时按费用排序每行都是 0，等于没排；退回 token 口径，别假装排过
        if sort_by == "cost" and not _has_prices(prices):
            sort_by = "tokens"

        base = await self._run_blocking(self._usage_base, only_umo, only_date, date_from, date_to)

        def _rank(bucket: dict, key_name: str, limit: int) -> tuple[list[dict], int]:
            rows = [{key_name: key, **val} for key, val in bucket.items()]
            if sort_by == "cost":
                rows.sort(key=lambda r: _cost_of_row(r, prices), reverse=True)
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
        if not only_umo and not only_date and not range_mode:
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
                "range": {"from": date_from, "to": date_to} if range_mode else None,
                "totals": base["totals"],
                "hours": base["hours"],
                "error": base["error"],
                "prices": prices,
                "presets": _price_presets_payload(),
                "budget": await self._budget_status(prices),
            },
        }

    def _usage_base(self, only_umo: str, only_date: str, date_from: str = "", date_to: str = "") -> dict:
        """聚合入口（加锁）：缓存字典会被线程池里的并发调用读写，顺序不能乱。"""
        with self._history_lock:
            return self._usage_base_unlocked(only_umo, only_date, date_from, date_to)

    def _usage_base_unlocked(
        self, only_umo: str, only_date: str, date_from: str = "", date_to: str = ""
    ) -> dict:
        """聚合结果缓存：key 是（流水文件指纹, 会话筛选, 日期筛选, 今天），文件一变自动失效。

        「今天」也要进 key：页面开着跨午夜、又恰好没有新流水时，
        否则「今天」榜会一直停留在昨天（today_str 是在建缓存时就定死的）。
        """
        try:
            st = self._history_file.stat()
            fkey = (st.st_mtime_ns, st.st_size)
        except OSError:
            fkey = (0, 0)
        key = (fkey, only_umo, only_date, date_from, date_to, datetime.now().strftime("%Y-%m-%d"))
        cached = self._usage_cache.get(key)
        if cached is not None:
            self._usage_cache.move_to_end(key)
            return cached
        base = self._aggregate_history(only_umo, only_date, date_from, date_to)
        self._usage_cache[key] = base
        while len(self._usage_cache) > USAGE_CACHE_MAX:
            self._usage_cache.popitem(last=False)
        return base

    def _aggregate_history(self, only_umo: str, only_date: str, date_from: str = "", date_to: str = "") -> dict:
        """把流水全量跑一遍，产出各维度聚合桶（贵的部分，配合 _usage_base 做缓存）。"""
        # 日期条件优先走按天索引：只要某天 / 某段日期时，不必把整份流水筛一遍
        if only_date:
            objs, history_error = self._history_rows_window(only_date, only_date)
        elif date_from or date_to:
            objs, history_error = self._history_rows_window(date_from, date_to)
        else:
            objs, history_error = self._history_objs()
        if only_umo:
            objs = [obj for obj in objs if str(obj.get("umo") or "") == only_umo]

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
            model: str | None = None,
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
                    "models": {},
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
            # 按模型拆开记一份：同一个会话/用户/日期里混了多个模型时，费用才能各按各的单价算
            if model:
                mrow = row["models"].setdefault(
                    model, {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0, "runs": 0}
                )
                mrow["prompt_tokens"] += prompt
                mrow["completion_tokens"] += completion
                mrow["cached_tokens"] += cached or 0
                mrow["runs"] += 1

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
            # 模型名只有新版本记得到；老流水没这个字段，单独归到「没记到模型名」
            model_key = str(obj.get("model") or "").strip() or "没记到模型名"
            _bump(by_day, date, prompt, completion, cached, uncached, model=model_key)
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
                model_key,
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
            _bump(by_user, user_key, prompt, completion, cached, uncached, duration, model_key)
            _name_user(by_user[user_key], user_name, ts)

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
                _bump(by_session_today, sess_umo, prompt, completion, cached, uncached, duration, model_key)
                by_session_today[sess_umo].update(
                    {
                        "session_label": norm["session_label"],
                        "chat_type": norm["chat_type"],
                        "platform": str(obj.get("platform", "") or ""),
                    }
                )
                _bump(by_user_today, user_key, prompt, completion, cached, uncached, duration, model_key)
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
        # 线程池里的并发调用会同时读写这份缓存，靠同一把锁串起来
        with self._history_lock:
            cached = self._db_rows_cache
            if cached is not None and now - float(cached.get("at") or 0) < DB_ROWS_TTL:
                cached_since = str(cached.get("since") or "")
                if cached_since and since_utc >= cached_since:
                    if since_utc == cached_since:
                        return cached["rows"], cached["error"]
                    # 缓存窗口比本次请求更宽（起点更早）：直接过滤即可，不用重新扫主库。
                    # 走势页（31 天）和暗账页（keep_days 天）轮询时起点不同，以前会互相顶掉缓存。
                    return [r for r in cached["rows"] if str(r[0] or "") >= since_utc], cached["error"]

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

        with self._history_lock:
            self._db_rows_cache = {"since": since_utc, "at": now, "rows": rows, "error": error}
        return rows, error

    # 主库聚合 SQL：口径与原来的逐行累加完全一致（按本地自然日、来源分类、模型、是否完成、是否早于首条流水分组）
    _DB_AGG_SQL = (
        "SELECT COALESCE(date(created_at, 'localtime'),"
        " CASE WHEN length(created_at) >= 10 THEN substr(created_at, 1, 10) ELSE '' END),"
        " CASE WHEN COALESCE(TRIM(plugin_id), '') <> '' THEN 'plugin'"
        " WHEN COALESCE(TRIM(umo), '') = '' THEN 'nosession' ELSE 'chat' END,"
        " COALESCE(TRIM(plugin_id), ''), COALESCE(provider_model, ''),"
        " CASE WHEN status = 'completed' THEN 1 ELSE 0 END,"
        " CASE WHEN ? IS NULL OR julianday(created_at) IS NULL"
        " OR julianday(created_at) < julianday(?) THEN 1 ELSE 0 END,"
        " COUNT(*), SUM(COALESCE(token_input_other, 0)), SUM(COALESCE(token_input_cached, 0)),"
        " SUM(COALESCE(token_output, 0)),"
        " SUM(CASE WHEN token_input_cached IS NOT NULL THEN 1 ELSE 0 END)"
        " FROM chat_request_stats WHERE created_at >= ?"
        " GROUP BY 1, 2, 3, 4, 5, 6"
    )

    @staticmethod
    def _db_stat_key(db_path: str) -> tuple:
        """主库 db 与 -wal 的 (mtime_ns, size)；文件没变就不重查。"""
        keys = []
        base = str(db_path)
        for p in (base, base + "-wal"):
            try:
                st = os.stat(p)
                keys.append((st.st_mtime_ns, st.st_size))
            except OSError:
                keys.append(None)
        return tuple(keys)

    @staticmethod
    def _agg_raw_rows(rows: list[tuple], first_record_dt: datetime | None) -> list[tuple]:
        """逐行读取的兜底聚合：与 SQL 聚合产出同一种组元组。"""
        groups: dict[tuple, list] = {}
        for created_at, model, umo, plugin_id, status, tin_other, tin_cached, tout in rows:
            date = _utc_to_local_date(created_at)
            if not date:
                continue
            plugin = str(plugin_id or "").strip()
            session = str(umo or "").strip()
            kind = "plugin" if plugin else ("nosession" if not session else "chat")
            completed = 1 if str(status or "") == "completed" else 0
            row_dt = _utc_to_local_dt(created_at)
            unrecorded = 1 if (first_record_dt is None or row_dt is None or row_dt < first_record_dt) else 0
            key = (date, kind, plugin, str(model or ""), completed, unrecorded)
            g = groups.get(key)
            if g is None:
                g = [0, 0, 0, 0, 0]
                groups[key] = g
            g[0] += 1
            g[1] += int(tin_other or 0)
            g[2] += int(tin_cached or 0)
            g[3] += int(tout or 0)
            if tin_cached is not None:
                g[4] += 1
        return [
            (date, kind, plugin, model, completed, unrecorded, g[0], g[1], g[2], g[3], g[4])
            for (date, kind, plugin, model, completed, unrecorded), g in groups.items()
        ]

    def _chat_request_agg(self, since_utc: str, first_record_dt: datetime | None) -> tuple[list[tuple], str]:
        """读主库 chat_request_stats 并做 SQL 聚合（只读）。

        返回聚合组 (date, kind, plugin, model, completed, unrecorded, cnt, other, cached, out, cached_present)。
        口径与原逐行累加完全一致；SQL 聚合失败时退回逐行读取 + Python 聚合。
        缓存按主库 db 与 -wal 的 mtime/size 失效：文件没变就不重查。
        """
        first_record_utc = (
            first_record_dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
            if first_record_dt is not None
            else None
        )
        db_path = _resolve_db_path()
        if db_path is None:
            return [], "找不到 AstrBot 主库 data_v4.db"
        key = (since_utc, first_record_utc, self._db_stat_key(db_path))
        with self._history_lock:
            cached = self._db_agg_cache
            if cached is not None and cached.get("key") == key:
                return cached["rows"], cached["error"]

        rows: list[tuple] = []
        error = ""
        try:
            conn = _open_readonly(db_path)
            try:
                rows = [
                    tuple(r)
                    for r in conn.execute(
                        self._DB_AGG_SQL, (first_record_utc, first_record_utc, since_utc)
                    ).fetchall()
                ]
            finally:
                conn.close()
        except Exception as e:
            logger.warning(f"[context_inspector] 聚合主库失败，退回逐行读取: {e}")
            raw, error = self._chat_request_rows(since_utc)
            rows = self._agg_raw_rows(raw, first_record_dt) if not error else []

        with self._history_lock:
            self._db_agg_cache = {"key": key, "rows": rows, "error": error}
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
        data = await self._trend_compute(days)
        # 预算按「今天 / 本月」算，数据窗口至少覆盖 31 天（不足时补算一份，不改变返回的 days 窗口）
        bdata = data if days >= 31 else await self._trend_compute(31)
        data["budget"] = self._budget_from_days(bdata, self._prices)
        return {"status": "ok", "data": data}

    async def _trend_compute(self, days: int) -> dict:
        """按 days 天窗口计算 ledger / hidden 两组按天数据（api_trend 与预算判断共用）。"""
        since_local, since_utc = _local_since_utc(days)
        since_date = since_local.strftime("%Y-%m-%d")

        ledger_by_day: dict[str, dict] = {}
        estimated_runs = 0
        # 最早一条流水的日期直接从文件首行拿（带缓存），不必为了它再扫一遍全部记录
        first_date = self._cached_first_date() or ""
        first_record_dt: datetime | None = None
        if first_date:
            try:
                first_record_dt = datetime.strptime(first_date, "%Y-%m-%d")
            except ValueError:
                first_record_dt = None
        # 只取窗口内的流水：按天索引直接切片，大流水下不再整份扫一遍
        history_objs, history_error = await self._run_blocking(self._history_rows_since, since_date)
        for obj in history_objs:
            date = str(obj.get("updated_at") or "")[:10]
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
                    "models": {},
                },
            )
            row["prompt_tokens"] += prompt
            row["completion_tokens"] += completion
            row["cached_tokens"] += cached or 0
            row["uncached_tokens"] += uncached or 0
            row["runs"] += 1
            if cached is not None or uncached is not None:
                row["cache_runs"] += 1
            model_key = str(obj.get("model") or "").strip() or "没记到模型名"
            mrow = row["models"].setdefault(
                model_key, {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0, "runs": 0}
            )
            mrow["prompt_tokens"] += prompt
            mrow["completion_tokens"] += completion
            mrow["cached_tokens"] += cached or 0
            mrow["runs"] += 1

        # 长期按天账本：流水过期后，更早的日子从 daily.json 补回来（永久保留）。
        # 流水还在的日子也逐字段取 max：硬上限裁剪掉某天前几条流水时，账本才是完整值。
        for date, drow in list(self._daily_snapshot().items()):
            if date < since_date:
                continue
            safe = _sanitize_daily_row(drow)
            cur = ledger_by_day.get(date)
            if cur is None:
                ledger_by_day[date] = safe
                continue
            for key in ("prompt_tokens", "completion_tokens", "cached_tokens", "uncached_tokens", "runs", "cache_runs"):
                cur[key] = max(int(cur.get(key) or 0), int(safe.get(key) or 0))
            for mname, mrow in (safe.get("models") or {}).items():
                cm = cur.setdefault("models", {}).setdefault(
                    mname,
                    {"prompt_tokens": 0, "completion_tokens": 0, "cached_tokens": 0, "runs": 0},
                )
                for k in ("prompt_tokens", "completion_tokens", "cached_tokens", "runs"):
                    cm[k] = max(int(cm.get(k) or 0), int(mrow.get(k) or 0))
        if first_record_dt is None:
            daily_keys = list(self._daily_snapshot().keys())
            if daily_keys:
                try:
                    first_record_dt = datetime.strptime(min(daily_keys), "%Y-%m-%d")
                except ValueError:
                    first_record_dt = None

        scoped_by_day: dict[str, dict] = {}
        unrecorded_tokens = 0
        unrecorded_calls = 0
        # 与暗账页查的是同一批数据：主库只读 SQL 聚合（文件没变就不重查），SQL 失败时退回逐行读取
        agg_rows, db_error = await self._run_blocking(self._chat_request_agg, since_utc, first_record_dt)
        if db_error:
            agg_rows = []
        else:
            for date, kind, _plugin, model, completed, unrecorded, cnt, other, cached, out, cached_present in agg_rows:
                if not date:
                    continue
                tokens = other + cached + out
                # 最早一条流水之前的主库调用，记账本根本没可能记到，不算「偷偷用的」
                if unrecorded:
                    unrecorded_tokens += tokens
                    if completed:
                        unrecorded_calls += cnt
                    continue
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
                        "models": {},
                    },
                )
                row["other"] += other
                row["cached"] += cached
                row["out"] += out
                row[f"{kind}_tokens"] += tokens
                mname = str(model or "").strip() or "未知模型"
                sm = row["models"].setdefault(mname, {"other": 0, "cached": 0, "out": 0, "calls": 0})
                sm["other"] += other
                sm["cached"] += cached
                sm["out"] += out
                if completed:
                    row["calls"] += cnt
                    sm["calls"] += cnt
                    # 主库这些行报了缓存字段才进命中率分母（没报不能当成 0% 命中）
                    row["cache_calls"] += cached_present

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
            # 没报缓存信息的运行，账本里 uncached_tokens 记的是 0，但 prompt 全都在；
            # 不补这一刀，暗账会把整份 prompt 再算一遍（和记账本重复计）
            l_uncached = max(l_uncached, l_prompt - l_cached)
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

            # 按模型对账：每个模型的暗账 = 主库该模型 − 记账本该模型
            led_models = led.get("models") or {}
            sc_models = sc.get("models") or {}
            hidden_models: dict[str, dict] = {}
            for mname in set(led_models.keys()) | set(sc_models.keys()):
                lm = led_models.get(mname) or {}
                sm = sc_models.get(mname) or {}
                lm_prompt = int(lm.get("prompt_tokens") or 0)
                lm_cached = int(lm.get("cached_tokens") or 0)
                lm_uncached = max(lm_prompt - lm_cached, 0)
                hm_cached = max(int(sm.get("cached") or 0) - lm_cached, 0)
                hm_other = max(int(sm.get("other") or 0) - lm_uncached, 0)
                hm_out = max(int(sm.get("out") or 0) - int(lm.get("completion_tokens") or 0), 0)
                if hm_cached or hm_other or hm_out:
                    hidden_models[mname] = {
                        "prompt_tokens": hm_cached + hm_other,
                        "completion_tokens": hm_out,
                        "cached_tokens": hm_cached,
                        "runs": max(int(sm.get("calls") or 0) - int(lm.get("runs") or 0), 0),
                    }

            ledger_days.append(
                {
                    "date": date,
                    "prompt_tokens": l_prompt,
                    "completion_tokens": l_comp,
                    "cached_tokens": l_cached,
                    "uncached_tokens": l_uncached,
                    "runs": l_runs,
                    "cache_runs": int(led.get("cache_runs") or 0),
                    "models": led_models,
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
                    "models": hidden_models,
                }
            )

        today_date = datetime.now().strftime("%Y-%m-%d")
        ledger_today = next((r for r in ledger_days if r["date"] == today_date), None)
        hidden_today = next((r for r in hidden_days if r["date"] == today_date), None)

        return {
            "days": days,
            "since": since_date,
            "available": not db_error,
            "reason": db_error,
            "history_error": history_error,
            "first_record_at": first_record_dt.strftime("%Y-%m-%d %H:%M") if first_record_dt else "",
            "ledger": ledger_days,
            "hidden": hidden_days,
            "daily_since": min(self._daily_ledger) if self._daily_ledger else "",
            "daily_days": len(self._daily_ledger),
            "today": {"date": today_date, "ledger": ledger_today, "hidden": hidden_today},
            "notes": {
                "estimated_runs": estimated_runs,
                "clamped_days": clamped_days,
                "unrecorded_tokens": unrecorded_tokens,
                "unrecorded_calls": unrecorded_calls,
            },
        }

    def _budget_from_days(self, data: dict, prices: dict) -> dict:
        """用按天数据（ledger + hidden）算今天 / 本月花费，并判断是否超预算；超了每天每档只记一条日志。"""
        daily, monthly = self._budget_cfg()
        today_date = datetime.now().strftime("%Y-%m-%d")
        month_start = today_date[:8] + "01"
        today_cost = 0.0
        month_cost = 0.0
        if daily > 0 or monthly > 0:
            for key in ("ledger", "hidden"):
                for row in data.get(key) or []:
                    if not isinstance(row, dict):
                        continue
                    date = str(row.get("date") or "")
                    if date < month_start:
                        continue
                    c = _cost_of_row(row, prices)
                    month_cost += c
                    if date == today_date:
                        today_cost += c
        over_daily = daily > 0 and today_cost > daily
        over_monthly = monthly > 0 and month_cost > monthly
        if over_daily or over_monthly:
            try:
                for kind, flag, cost, limit in (
                    ("daily", over_daily, today_cost, daily),
                    ("monthly", over_monthly, month_cost, monthly),
                ):
                    if not flag:
                        continue
                    mark = f"{today_date}:{kind}"
                    if mark in self._budget_warned:
                        continue
                    self._budget_warned.add(mark)
                    label = "日预算" if kind == "daily" else "月预算"
                    logger.warning(
                        f"[context_inspector] 已超出{label}：当前 ¥{cost:.2f} > 预算 ¥{limit:.2f}"
                    )
            except Exception:
                pass
        return {
            "daily": daily,
            "monthly": monthly,
            "today_cost": round(today_cost, 6),
            "month_cost": round(month_cost, 6),
            "over_daily": over_daily,
            "over_monthly": over_monthly,
        }

    async def _budget_status(self, prices: dict) -> dict:
        """api_usage 用：预算状态（30 秒缓存，避免 5 秒轮询反复重算 31 天走势）。"""
        daily, monthly = self._budget_cfg()
        if daily <= 0 and monthly <= 0:
            return {
                "daily": 0.0,
                "monthly": 0.0,
                "today_cost": 0.0,
                "month_cost": 0.0,
                "over_daily": False,
                "over_monthly": False,
            }
        now = time.time()
        cached = self._budget_cache
        if cached and now - float(cached.get("at") or 0) < 30:
            return cached["data"]
        data = await self._trend_compute(31)
        result = self._budget_from_days(data, prices)
        self._budget_cache = {"at": now, "data": result}
        return result

    # ---------- 超预算主动推送 ----------

    def _load_push_state(self) -> None:
        """推送目标（上次在哪个会话发过「看汇总」）与今天已经提醒过的档位。"""
        try:
            if self._push_file.is_file():
                data = json.loads(self._push_file.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self._push_state = data
        except Exception as e:
            logger.warning(f"[context_inspector] 读取推送状态失败: {e}")
        if not isinstance(self._push_state.get("notified"), dict):
            self._push_state["notified"] = {}

    def _save_push_state(self) -> None:
        try:
            today = datetime.now().strftime("%Y-%m-%d")
            notified = self._push_state.get("notified")
            if not isinstance(notified, dict):
                notified = {}
            # 只留今天的标记：跨天自动复位，文件也不会越写越长
            self._push_state["notified"] = {
                k: v for k, v in notified.items() if str(k).startswith(today)
            }
            self._push_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._push_file.with_name(self._push_file.name + ".tmp")
            tmp.write_text(json.dumps(self._push_state, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self._push_file)
        except Exception as e:
            logger.warning(f"[context_inspector] 保存推送状态失败: {e}")

    def _remember_push_target(self, umo: str) -> None:
        """记下「看汇总」是在哪个会话发的，超预算时推回这里。"""
        umo = str(umo or "").strip()
        if not umo or umo == str(self._push_state.get("umo") or ""):
            return
        self._push_state["umo"] = umo
        self._save_push_state()

    def _budget_push_on(self) -> bool:
        try:
            return bool(self.config.get("budget_push", False))
        except Exception:
            return False

    def _budget_push_target(self) -> str:
        """主动推送的目标会话：配置里填的优先，其次用上次「看汇总」的会话。"""
        target = str(self.config.get("budget_push_umo", "") or "").strip()
        if target:
            return target
        return str(self._push_state.get("umo") or "").strip()

    def _schedule_budget_push(self) -> None:
        """写完一条流水顺手看一眼预算（最多 2 分钟一次），超了主动推一条到白名单会话。"""
        if not self._budget_push_on():
            return
        daily, monthly = self._budget_cfg()
        if daily <= 0 and monthly <= 0:
            return
        if not self._budget_push_target():
            return
        now = time.monotonic()
        if now - self._budget_push_at < BUDGET_PUSH_COOLDOWN:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._budget_push_at = now
        loop.create_task(self._push_budget_if_needed())

    async def _push_budget_if_needed(self) -> None:
        try:
            data = await self._trend_compute(31)
            budget = self._budget_from_days(data, self._prices)
        except Exception as e:
            logger.warning(f"[context_inspector] 预算检查失败: {e}")
            return
        target = self._budget_push_target()
        if not target:
            return
        today = datetime.now().strftime("%Y-%m-%d")
        marks = self._push_state.setdefault("notified", {})
        pairs = (
            ("daily", "日预算", budget.get("over_daily"), budget.get("today_cost"), budget.get("daily")),
            ("monthly", "月预算", budget.get("over_monthly"), budget.get("month_cost"), budget.get("monthly")),
        )
        for kind, label, over, cost, limit in pairs:
            if not over or float(limit or 0) <= 0:
                continue
            mark = f"{today}:{kind}"
            if marks.get(mark):
                continue
            text = (
                f"⚠ Token 记账本：已超出{label}\n"
                f"当前 ¥{float(cost):.2f} > 预算 ¥{float(limit):.2f}\n"
                f"（今天这一档只提醒一次，可在面板「全部总账」页调整预算）"
            )
            if await self._send_plain(target, text):
                marks[mark] = True
                self._save_push_state()

    async def _send_plain(self, umo: str, text: str) -> bool:
        """按会话主动发一条纯文本；失败只记日志，不影响记账本身。"""
        if MessageChain is None:
            return False
        try:
            await self.context.send_message(umo, MessageChain().message(text))
            return True
        except Exception as e:
            logger.warning(f"[context_inspector] 超预算提醒发送失败({umo}): {e}")
            return False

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
        # 最早一条流水的日期直接从文件首行拿（带缓存），不必为了它再扫一遍全部记录
        first_date = self._cached_first_date() or ""
        first_record_dt: datetime | None = None
        if first_date:
            try:
                first_record_dt = datetime.strptime(first_date, "%Y-%m-%d")
            except ValueError:
                first_record_dt = None
        # 只取窗口内的流水：按天索引直接切片，大流水下不再整份扫一遍
        history_objs, history_error = await self._run_blocking(self._history_rows_since, since_date)
        for obj in history_objs:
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

        # 流水过期或被裁剪的日子，从长期账本补齐（与走势页同口径：逐字段取 max）
        for date, drow in list(self._daily_snapshot().items()):
            if date < since_date:
                continue
            safe = _sanitize_daily_row(drow)
            day_tokens = int(safe.get("prompt_tokens") or 0) + int(safe.get("completion_tokens") or 0)
            day_runs = int(safe.get("runs") or 0)
            cur = insp_by_day.get(date)
            if cur is None:
                insp_by_day[date] = {"tokens": day_tokens, "runs": day_runs}
            else:
                cur["tokens"] = max(int(cur.get("tokens") or 0), day_tokens)
                cur["runs"] = max(int(cur.get("runs") or 0), day_runs)
        if first_record_dt is None:
            daily_keys = list(self._daily_snapshot().keys())
            if daily_keys:
                try:
                    first_record_dt = datetime.strptime(min(daily_keys), "%Y-%m-%d")
                except ValueError:
                    first_record_dt = None
        insp_tokens = sum(int(r.get("tokens") or 0) for r in insp_by_day.values())
        insp_runs = sum(int(r.get("runs") or 0) for r in insp_by_day.values())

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

        # 与走势页共用同一次聚合（文件没变就不重查主库）
        rows, db_error = await self._run_blocking(self._chat_request_agg, since_utc, first_record_dt)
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
        today_date_str = datetime.now().strftime("%Y-%m-%d")
        by_source_today: dict[str, dict] = {}
        by_model_today: dict[str, dict] = {}

        for date, kind, plugin, model, completed, unrecorded, cnt, other, cached, out, _cached_present in rows:
            if not date:
                continue
            tokens = other + cached + out
            if kind == "plugin":
                source = plugin
            elif kind == "nosession":
                source = "（无会话调用）"
            else:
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
                day["db_calls"] += cnt
                totals["db_calls"] += cnt
            else:
                day["failed_calls"] += cnt
                totals["failed_calls"] += cnt

            # 最早一条流水之前的主库调用，记账本根本没可能记到，不能算「偷偷用的」
            if unrecorded:
                totals["unrecorded_tokens"] += tokens
                if completed:
                    totals["unrecorded_calls"] += cnt
                continue

            day["scoped_tokens"] += tokens
            day[f"{kind}_tokens"] += tokens
            totals["scoped_tokens"] += tokens
            totals[f"{kind}_tokens"] += tokens
            if completed:
                day[f"{kind}_calls"] += cnt
                totals[f"{kind}_calls"] += cnt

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
                    src["calls"] += cnt
                else:
                    src["failed_calls"] += cnt

                model_key = str(model or "未知模型")
                mrow = by_model.setdefault(
                    model_key, {"model": model_key, "tokens": 0, "calls": 0, "failed_calls": 0}
                )
                mrow["tokens"] += tokens
                if completed:
                    mrow["calls"] += cnt
                else:
                    mrow["failed_calls"] += cnt

                if date == today_date_str:
                    srow = by_source_today.setdefault(
                        source, {"source": source, "kind": kind, "tokens": 0, "calls": 0, "failed_calls": 0}
                    )
                    srow["tokens"] += tokens
                    if completed:
                        srow["calls"] += cnt
                    else:
                        srow["failed_calls"] += cnt
                    mrow_today = by_model_today.setdefault(
                        model_key, {"model": model_key, "tokens": 0, "calls": 0, "failed_calls": 0}
                    )
                    mrow_today["tokens"] += tokens
                    if completed:
                        mrow_today["calls"] += cnt
                    else:
                        mrow_today["failed_calls"] += cnt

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
        objs, _ = await self._run_blocking(self._history_objs)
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
        """保存设置：流水保留天数、日/月费用预算、自动备份开关与保留份数（可只传其中几项）。"""
        payload = await _read_json_body()
        # 改保留天数会补账本 + 整文件重写流水，挪到线程池，别占住事件循环
        return await self._run_blocking(self._apply_settings, payload)

    def _apply_settings(self, payload: dict) -> dict:
        if not isinstance(payload, dict):
            return {"status": "error", "message": "请求体必须是对象"}
        out: dict = {}
        if "keep_days" in payload:
            try:
                days = int(payload.get("keep_days"))
            except (TypeError, ValueError):
                return {"status": "error", "message": "keep_days 必须是整数"}
            if days < 0 or days > 365:
                return {"status": "error", "message": "keep_days 需在 0~365 之间"}
            out["keep_days"] = days
        for key, label in (("budget_daily", "日预算"), ("budget_monthly", "月预算")):
            if key not in payload:
                continue
            try:
                v = float(payload.get(key))
            except (TypeError, ValueError):
                return {"status": "error", "message": f"{label}必须是数字"}
            if v != v or v < 0 or v > 1e9:
                return {"status": "error", "message": f"{label}需在 0~1000000000 之间"}
            out[key] = v
        if "auto_backup" in payload:
            out["auto_backup"] = bool(payload.get("auto_backup"))
        if "backup_keep" in payload:
            try:
                v = int(payload.get("backup_keep"))
            except (TypeError, ValueError):
                return {"status": "error", "message": "backup_keep 必须是整数"}
            if v < 1 or v > 60:
                return {"status": "error", "message": "备份保留份数需在 1~60 之间"}
            out["backup_keep"] = v
        if not out:
            return {"status": "error", "message": "没有可保存的设置"}
        # 全部字段校验通过后再写配置，避免一半生效一半报错
        for k, v in out.items():
            self.config[k] = v
        try:
            self.config.save_config()
        except Exception as e:
            logger.warning(f"[context_inspector] 保存配置失败: {e}")
        if "keep_days" in out:
            days = out["keep_days"]
            # 立即按新天数裁剪
            # 先拿完整流水补一遍长期账本：daily.json 缺的日子（旧版本/被删过）裁掉后就永远丢了
            self._daily_backfill()
            try:
                lines = (
                    [ln for ln in self._history_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
                    if self._history_file.is_file()
                    else []
                )
                self._write_history(self._trim_lines(lines, days))
            except Exception as e:
                logger.warning(f"[context_inspector] 裁剪流水失败: {e}")
        if "budget_daily" in out or "budget_monthly" in out:
            self._budget_cache = None
        return {
            "status": "ok",
            "data": {
                **out,
                "keep_days": self._history_keep_days(),
                "budget_daily": self._budget_cfg()[0],
                "budget_monthly": self._budget_cfg()[1],
                "auto_backup": self._auto_backup(),
                "backup_keep": self._backup_keep(),
                "history_count": self._history_count,
            },
        }

    async def api_prices(self) -> dict:
        """读取单价设置（默认单价 + 按模型单价）与内置预设。"""
        data = dict(self._prices)
        data["presets"] = _price_presets_payload()
        return {"status": "ok", "data": data}

    async def api_prices_save(self) -> dict:
        """保存单价设置到服务端 prices.json（所有浏览器共用一份）。"""
        payload = await _read_json_body()
        self._prices = _sanitize_prices(payload)
        self._save_prices()
        self._budget_cache = None
        data = dict(self._prices)
        data["presets"] = _price_presets_payload()
        return {"status": "ok", "data": data}

    async def api_backup(self) -> dict:
        """立即备份：把核心数据文件打成一个 zip 放进 backup/，同时返回 base64 供浏览器下载。"""
        res = await self._run_blocking(lambda: self._write_backup(with_content=True))
        if not res.get("ok"):
            return {"status": "error", "message": res.get("error") or "备份失败"}
        return {"status": "ok", "data": res}

    async def api_export(self) -> dict:
        """把运行流水导出成 CSV 或 JSON 文本（前端自己下载）。

        支持 date（单日；不传日期也不传区间时导出全部）、date_from / date_to（日期区间，含两端，
        给了任一即按区间导出）、chat_type（all/group/private/unknown）、model、
        keyword（口径同流水页筛选）与 format（csv 默认 / json）。
        """
        objs, history_error = await self._run_blocking(self._history_objs)
        if history_error:
            return {"status": "error", "message": f"读不到流水：{history_error}"}

        chat_type = str(_query_get("chat_type") or "all")
        if chat_type not in ("all", "group", "private", "unknown"):
            chat_type = "all"
        model = str(_query_get("model") or "").strip()
        keyword = str(_query_get("keyword") or "").strip()
        fmt = str(_query_get("format") or "csv").strip().lower()
        if fmt not in ("csv", "json"):
            fmt = "csv"

        date_from = _valid_date(_query_get("date_from"))
        date_to = _valid_date(_query_get("date_to"))
        if date_from and date_to and date_from > date_to:
            date_from, date_to = date_to, date_from
        range_mode = bool(date_from or date_to)

        dates = {d for d in (_obj_date(obj) for obj in objs) if d != "未知日期"}
        has_unknown = any(_obj_date(obj) == "未知日期" for obj in objs)
        raw_wanted = str(_query_get("date") or "").strip()
        wanted = "未知日期" if raw_wanted == "未知日期" else _valid_date(raw_wanted)
        if range_mode:
            wanted = ""
        elif wanted == "未知日期":
            if not has_unknown:
                wanted = max(dates) if dates else ""
        elif wanted and wanted not in dates:
            wanted = max(dates) if dates else ""

        rows = []
        for obj in objs:
            d = _obj_date(obj)
            if range_mode:
                if not _date_in_range(d, date_from, date_to):
                    continue
            elif wanted and d != wanted:
                continue
            if not _history_match(obj, chat_type, model, keyword):
                continue
            rows.append(_normalize_record(obj))

        if range_mode:
            label = f"{date_from or '最早'}_{date_to or '最新'}"
        else:
            label = wanted or "全部"
        if model:
            safe_model = re.sub(r"[^\w.-]+", "_", model).strip("_")[:24]
            if safe_model:
                label += f"_{safe_model}"
        base = f"token记账本_{label}"

        if fmt == "json":
            content = json.dumps(rows, ensure_ascii=False, indent=2)
            mime = "application/json;charset=utf-8"
            filename = f"{base}.json"
        else:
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
                "LLM 轮次",
                "估算合计",
                "工具调用次数",
                "实际调用工具",
            ]

            def cell(value: Any) -> str:
                text = "" if value is None else str(value)
                # 防公式注入：会话名/昵称/工具名可能以 = + - @ 开头，Excel 会当公式执行
                if text[:1] in ("=", "+", "-", "@", "\t", "\r"):
                    text = "'" + text
                if any(ch in text for ch in ',"\n\r'):
                    return '"' + text.replace('"', '""') + '"'
                return text

            lines = [",".join(header)]
            for r in rows:
                actual = r.get("actual") or {}
                cache = r.get("cache") or {}
                est = r.get("estimate") or {}
                dur = r.get("duration_ms")
                called = r.get("called_tools") or []
                called_str = (
                    " / ".join(str(x) for x in called)
                    if isinstance(called, list)
                    else (str(called) if called else "")
                )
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
                            cell(_pick(r, "llm_rounds") or 0),
                            cell(_pick(est, "total")),
                            cell(_pick(r, "tool_rounds") or 0),
                            cell(called_str),
                        ]
                    )
                )
            # 带 BOM：Excel 直接双击打开不会乱码
            content = "\ufeff" + "\n".join(lines) + "\n"
            mime = "text/csv;charset=utf-8"
            filename = f"{base}.csv"

        return {
            "status": "ok",
            "data": {
                "date": wanted,
                "date_from": date_from,
                "date_to": date_to,
                "chat_type": chat_type,
                "model": model,
                "keyword": keyword,
                "format": fmt,
                "count": len(rows),
                "content": content,
                "mime": mime,
                "csv": content if fmt == "csv" else "",
                "json": content if fmt == "json" else "",
                "filename": filename,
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
        # 长期账本也是统计的一部分：清空记录时一并清掉，避免「清空了总数还在」
        # 换成新 dict 而不是原地 clear：线程池里的聚合读可能正持有旧引用遍历
        with self._daily_lock:
            self._daily_ledger = {}
            self._save_daily()
        self._budget_cache = None
        self._budget_warned.clear()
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

    # ---------- QQ 按需汇总（白名单 + 关键词触发） ----------

    def _report_qqs(self) -> set[str]:
        """配置里的 QQ 白名单（逗号 / 空格分隔）；空集合 = 功能关闭。"""
        raw = str(self.config.get("report_qq", "") or "")
        return {x for x in re.split(r"[\s,，;；]+", raw) if x}

    async def _build_report_text(self) -> str:
        """生成一份聊天里能直接读的消耗汇总（最近 31 天窗口，取今日 / 昨日 / 近 7 天 / 本月）。"""
        data = await self._trend_compute(31)
        prices = self._prices
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        yesterday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
        week_start = (now - timedelta(days=6)).strftime("%Y-%m-%d")
        month_start = today[:8] + "01"

        def empty() -> dict:
            return {"prompt": 0, "completion": 0, "cached": 0, "runs": 0, "cost": 0.0, "models": {}}

        by_day: dict[str, dict] = {}
        for key in ("ledger", "hidden"):
            for row in data.get(key) or []:
                if not isinstance(row, dict):
                    continue
                date = str(row.get("date") or "")
                if not date:
                    continue
                agg = by_day.setdefault(date, empty())
                prompt = int(row.get("prompt_tokens") or 0)
                completion = int(row.get("completion_tokens") or 0)
                cached = int(row.get("cached_tokens") or 0)
                agg["prompt"] += prompt
                agg["completion"] += completion
                agg["cached"] += cached
                agg["runs"] += int(row.get("runs") or 0)
                agg["cost"] += _cost_of_row(row, prices)
                for mname, m in (row.get("models") or {}).items():
                    if not isinstance(m, dict):
                        continue
                    mm = agg["models"].setdefault(
                        mname, {"prompt": 0, "completion": 0, "cached": 0, "runs": 0}
                    )
                    mm["prompt"] += int(m.get("prompt_tokens") or 0)
                    mm["completion"] += int(m.get("completion_tokens") or 0)
                    mm["cached"] += int(m.get("cached_tokens") or 0)
                    mm["runs"] += int(m.get("runs") or 0)

        def span(start: str, end: str) -> dict:
            out = empty()
            for date, agg in by_day.items():
                if not (start <= date <= end):
                    continue
                out["prompt"] += agg["prompt"]
                out["completion"] += agg["completion"]
                out["cached"] += agg["cached"]
                out["runs"] += agg["runs"]
                out["cost"] += agg["cost"]
                for mname, mm in agg["models"].items():
                    om = out["models"].setdefault(
                        mname, {"prompt": 0, "completion": 0, "cached": 0, "runs": 0}
                    )
                    for k in ("prompt", "completion", "cached", "runs"):
                        om[k] += mm[k]
            return out

        def hit_rate(agg: dict) -> str:
            p = agg["prompt"]
            return f"{agg['cached'] * 100.0 / p:.1f}%" if p > 0 else "—"

        def block(label: str, agg: dict) -> list[str]:
            return [
                f"{label}：{agg['runs']} 次 · 费用 ¥{agg['cost']:.2f}",
                f"输入 {_fmt_tokens(agg['prompt'])} · 输出 {_fmt_tokens(agg['completion'])} · 缓存命中 {hit_rate(agg)}",
            ]

        lines = [f"📊 Token 记账本 · {today[5:]} 消耗汇总"]
        if not by_day:
            lines.append("最近 31 天没有记录到模型调用。")
            return "\n".join(lines)

        today_agg = by_day.get(today) or empty()
        yday_agg = by_day.get(yesterday) or empty()
        week_agg = span(week_start, today)
        month_agg = span(month_start, today)

        lines.append("")
        lines.extend(block(f"今日（{today[5:]}）", today_agg))
        lines.append("")
        lines.extend(block(f"昨日（{yesterday[5:]}）", yday_agg))
        lines.append("")
        lines.append(f"近 7 天：{week_agg['runs']} 次 · 费用 ¥{week_agg['cost']:.2f}")
        lines.append(f"本月至今：{month_agg['runs']} 次 · 费用 ¥{month_agg['cost']:.2f}")

        daily_budget, monthly_budget = self._budget_cfg()
        if daily_budget > 0 or monthly_budget > 0:
            lines.append("")
            if daily_budget > 0:
                over = "（已超）" if today_agg["cost"] > daily_budget else ""
                lines.append(f"日预算 ¥{daily_budget:.2f} · 今日已用 ¥{today_agg['cost']:.2f}{over}")
            if monthly_budget > 0:
                over = "（已超）" if month_agg["cost"] > monthly_budget else ""
                lines.append(f"月预算 ¥{monthly_budget:.2f} · 本月已用 ¥{month_agg['cost']:.2f}{over}")

        top = sorted(
            week_agg["models"].items(),
            key=lambda kv: kv[1]["prompt"] + kv[1]["completion"],
            reverse=True,
        )[:3]
        if top:
            lines.append("")
            lines.append("近 7 天模型用量 Top 3")
            for i, (mname, mm) in enumerate(top, 1):
                cost = _cost_of_row(
                    {
                        "models": {
                            mname: {
                                "prompt_tokens": mm["prompt"],
                                "completion_tokens": mm["completion"],
                                "cached_tokens": mm["cached"],
                            }
                        }
                    },
                    prices,
                )
                lines.append(f"{i}. {mname} · {_fmt_tokens(mm['prompt'] + mm['completion'])} · ¥{cost:.2f}")

        notes = data.get("notes") or {}
        extra = []
        if int(notes.get("estimated_runs") or 0) > 0:
            extra.append(f"{notes['estimated_runs']} 条为估算用量")
        if int(notes.get("unrecorded_tokens") or 0) > 0:
            extra.append(f"另有 {_fmt_tokens(notes['unrecorded_tokens'])} token 是插件启用前的旧调用，未计入")
        if extra:
            lines.append("")
            lines.append("注：" + "；".join(extra))
        return "\n".join(lines)

    @filter.command(
        "看汇总",
        alias={"账单汇总", "消耗汇总", "看账单", "token汇总", "费用汇总", "看消耗", "看花费", "看费用", "消耗情况"},
    )
    async def cmd_report(self, event: AstrMessageEvent):
        """聊天里按需查看最近消耗汇总：仅在插件配置填了 QQ 白名单、且发送者在名单内时回复。"""
        qqs = self._report_qqs()
        if not qqs:
            return
        try:
            sender = str(event.get_sender_id() or "").strip()
        except Exception:
            sender = ""
        if sender not in qqs:
            return
        try:
            text = await self._build_report_text()
        except Exception as e:
            logger.warning(f"[context_inspector] 生成汇总失败: {e}")
            text = "汇总生成失败，请查看 AstrBot 日志。"
        try:  # 顺手把这个会话记成超预算提醒的默认目标
            self._remember_push_target(event.unified_msg_origin)
        except Exception:
            pass
        yield event.plain_result(text)

    # ---------- 会话用量 / 本轮上下文明细（聊天命令） ----------

    def _session_usage_rows(self, umo: str, hours: int = 24) -> tuple[list[dict], str]:
        """某个会话最近 N 小时内的流水（按时间倒序），返回（记录列表, 错误信息）。"""
        cutoff = datetime.now() - timedelta(hours=max(1, int(hours or 24)))
        # 只取覆盖这个时间窗的那几天（按天索引），不用把整份流水都过一遍
        objs, err = self._history_rows_since(cutoff.strftime("%Y-%m-%d"))
        rows: list[tuple[datetime, dict]] = []
        for obj in objs:
            if not isinstance(obj, dict) or str(obj.get("umo") or "") != umo:
                continue
            ts = str(obj.get("updated_at") or "")
            try:
                dt = datetime.strptime(ts[:19], "%Y-%m-%d %H:%M:%S")
            except Exception:
                continue
            if dt >= cutoff:
                rows.append((dt, obj))
        rows.sort(key=lambda x: x[0], reverse=True)
        return [r for _, r in rows], err

    def _session_usage_text(self, umo: str) -> str:
        """本会话近 24 小时用量（聊天里直接读）：次数、输入（命中/未命中）、输出、命中率、估算花费。"""
        rows, err = self._session_usage_rows(umo, 24)
        if not rows:
            live = self._records.get(umo)
            if isinstance(live, dict):
                # 记录缓存里的最近一轮也必须是 24 小时内的，否则不能当成「近 24 小时」展示
                try:
                    ts = str(live.get("updated_at") or "")[:19]
                    if datetime.strptime(ts, "%Y-%m-%d %H:%M:%S") >= datetime.now() - timedelta(hours=24):
                        rows = [live]
                except ValueError:
                    pass
        lines = ["本会话·近 24 小时"]
        if not rows:
            if err:
                lines.append("读取流水失败：" + str(err))
            else:
                lines.append("没有记录到模型调用。")
            return "\n".join(lines)
        prices = self._prices
        runs = 0
        prompt = completion = cached = uncached = 0
        cache_runs = 0
        cost = 0.0
        for obj in rows:
            runs += 1
            actual = obj.get("actual") or {}
            p = _pick(actual, "prompt_tokens")
            if p is None:
                est = obj.get("estimate") or {}
                p = _pick(est, "total") or 0
            c = _pick(actual, "completion_tokens") or 0
            cache = obj.get("cache") or {}
            cached_v = _pick(cache, "cached_tokens")
            uncached_v = _pick(cache, "uncached_tokens")
            prompt += max(0, int(p or 0))
            completion += max(0, int(c or 0))
            if cached_v is not None or uncached_v is not None:
                cache_runs += 1
                cached += max(0, int(cached_v or 0))
                uncached += max(0, int(uncached_v or 0))
            cost += _row_cost(
                int(p or 0), int(cached_v or 0), int(c or 0), _price_for(prices, obj.get("model"))
            )
        lines.append(f"调用 {runs} 次")
        if cache_runs > 0:
            lines.append(
                f"输入 {_fmt_tokens(prompt)}（命中 {_fmt_tokens(cached)} / 未命中 {_fmt_tokens(uncached)}）"
            )
        else:
            lines.append(f"输入 {_fmt_tokens(prompt)}")
        lines.append(f"输出 {_fmt_tokens(completion)}")
        if cache_runs > 0 and (cached + uncached) > 0:
            lines.append(f"缓存命中率 {cached * 100.0 / (cached + uncached):.2f}%")
        else:
            lines.append("缓存命中率 —")
        lines.append("")
        lines.append(f"估算花费 约 ¥{cost:.3f}")
        lines.append("（只是估算，正式账单看供应商后台）")
        return "\n".join(lines)

    def _context_detail_text(self, umo: str) -> str:
        """最近一轮 LLM 请求的上下文构成（历史消息 / 工具定义 / 系统提示 / 当前消息 / 图片）。"""
        record = self._records.get(umo)
        est: Any = None
        if isinstance(record, dict):
            est = record.get("estimate_last_round")
            if not isinstance(est, dict) or not est:
                est = record.get("estimate")
        if not isinstance(est, dict) or not est:
            # 记录缓存里没有估算（旧记录 / 已被上限淘汰），从最近 30 天的流水里找最近一条带估算的
            rows, _ = self._session_usage_rows(umo, 24 * 30)
            for row in rows:
                cand = row.get("estimate_last_round")
                if not isinstance(cand, dict) or not cand:
                    cand = row.get("estimate")
                if isinstance(cand, dict) and cand:
                    est = cand
                    break
        if not isinstance(est, dict) or not est:
            return "本会话还没有上下文记录，先让机器人回复一条消息。"
        items = [
            ("历史消息", int(est.get("history") or 0)),
            ("工具定义（tools schema）", int(est.get("tools") or 0)),
            ("系统提示（persona/指令）", int(est.get("system") or 0)),
            ("当前消息", int(est.get("prompt") or 0)),
            ("图片/语音", int(est.get("media") or 0)),
        ]
        extra = int(est.get("extra") or 0)
        if extra > 0:
            items.append(("临时注入", extra))
        total = sum(v for _, v in items) or int(est.get("total") or 0)
        items.sort(key=lambda kv: kv[1], reverse=True)
        lines = [f"本轮上下文明细：{_fmt_tokens(total, 2)} token"]
        for label, value in items:
            share = (value * 100.0 / total) if total > 0 else 0.0
            filled = int(round(share / 100.0 * 20))
            filled = max(0, min(20, filled))
            lines.append("█" * filled + "·" * (20 - filled))
            lines.append(f"{label}：{_fmt_tokens(value, 2)}（{share:.1f}%）")
        lines.append("口径：heuristic，工具定义为空时说明本轮没挂工具")
        return "\n".join(lines)

    @filter.command("会话用量", alias={"本会话用量", "会话消耗", "会话费用", "会话统计"})
    async def cmd_session_usage(self, event: AstrMessageEvent, mode: str = ""):
        """聊天里查看本会话近 24 小时用量；加「明细」看最近一轮的上下文构成。"""
        try:
            umo = str(getattr(event, "unified_msg_origin", "") or "")
            if not umo:
                return
            arg = str(mode or "").strip().lower()
            if arg in ("明细", "详情", "上下文", "detail", "ctx"):
                text = self._context_detail_text(umo)
            else:
                text = self._session_usage_text(umo)
        except Exception as e:
            logger.warning(f"[context_inspector] 会话用量生成失败: {e}")
            text = "会话用量生成失败，请查看 AstrBot 日志。"
        yield event.plain_result(text)
