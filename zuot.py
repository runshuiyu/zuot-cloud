#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
做T助手 · 云端版（无界面常驻）
--------------------------------
盘中每 25 秒拉一次腾讯免费行情（实时报价 + 当日分时），对跟踪池里的票计算：
  分时均价偏离 / 分时 RSI(14) / 当日振幅位置 / 拐头确认
出现「分时顶信号（高抛）」或「分时底信号（低吸）」时，推送到飞书卡片（可选企业微信）。
每只票每天顶、底各最多推 1 条，不刷屏。

常用命令：
  python3 zuot.py run                 # 前台常驻（一般用 start.sh 在后台跑）
  python3 zuot.py once                # 只跑一轮（调试）
  python3 zuot.py add 600667 --shares 3000 --cost 11.30
  python3 zuot.py remove 600667
  python3 zuot.py list                # 看跟踪池
  python3 zuot.py signals [YYYY-MM-DD]# 看信号留痕
  python3 zuot.py test                # 发一条测试推送到飞书/企微
  python3 zuot.py set feishu_webhook https://open.feishu.cn/open-apis/bot/v2/hook/xxxx
  python3 zuot.py set feishu_secret xxx
  python3 zuot.py set wecom_webhook https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=...
  python3 zuot.py set top_dev 0.9     # 改任意规则/配置项（rules 里的键、poll_seconds、t_ratio）
  python3 zuot.py status              # 看进程与最近状态
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import re
import sqlite3
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, "data")
CONFIG_PATH = os.path.join(BASE, "config.json")
DB_PATH = os.path.join(DATA_DIR, "zuot.db")
LOG_PATH = os.path.join(DATA_DIR, "zuot.log")
PID_PATH = os.path.join(DATA_DIR, "zuot.pid")

CST = timezone(timedelta(hours=8))
SIDE_CN = {"TOP": "顶信号 · 高抛", "BOT": "底信号 · 低吸"}
SIDE_SHORT = {"TOP": "高抛", "BOT": "低吸"}

DEFAULT_RULES = {
    "min_time": "09:50",
    "max_time": "14:45",
    "top_dev": 0.8,
    "bot_dev": -0.8,
    "top_rsi": 70.0,
    "bot_rsi": 30.0,
    "top_pos": 0.85,
    "bot_pos": 0.15,
    "rsi_period": 14,
}

DEFAULT_CONFIG = {
    "watch": [],
    "rules": dict(DEFAULT_RULES),
    "notify": {
        "feishu_webhook": "",
        "feishu_secret": "",
        "wecom_webhook": "",
        "enabled": True,
    },
    "position": {"t_ratio": 0.33},
    "poll_seconds": 25,
}


# ============================================================
# 时间 / 日志
# ============================================================
def now_cst() -> datetime:
    return datetime.now(CST)


def log(msg: str, quiet: bool = False) -> None:
    line = f"{now_cst():%F %T} {msg}"
    if not quiet:
        print(line, flush=True)
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


# ============================================================
# 配置 & SQLite
# ============================================================
def load_config() -> dict:
    cfg = json.loads(json.dumps(DEFAULT_CONFIG))
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, encoding="utf-8") as f:
                raw = json.load(f)
            for k in ("watch", "notify", "position"):
                if isinstance(raw.get(k), dict) or isinstance(raw.get(k), list):
                    if isinstance(cfg.get(k), dict):
                        cfg[k].update(raw[k])
                    else:
                        cfg[k] = raw[k]
            if isinstance(raw.get("rules"), dict):
                cfg["rules"].update(raw["rules"])
            if raw.get("poll_seconds"):
                cfg["poll_seconds"] = raw["poll_seconds"]
        except Exception as e:  # noqa: BLE001
            log(f"[warn] 读取 config.json 失败，使用默认配置: {e}")
    return cfg


def save_config(cfg: dict) -> None:
    tmp = CONFIG_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    os.replace(tmp, CONFIG_PATH)


def db() -> sqlite3.Connection:
    os.makedirs(DATA_DIR, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=15)
    con.row_factory = sqlite3.Row
    return con


def init_db() -> None:
    with db() as con:
        con.execute(
            """CREATE TABLE IF NOT EXISTS signals(
                date TEXT, code TEXT, side TEXT, time TEXT, price REAL, vwap REAL,
                dev REAL, rsi REAL, pos REAL, pushed INTEGER DEFAULT 0,
                push_result TEXT DEFAULT '', created_at TEXT,
                PRIMARY KEY(date, code, side))"""
        )
        con.execute(
            """CREATE TABLE IF NOT EXISTS day_minutes(
                date TEXT, code TEXT, time TEXT, price REAL, vol REAL, amount REAL,
                PRIMARY KEY(date, code, time))"""
        )


def get_signal(date: str, code: str, side: str):
    with db() as con:
        r = con.execute(
            "SELECT * FROM signals WHERE date=? AND code=? AND side=?", (date, code, side)
        ).fetchone()
        return dict(r) if r else None


def add_signal(rec: dict) -> None:
    with db() as con:
        con.execute(
            """INSERT OR IGNORE INTO signals
               (date, code, side, time, price, vwap, dev, rsi, pos, pushed, push_result, created_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                rec["date"], rec["code"], rec["side"], rec["time"], rec["price"], rec["vwap"],
                rec["dev"], rec["rsi"], rec["pos"], int(rec.get("pushed", 0)),
                rec.get("push_result", ""), now_cst().strftime("%F %T"),
            ),
        )


def mark_pushed(date: str, code: str, side: str, ok: bool, result: str) -> None:
    with db() as con:
        con.execute(
            "UPDATE signals SET pushed=?, push_result=? WHERE date=? AND code=? AND side=?",
            (1 if ok else 2, result, date, code, side),
        )


def list_signals(date: str | None = None, limit: int = 100) -> list[dict]:
    with db() as con:
        if date:
            rows = con.execute(
                "SELECT * FROM signals WHERE date=? ORDER BY time ASC, code ASC", (date,)
            ).fetchall()
        else:
            rows = con.execute(
                "SELECT * FROM signals ORDER BY date DESC, time DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]


def save_day_minutes(date: str, code: str, rows: list) -> None:
    if not rows:
        return
    with db() as con:
        con.executemany(
            "INSERT OR REPLACE INTO day_minutes(date, code, time, price, vol, amount) VALUES (?,?,?,?,?,?)",
            [(date, code, r[0], r[1], r[2], r[3]) for r in rows],
        )


# ============================================================
# 行情（腾讯免费接口）
# ============================================================
_HDRS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
    "Referer": "https://gu.qq.com/",
}


def normalize_code(raw: str) -> str:
    """600667 / sh600667 / 600667.SH / 159915 / bj430047 → 6 位带市场前缀的代码。"""
    s = re.sub(r"[\s\.]", "", str(raw or "")).lower()
    m = re.match(r"^(sh|sz|bj)(\d{6})$", s)
    if m:
        return m.group(1) + m.group(2)
    m = re.match(r"^(\d{6})(sh|sz|bj)$", s)
    if m:
        return m.group(2) + m.group(1)
    m = re.match(r"^(\d{6})$", s)
    if not m:
        raise ValueError(f"代码格式不对: {raw!r}（示例：600667、000017、159915）")
    d = m.group(1)
    if d.startswith("92"):
        return "bj" + d          # 北交所新代码 920xxx
    if d[0] in "569":
        return "sh" + d          # 6xx 沪市股票 / 5xx 沪市基金 / 9xx 沪B
    if d[0] in "0123":
        if d.startswith("11"):
            return "sh" + d      # 沪市可转债
        return "sz" + d          # 0xx 深主板 / 1xx 深市基金、可转债 / 2xx 深B / 3xx 创业板
    if d[0] in "48":
        return "bj" + d          # 4xxxxx / 8xxxxx 北交所
    raise ValueError(f"无法判断市场，请写成 sh/sz/bj 前缀: {raw!r}")


def _get(urls: list[str], timeout: float = 8.0, encoding: str | None = None) -> str:
    last = None
    for u in urls:
        try:
            r = requests.get(u, headers=_HDRS, timeout=timeout)
            if r.status_code == 200 and len(r.content) > 30:
                if encoding:
                    r.encoding = encoding
                return r.text
            last = f"HTTP {r.status_code}"
        except Exception as e:  # noqa: BLE001
            last = str(e)
    raise RuntimeError(f"请求失败: {last}")


def fetch_quotes(codes: list[str]) -> dict[str, dict]:
    """批量实时报价。返回 {code: {...}}，code 带 sh/sz/bj 前缀。"""
    out: dict[str, dict] = {}
    if not codes:
        return out
    for i in range(0, len(codes), 60):
        chunk = codes[i:i + 60]
        txt = _get(["https://qt.gtimg.cn/q=" + ",".join(chunk)], encoding="gbk")
        for line in txt.split(";"):
            line = line.strip()
            if not line.startswith("v_") or '="' not in line:
                continue
            key = line[2:line.index("=")]
            body = line[line.index('="') + 2:].rstrip('"')
            f = body.split("~")
            if len(f) < 38:
                continue
            try:
                price = float(f[3])
                prev = float(f[4])
                out[key] = {
                    "code": key,
                    "name": f[1],
                    "price": price,
                    "prev_close": prev,
                    "open": float(f[5]) if f[5] else None,
                    "high": float(f[33]) if f[33] else None,
                    "low": float(f[34]) if f[34] else None,
                    "chg_pct": float(f[32]) if f[32] else None,
                    "amount_wan": float(f[37]) if f[37] else None,
                    "quote_time": f[30],
                }
            except Exception:  # noqa: BLE001
                continue
    return out


def fetch_minute(code: str) -> dict:
    """当日分时。返回 {code, date:'YYYY-MM-DD', rows:[[HHMM, price, cum_vol_hand, cum_amt_yuan], ...]}"""
    url_path = f"/appstock/app/minute/query?code={code}"
    txt = _get(["https://ifzq.gtimg.cn" + url_path, "https://web.ifzq.gtimg.cn" + url_path])
    j = json.loads(txt)
    node = ((j.get("data") or {}).get(code) or {}).get("data") or {}
    date_raw = str(node.get("date") or "")
    date = f"{date_raw[:4]}-{date_raw[4:6]}-{date_raw[6:8]}" if len(date_raw) == 8 else ""
    rows = []
    for ln in node.get("data") or []:
        p = str(ln).split()
        if len(p) < 4:
            continue
        t = p[0]
        if not (("0930" <= t <= "1130") or ("1300" <= t <= "1500")):
            continue  # 丢掉集合竞价/盘后等行
        try:
            rows.append([t, float(p[1]), float(p[2]), float(p[3])])
        except Exception:  # noqa: BLE001
            continue
    return {"code": code, "date": date, "rows": rows}


# ============================================================
# 信号引擎（纯函数）
# ============================================================
def drop_forming_bar(rows: list, now_hm: str) -> list:
    """盘中把还没走完的当前分钟剔除（只保留 < now_hm 的已完成分钟）。"""
    return [r for r in rows if r[0] < now_hm]


def _wilder_rsi(closes: list[float], period: int) -> list[float | None]:
    n = len(closes)
    out: list[float | None] = [None] * n
    if n <= period or period <= 0:
        return out
    gains, losses = [], []
    for i in range(1, n):
        d = closes[i] - closes[i - 1]
        gains.append(max(d, 0.0))
        losses.append(max(-d, 0.0))
    ag = sum(gains[:period]) / period
    al = sum(losses[:period]) / period
    out[period] = 100.0 if al == 0 else (50.0 if ag == 0 else 100.0 - 100.0 / (1.0 + ag / al))
    for i in range(period + 1, n):
        ag = (ag * (period - 1) + gains[i - 1]) / period
        al = (al * (period - 1) + losses[i - 1]) / period
        out[i] = 100.0 if al == 0 else (50.0 if ag == 0 else 100.0 - 100.0 / (1.0 + ag / al))
    return out


def compute_features(rows: list, rules: dict) -> list[dict]:
    """每根已完成分时的特征：时间/价/均价/偏离%/RSI/日内位置/上一分钟价。"""
    if not rows:
        return []
    closes = [r[1] for r in rows]
    rsi = _wilder_rsi(closes, int(rules.get("rsi_period", 14) or 14))
    feats = []
    hi = lo = None
    for i, (t, price, cum_vol, cum_amt) in enumerate(rows):
        vwap = cum_amt / (cum_vol * 100.0) if cum_vol and cum_vol > 0 else price
        dev = (price / vwap - 1.0) * 100.0 if vwap else 0.0
        hi = price if hi is None else max(hi, price)
        lo = price if lo is None else min(lo, price)
        pos = 0.5 if hi == lo else (price - lo) / (hi - lo)
        feats.append({
            "time": f"{t[:2]}:{t[2:]}",
            "price": price,
            "vwap": vwap,
            "dev": dev,
            "rsi": rsi[i],
            "pos": pos,
            "prev_price": closes[i - 1] if i > 0 else None,
        })
    return feats


def evaluate_day(rows: list, rules: dict) -> list[dict]:
    """对一天的已完成分时找信号：顶、底各最多一条（取第一次满足条件的那一分钟）。"""
    rules = dict(DEFAULT_RULES, **(rules or {}))
    feats = compute_features(rows, rules)
    top = bot = None
    for f in feats:
        t = f["time"]
        if t < rules["min_time"] or t > rules["max_time"]:
            continue
        r = f["rsi"]
        pp = f["prev_price"]
        if r is None or pp is None:
            continue
        if top is None and f["dev"] >= rules["top_dev"] and r >= rules["top_rsi"] \
                and f["pos"] >= rules["top_pos"] and f["price"] < pp:
            top = {"side": "TOP", "time": t, "price": f["price"], "vwap": f["vwap"],
                   "dev": f["dev"], "rsi": r, "pos": f["pos"]}
        if bot is None and f["dev"] <= rules["bot_dev"] and r <= rules["bot_rsi"] \
                and f["pos"] <= rules["bot_pos"] and f["price"] > pp:
            bot = {"side": "BOT", "time": t, "price": f["price"], "vwap": f["vwap"],
                   "dev": f["dev"], "rsi": r, "pos": f["pos"]}
        if top and bot:
            break
    return [x for x in (top, bot) if x]


# ============================================================
# 推送：飞书卡片（主）+ 企业微信 markdown（备用/同时）
# ============================================================
def _feishu_sign(secret: str) -> tuple[str, str]:
    ts = str(int(time.time()))
    key = f"{ts}\n{secret}".encode("utf-8")
    sign = base64.b64encode(hmac.new(key, digestmod=hashlib.sha256).digest()).decode("utf-8")
    return ts, sign


def send_feishu(webhook: str, secret: str, title: str, md: str, template: str = "blue",
                note: str = "做T助手 · 仅为规则提醒，不构成投资建议，买卖自负") -> str:
    url = (webhook or "").strip()
    if not url:
        raise ValueError("未配置飞书 Webhook")
    if not url.startswith("https://"):
        raise ValueError("飞书 Webhook 应以 https:// 开头")
    body = {
        "msg_type": "interactive",
        "card": {
            "config": {"wide_screen_mode": True},
            "header": {"template": template, "title": {"tag": "plain_text", "content": title}},
            "elements": [
                {"tag": "div", "text": {"tag": "lark_md", "content": md}},
                {"tag": "hr"},
                {"tag": "note", "elements": [{"tag": "plain_text", "content": note}]},
            ],
        },
    }
    secret = (secret or "").strip()
    if secret:
        ts, sign = _feishu_sign(secret)
        body["timestamp"] = ts
        body["sign"] = sign
    r = requests.post(url, json=body, timeout=10)
    try:
        j = r.json()
    except Exception:  # noqa: BLE001
        raise RuntimeError(f"飞书返回非 JSON（HTTP {r.status_code}）: {r.text[:120]}")
    ok = j.get("code") == 0 or j.get("StatusCode") == 0
    if not ok:
        raise RuntimeError(f"飞书返回: {j}")
    return "飞书 ok"


def send_feishu_text(webhook: str, secret: str, text: str) -> str:
    body = {"msg_type": "text", "content": {"text": text}}
    secret = (secret or "").strip()
    if secret:
        ts, sign = _feishu_sign(secret)
        body["timestamp"] = ts
        body["sign"] = sign
    r = requests.post(webhook.strip(), json=body, timeout=10)
    try:
        j = r.json()
    except Exception:  # noqa: BLE001
        raise RuntimeError(f"飞书返回非 JSON（HTTP {r.status_code}）: {r.text[:120]}")
    if not (j.get("code") == 0 or j.get("StatusCode") == 0):
        raise RuntimeError(f"飞书返回: {j}")
    return "飞书(文本) ok"


def send_wecom(webhook: str, title: str, md: str) -> str:
    url = (webhook or "").strip()
    if not url:
        raise ValueError("未配置企业微信 Webhook")
    content = f"**{title}**\n\n{md}"
    b = content.encode("utf-8")
    if len(b) > 4000:
        content = b[:3900].decode("utf-8", "ignore")
    r = requests.post(url, json={"msgtype": "markdown", "markdown": {"content": content}}, timeout=10)
    j = r.json()
    if j.get("errcode") == 0:
        return "企业微信 ok"
    raise RuntimeError(f"企业微信失败: {j}")


def send_all(cfg_notify: dict, title: str, md: str, template: str = "blue") -> tuple[bool, str]:
    """按配置推送：飞书为主，企业微信可选。返回 (是否至少成功一个, 描述)。"""
    if not cfg_notify.get("enabled", True):
        return False, "推送已关闭"
    results, errors = [], []
    fw = (cfg_notify.get("feishu_webhook") or "").strip()
    if fw:
        try:
            results.append(send_feishu(fw, cfg_notify.get("feishu_secret", ""), title, md, template))
        except Exception as e:  # noqa: BLE001
            errors.append(f"飞书: {e}")
            try:
                plain = f"{title}\n\n{md.replace('**', '').replace('｜', ' | ')}"
                results.append(send_feishu_text(fw, cfg_notify.get("feishu_secret", ""), plain))
            except Exception as e2:  # noqa: BLE001
                errors.append(f"飞书文本: {e2}")
    ww = (cfg_notify.get("wecom_webhook") or "").strip()
    if ww:
        try:
            results.append(send_wecom(ww, title, md))
        except Exception as e:  # noqa: BLE001
            errors.append(f"企业微信: {e}")
    if not fw and not ww:
        return False, "未配置任何推送通道"
    return (len(results) > 0), ("；".join(results) if results else "；".join(errors))


def notify_configured(cfg_notify: dict) -> bool:
    return bool((cfg_notify.get("feishu_webhook") or "").strip() or (cfg_notify.get("wecom_webhook") or "").strip())


# ============================================================
# 盘中监控
# ============================================================
def trading_status(now: datetime, market_date: str = "") -> str:
    if now.weekday() >= 5:
        return "休市"
    today = now.strftime("%F")
    if market_date and market_date != today:
        return "休市"
    hm = now.strftime("%H:%M")
    if hm < "09:15":
        return "未开盘"
    if hm < "09:30":
        return "集合竞价"
    if "09:30" <= hm < "11:30":
        return "交易中"
    if "11:30" <= hm < "13:00":
        return "午间休市"
    if "13:00" <= hm < "15:00":
        return "交易中"
    return "已收盘"


class Monitor:
    def __init__(self) -> None:
        self.status = {"trading_status": "--", "updated_at": "", "market_date": "", "error": ""}
        self._wake = threading.Event()
        self._stop = False

    # ---------- 循环 ----------
    def start(self) -> None:
        threading.Thread(target=self._loop, name="zuot-monitor", daemon=True).start()

    def wake(self) -> None:
        self._wake.set()

    def _loop(self) -> None:
        last_hb = 0.0
        while not self._stop:
            try:
                self.refresh()
            except Exception as e:  # noqa: BLE001
                self.status["error"] = str(e)
                log(f"[错误] refresh 异常: {e}\n{traceback.format_exc(limit=3)}")
            now = now_cst()
            if time.time() - last_hb > 1800:
                last_hb = time.time()
                log(f"[心跳] {now:%F %T} 状态={self.status.get('trading_status')} 池子={len(load_config().get('watch') or [])} 只"
                    f" notify={'on' if ((load_config().get('notify') or {}).get('enabled', True)) else 'off'}", quiet=True)
            cfg = load_config()
            poll = int(cfg.get("poll_seconds") or 25)
            poll = max(10, poll)
            if self.status.get("trading_status") != "交易中":
                poll = max(poll, 60)
                hm = now.strftime("%H:%M")
                if hm < "09:05" or hm > "15:10":
                    poll = 300  # 夜里/盘后放慢
            self._wake.wait(poll)
            self._wake.clear()

    # ---------- 一轮刷新 ----------
    def refresh(self) -> None:
        cfg = load_config()
        rules = dict(DEFAULT_RULES, **(cfg.get("rules") or {}))
        ntf = cfg.get("notify") or {}
        watch = [w for w in cfg.get("watch", []) if w.get("enabled", True)]
        now = now_cst()
        now_hm = now.strftime("%H:%M")
        self.status["updated_at"] = now.strftime("%F %T")

        if not watch:
            self.status["trading_status"] = trading_status(now)
            return

        codes = [w["code"] for w in watch]
        try:
            quotes = fetch_quotes(codes)
        except Exception as e:  # noqa: BLE001
            quotes = {}
            self.status["error"] = f"行情接口失败: {e}"
            log(f"[warn] 实时报价失败: {e}")

        def get_minute(code):
            try:
                return code, fetch_minute(code)
            except Exception as e:  # noqa: BLE001
                log(f"[warn] {code} 分时拉取失败: {e}")
                return code, None

        with ThreadPoolExecutor(max_workers=4) as ex:
            minutes = dict(ex.map(get_minute, codes))

        today = now.strftime("%F")
        market_date = ""
        for _c, m in minutes.items():
            if m and m.get("date"):
                market_date = m["date"]
                break
        self.status["market_date"] = market_date
        st = trading_status(now, market_date)
        if market_date and market_date != today:
            st = "休市"
        self.status["trading_status"] = st

        for w in watch:
            code = w["code"]
            q = quotes.get(code) or {}
            m = minutes.get(code)
            rows = m["rows"] if m else []
            rows_done = drop_forming_bar(rows, now_hm) if st == "交易中" else rows

            if rows and m and m.get("date"):
                try:
                    save_day_minutes(m["date"], code, rows)
                except Exception:  # noqa: BLE001
                    pass

            wrules = dict(rules, **(w.get("rules") or {}))   # 单只票可单独覆盖阈值
            sigs = evaluate_day(rows_done, wrules) if rows_done else []
            if not (m and m.get("date") == today and sigs):
                continue
            for s in sigs:
                if get_signal(today, code, s["side"]):
                    continue
                rec = {
                    "date": today, "code": code, "side": s["side"], "time": s["time"],
                    "price": s["price"], "vwap": s["vwap"], "dev": s["dev"],
                    "rsi": s["rsi"], "pos": s["pos"],
                }
                sig_min = int(s["time"][:2]) * 60 + int(s["time"][3:5])
                now_min = now.hour * 60 + now.minute
                fresh = 0 <= now_min - sig_min <= 6
                can_push = fresh and st == "交易中" and ntf.get("enabled", True)
                if not can_push:
                    rec["pushed"] = 0
                    rec["push_result"] = "未推送（非盘中触发或已过时）"
                    add_signal(rec)
                    log(f"[记录] {today} {code} {s['side']} {s['time']} @{s['price']:.3f} → 未推送（{st}，已过时或非盘中）")
                    continue
                rec["pushed"] = 1
                add_signal(rec)
                ok, res = self._push_signal(rec, w, q, wrules, ntf)
                mark_pushed(today, code, s["side"], ok, ("已推送 · " if ok else "推送失败 · ") + res)
                log(f"[{'推送' if ok else '推送失败'}] {today} {code} {s['side']} {s['time']} @{s['price']:.3f} -> {res}")

    def _push_signal(self, rec: dict, w: dict, q: dict, rules: dict, ntf: dict):
        code = rec["code"]
        name = (q or {}).get("name") or (w.get("name") or code)
        side = rec["side"]
        shares = int(w.get("shares", 0) or 0)
        ratio = float((load_config().get("position") or {}).get("t_ratio", 0.33) or 0.33)
        qty = int(shares * ratio // 100 * 100) if shares >= 100 else 0
        price = rec["price"]
        prev = (q or {}).get("prev_close")
        if isinstance(prev, (int, float)) and prev:
            chg = (price / prev - 1) * 100
        else:
            chg = (q or {}).get("chg_pct")
        if side == "TOP":
            action = f"卖出 {qty} 股（底仓 {shares} 股 × {int(ratio*100)}%）" if qty else "高抛减仓（未设底仓，按自己的仓位来）"
            cond = f"高于均价线 {rules['top_dev']}% + RSI≥{rules['top_rsi']:.0f} + 日内高位 + 冲高回落"
            tpl = "orange"
            title = f"【做T·分时顶信号】{name} {rec['time']} 高抛"
        else:
            action = f"买回 {qty} 股（底仓 {shares} 股 × {int(ratio*100)}%）" if qty else "低吸买回（未设底仓，按自己的仓位来）"
            cond = f"低于均价线 {abs(rules['bot_dev'])}% + RSI≤{rules['bot_rsi']:.0f} + 日内低位 + 止跌回升"
            tpl = "blue"
            title = f"【做T·分时底信号】{name} {rec['time']} 低吸"

        chg_txt = f"{chg:+.2f}%" if isinstance(chg, (int, float)) else "--"
        md = "\n".join([
            f"**标的**　{code[2:]} {name}",
            f"**时间**　{rec['date'][5:]} {rec['time']}",
            f"**现价**　{price:.3f} 元（当日 {chg_txt}）",
            f"**分时均价**　{rec['vwap']:.3f} 元　偏离 **{rec['dev']:+.2f}%**",
            f"**分时RSI**　{rec['rsi']:.0f}　**日内位置**　{rec['pos']*100:.0f}%",
            f"**建议**　{action}",
            f"**依据**　{cond}",
        ])
        return send_all(ntf, title, md, template=tpl)


# ============================================================
# 命令行
# ============================================================
def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except Exception:  # noqa: BLE001
        return False


def cmd_run(_a) -> int:
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(PID_PATH, "w") as f:
        f.write(str(os.getpid()))
    init_db()
    log(f"===== 做T助手(云端) 启动 pid={os.getpid()} =====")
    mon = Monitor()
    mon.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log("收到 Ctrl-C，退出")
    finally:
        pass
    return 0


def cmd_once(_a) -> int:
    init_db()
    mon = Monitor()
    t0 = time.time()
    mon.refresh()
    cfg = load_config()
    log(f"[once] 状态={mon.status.get('trading_status')} 池子={len(cfg.get('watch') or [])} 只 耗时={time.time()-t0:.2f}s")
    return 0


def cmd_github_run(a) -> int:
    """GitHub Actions 用：等到 09:15 后开始盯盘，每 25 秒一轮，直到 --until（默认 14:50）退出。
    runner 是临时容器，DB 不跨运行保留，所以只依赖「当天 DB」去重即可（单次运行覆盖全天）。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    init_db()
    until = a.until or "14:50"
    now = now_cst()
    log(f"===== 做T助手(GitHub Actions) 启动 pid={os.getpid()} now={now:%F %T} until={until} =====")
    if now.weekday() >= 5:
        log("[gh] 周末，直接退出")
        return 0
    mon = Monitor()
    while True:
        now = now_cst()
        hm = now.strftime("%H:%M")
        if hm >= until:
            log(f"[gh] 已到 {until}，退出（最后状态 {mon.status.get('trading_status')}）")
            return 0
        if hm < "09:15":
            time.sleep(20)
            continue
        try:
            mon.refresh()
        except Exception as e:  # noqa: BLE001
            log(f"[错误] gh refresh 异常: {e}")
        time.sleep(25)


def _next_window_start(now: datetime) -> datetime:
    """下一个盯盘窗口起点：工作日 09:15。"""
    cand = now.replace(hour=9, minute=15, second=0, microsecond=0)
    if now >= cand:
        cand = cand + timedelta(days=1)
    while cand.weekday() >= 5:
        cand = cand + timedelta(days=1)
    return cand


def _gh_dispatch_successor(chunk: int = 335) -> bool:
    """用仓库自带的 GITHUB_TOKEN 派发下一棒（workflow_dispatch 不受 schedule 延迟影响，通常 20~60 秒内起跑）。"""
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or ""
    repo = os.environ.get("GITHUB_REPOSITORY") or "runshuiyu/zuot-cloud"
    if not token:
        log("[relay] 缺少 GITHUB_TOKEN，无法交接")
        return False
    url = f"https://api.github.com/repos/{repo}/actions/workflows/zuot-gh.yml/dispatches"
    body = {"ref": "main", "inputs": {"mode": "relay", "chunk": str(int(chunk))}}
    hdr = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
    for i in range(1, 4):
        try:
            r = requests.post(url, json=body, headers=hdr, timeout=30)
            if r.status_code in (200, 201, 204):
                log(f"[relay] 已派发下一棒（HTTP {r.status_code}，第 {i} 次）")
                return True
            log(f"[relay] 派发失败（第 {i} 次）HTTP {r.status_code}: {r.text[:200]}")
        except Exception as e:  # noqa: BLE001
            log(f"[relay] 派发异常（第 {i} 次）: {e}")
        time.sleep(15)
    return False


def _snap_deadline(now: datetime, deadline: datetime) -> datetime:
    """把收棒时间挪出盯盘窗口（工作日 09:15~14:50），保证每次交接都发生在非交易时段：
    这样新起跑的 runner（空 DB 重建去重表）绝不会把几分钟前刚推过的信号再推一遍。
    - 若收棒时间落在窗口内：优先提前到当天 09:12（离窗口开始还差 3 分钟以上时）；
    - 否则（已经 09:12 之后）就顺延到 14:50 收盘收棒。"""
    if deadline.weekday() >= 5:
        return deadline
    hm = deadline.strftime("%H:%M")
    if not ("09:15" <= hm < "14:50"):
        return deadline
    back = deadline.replace(hour=9, minute=12, second=0, microsecond=0)
    if (back - now).total_seconds() >= 180:
        return back
    return deadline.replace(hour=14, minute=50, second=0, microsecond=0)


def cmd_github_relay(a) -> int:
    """GitHub Actions 接力棒：一棒最多 chunk 分钟。
    - 在工作日 09:15~14:50 之间：每 25 秒刷新一轮（盯盘、推信号）；
    - 其余时间：休眠等待下一个 09:15（每 30 秒醒一次看表，每 30 分钟打一条心跳）；
    - 本棒临近结束：派发下一棒（workflow_dispatch，秒级起跑）→ 全天候不断链，开盘误差 ≈ runner 启动 20~40 秒。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    init_db()
    chunk = float(getattr(a, "chunk", 335) or 335)
    chunk = max(1.0, min(chunk, 340.0))
    started = time.time()
    now0 = now_cst()
    dl_dt = now0 + timedelta(minutes=chunk)
    if chunk >= 60:  # 手动的短测试棒（<60 分钟）不做窗口对齐
        dl_dt = _snap_deadline(now0, dl_dt)
    deadline = started + max(30.0, (dl_dt - now0).total_seconds())
    log(f"===== 做T助手(GitHub relay) 启动 pid={os.getpid()} now={now0:%F %T} 本棒={chunk:.0f}分钟 收棒={dl_dt:%F %H:%M} =====")
    mon = Monitor()
    last_hb = 0.0
    while time.time() < deadline:
        now = now_cst()
        hm = now.strftime("%H:%M")
        in_win = now.weekday() < 5 and "09:15" <= hm < "14:50"
        if in_win:
            try:
                mon.refresh()
            except Exception as e:  # noqa: BLE001
                log(f"[错误] relay refresh 异常: {e}")
            if time.time() - last_hb > 1800:
                last_hb = time.time()
                log(f"[心跳] {now:%F %T} 盯盘中 状态={mon.status.get('trading_status')} 池子={len(load_config().get('watch') or [])} 只 "
                    f"本棒剩 {(deadline - time.time()) / 60:.0f} 分钟", quiet=True)
            time.sleep(max(1.0, min(25.0, deadline - time.time())))
        else:
            nxt = _next_window_start(now)
            if time.time() - last_hb > 1800:
                last_hb = time.time()
                log(f"[心跳] {now:%F %T} 休眠中，下一盯盘窗口 {nxt:%F %H:%M}，本棒剩 {(deadline - time.time()) / 60:.0f} 分钟", quiet=True)
            remain = min((nxt - now).total_seconds(), deadline - time.time())
            time.sleep(max(1.0, min(30.0, remain)))
    ok = _gh_dispatch_successor(335)
    log(f"[relay] 本棒结束（now={now_cst():%F %T}），交接{'成功' if ok else '失败'}")
    return 0 if ok else 1


def cmd_add(a) -> int:
    cfg = load_config()
    try:
        code = normalize_code(a.code)
    except ValueError as e:
        print("错误:", e)
        return 2
    if any(w["code"] == code for w in cfg["watch"]):
        print(f"{code} 已在跟踪池里")
    try:
        q = fetch_quotes([code]).get(code) or {}
    except Exception as e:  # noqa: BLE001
        print(f"拉取行情失败: {e}")
        return 1
    if not q:
        print(f"没查到 {code} 的行情，代码可能不对")
        return 1
    cfg["watch"].append({
        "code": code, "name": q.get("name") or code,
        "shares": int(a.shares or 0), "cost": float(a.cost or 0.0), "enabled": True,
    })
    save_config(cfg)
    print(f"已添加: {code} {q.get('name')}  现价 {q.get('price')}  底仓 {int(a.shares or 0)} 股  成本 {float(a.cost or 0.0):.3f}")
    return 0


def cmd_remove(a) -> int:
    cfg = load_config()
    try:
        code = normalize_code(a.code)
    except ValueError:
        code = a.code
    before = len(cfg["watch"])
    cfg["watch"] = [w for w in cfg["watch"] if w["code"] != code]
    save_config(cfg)
    print("已移出" if len(cfg["watch"]) < before else "跟踪池里没有这只")
    return 0


def cmd_list(_a) -> int:
    cfg = load_config()
    print(f"跟踪池（{len(cfg['watch'])} 只）:")
    for w in cfg["watch"]:
        print(f"  {w['code']}  {w.get('name', ''):<8} 底仓 {w.get('shares', 0)} 股  成本 {w.get('cost', 0)}  启用={w.get('enabled', True)}")
    n = cfg.get("notify") or {}
    print(f"推送: 飞书={'已配' if (n.get('feishu_webhook') or '').strip() else '未配'}  企业微信={'已配' if (n.get('wecom_webhook') or '').strip() else '未配'}  启用={n.get('enabled', True)}")
    print(f"规则: 顶 dev≥{cfg['rules']['top_dev']}% RSI≥{cfg['rules']['top_rsi']} pos≥{cfg['rules']['top_pos']} | "
          f"底 dev≤{cfg['rules']['bot_dev']}% RSI≤{cfg['rules']['bot_rsi']} pos≤{cfg['rules']['bot_pos']} | 时间窗 {cfg['rules']['min_time']}–{cfg['rules']['max_time']}")
    return 0


def cmd_signals(a) -> int:
    init_db()
    rows = list_signals(a.date, limit=a.limit)
    if not rows:
        print("没有信号记录")
        return 0
    for r in rows:
        print(f"{r['date']} {r['time']} {r['code']} {SIDE_CN.get(r['side'], r['side'])} 价 {r['price']:.3f} "
              f"均价 {r['vwap']:.3f} 偏离 {r['dev']:+.2f}% RSI {r['rsi']:.0f} 位置 {r['pos']*100:.0f}% | {r['push_result']}")
    return 0


def cmd_test(a) -> int:
    cfg = load_config()
    ntf = cfg.get("notify") or {}
    if a.feishu:
        ntf = dict(ntf, feishu_webhook=a.feishu.strip())
    if not notify_configured(ntf):
        print("还没配推送：先 set feishu_webhook https://... 或 set wecom_webhook https://...")
        return 2
    title = "【做T助手·云端】推送测试"
    md = "\n".join([
        "**云端做T助手已接管**",
        f"时间：{now_cst():%F %T}",
        "以后工作日盘中出现**分时顶信号（高抛）**或**分时底信号（低吸）**时，会推一条到这个群。",
        "每只票每天最多各推一次，不刷屏。",
    ])
    ok, res = send_all(ntf, title, md, template="turquoise")
    print(("成功: " if ok else "失败: ") + res)
    return 0 if ok else 1


def cmd_set(a) -> int:
    cfg = load_config()
    key, val = a.key, a.value
    if key in ("feishu_webhook", "feishu_secret", "wecom_webhook"):
        cfg["notify"][key] = val.strip()
    elif key == "enabled":
        cfg["notify"]["enabled"] = val.strip().lower() in ("1", "true", "on", "yes")
    elif key == "t_ratio":
        cfg["position"]["t_ratio"] = float(val)
    elif key == "poll_seconds":
        cfg["poll_seconds"] = int(val)
    elif key in DEFAULT_RULES:
        cfg["rules"][key] = val if key in ("min_time", "max_time") else float(val)
    else:
        print(f"不认识的配置项: {key}")
        return 2
    save_config(cfg)
    print(f"已设置 {key} = {val if 'secret' not in key else '***'}")
    return 0


def cmd_status(_a) -> int:
    alive, pid = False, None
    if os.path.exists(PID_PATH):
        try:
            pid = int(open(PID_PATH).read().strip())
            alive = _pid_alive(pid)
        except Exception:  # noqa: BLE001
            pass
    print(f"进程: {'运行中 pid=' + str(pid) if alive else '未运行'}")
    cfg = load_config()
    print(f"跟踪池: {len(cfg.get('watch') or [])} 只")
    if os.path.exists(LOG_PATH):
        lines = open(LOG_PATH, encoding="utf-8", errors="ignore").read().splitlines()[-12:]
        print("最近日志:")
        for ln in lines:
            print("  " + ln)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="做T助手 · 云端版")
    sub = ap.add_subparsers(dest="cmd")

    sub.add_parser("run").set_defaults(fn=cmd_run)
    sub.add_parser("once").set_defaults(fn=cmd_once)

    p = sub.add_parser("github-run")
    p.add_argument("--until", default="14:50")
    p.set_defaults(fn=cmd_github_run)

    p = sub.add_parser("github-relay")
    p.add_argument("--chunk", default="335")
    p.set_defaults(fn=cmd_github_relay)

    p = sub.add_parser("add")
    p.add_argument("code")
    p.add_argument("--shares", type=int, default=0)
    p.add_argument("--cost", type=float, default=0.0)
    p.set_defaults(fn=cmd_add)

    p = sub.add_parser("remove")
    p.add_argument("code")
    p.set_defaults(fn=cmd_remove)

    sub.add_parser("list").set_defaults(fn=cmd_list)

    p = sub.add_parser("signals")
    p.add_argument("date", nargs="?", default=None)
    p.add_argument("--limit", type=int, default=100)
    p.set_defaults(fn=cmd_signals)

    p = sub.add_parser("test")
    p.add_argument("--feishu", default="")
    p.set_defaults(fn=cmd_test)

    p = sub.add_parser("set")
    p.add_argument("key")
    p.add_argument("value")
    p.set_defaults(fn=cmd_set)

    sub.add_parser("status").set_defaults(fn=cmd_status)

    a = ap.parse_args()
    if not getattr(a, "fn", None):
        ap.print_help()
        return 1
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())