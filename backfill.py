#!/usr/bin/env python3
"""Polymarket Perps 公开历史行情回补。

只读公开行情接口，不下单、不需要任何密钥，仅依赖 Python 标准库。

拉取的数据集（每个合约、每个自然月一个文件）：
    klines        K 线，GET /v1/info/klines            data/klines/<SYMBOL>/YYYY-MM.jsonl.gz
    book_depth    订单簿深度时间序列，/v1/info/book-depth  data/book_depth/<SYMBOL>/YYYY-MM.jsonl.gz
    funding       资金费历史，GET /v1/info/funding        data/funding/<SYMBOL>/YYYY-MM.jsonl.gz
    book_sample   订单簿逐档快照抽样，/v1/info/book-history（每 SAMPLE_EVERY_DAYS 天取一个 3 小时窗口，
                  每 SAMPLE_THIN 份保留 1 份），用来按给定名义精确计算滑点并校准 book_depth
另存：data/instruments/YYYY-MM-DD.json.gz（合约列表），data/_runs/<run>.json（本次运行的统计和错误）。

每行是接口返回 data 数组里的一个原始元素，不做任何改写。
已完成的月份（月末早于现在 2 天）且文件已存在时跳过；当前月和上个月每次重拉，所以每日定时运行即可增量更新。
"""
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = os.environ.get("PERPS_API", "https://api.perpetuals.polymarket.com").rstrip("/")
OUT = Path(os.environ.get("OUT_DIR", "data"))
START = os.environ.get("START", "2026-05-05")          # 订单簿历史的起点（文档所写）
KLINE_INTERVAL = os.environ.get("KLINE_INTERVAL", "5m")
DEPTH_INTERVAL = os.environ.get("DEPTH_INTERVAL", "5m")
SAMPLE_EVERY_DAYS = int(os.environ.get("SAMPLE_EVERY_DAYS", "7"))
SAMPLE_DEPTH = int(os.environ.get("SAMPLE_DEPTH", "20"))
SAMPLE_THIN = int(os.environ.get("SAMPLE_THIN", "4"))   # 30 秒一份，每 4 份留 1 份 = 2 分钟
DATASETS = [d.strip() for d in os.environ.get("DATASETS", "klines,book_depth,funding,book_sample").split(",") if d.strip()]
SYMBOLS = {s.strip() for s in os.environ.get("SYMBOLS", "").split(",") if s.strip()}
WORKERS = int(os.environ.get("WORKERS", "4"))
PAUSE = float(os.environ.get("PAUSE", "0.1"))           # 每个请求后的停顿，保持克制
MAX_REQUESTS = int(os.environ.get("MAX_REQUESTS", "0"))  # 0 表示不限；试跑时可设小值

TIMEOUT = 20
RETRIES = 5
RETRY_STATUS = {429, 500, 502, 503, 504}
USER_AGENT = "perps-collector/0.2 (read-only market data research)"
DAY = 86_400_000
WINDOW = 30 * DAY                                        # book-depth 单次最多 31 天，统一按 30 天切窗

stats = {"requests": 0, "errors": [], "files": 0, "rows": 0}


def now_ms() -> int:
    return int(time.time() * 1000)


def get(path: str, **params):
    if MAX_REQUESTS and stats["requests"] >= MAX_REQUESTS:
        raise RuntimeError("MAX_REQUESTS reached")
    url = f"{BASE}/v1/info/{path}?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    last = "unknown"
    for attempt in range(RETRIES):
        stats["requests"] += 1
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                out = json.load(resp)
            time.sleep(PAUSE)
            return out
        except urllib.error.HTTPError as e:
            body = e.read(300).decode("utf-8", "replace")
            last = f"HTTP {e.code} {body}"
            if e.code not in RETRY_STATUS:
                break
        except Exception as e:
            last = f"{type(e).__name__}: {e}"
        time.sleep(min(30, 1.0 * 2 ** attempt))
    raise RuntimeError(f"{path} {params}: {last}")


def entry_ts(e):
    if isinstance(e, list):
        return int(e[0])
    return int(e["timestamp"])


def page_all(path: str, start: int, end: int, cursor_mode=False, **params):
    """取 [start, end] 内全部条目。兼容升序/降序和 cursor 分页；无进展时停止并报错。"""
    rows, s, e, cursor = [], start, end, None
    while True:
        p = dict(params, start_timestamp=s, end_timestamp=e)
        if cursor:
            p["cursor"] = cursor
        res = get(path, **p)
        if not isinstance(res, dict) or "data" not in res:
            raise RuntimeError(f"{path}: 返回里没有 data 字段: {str(res)[:200]}")
        data = res["data"] or []
        rows.extend(data)
        if not res.get("more") or not data:
            break
        if cursor_mode and res.get("cursor"):
            cursor = res["cursor"]
            continue
        first, last = entry_ts(data[0]), entry_ts(data[-1])
        if first <= last:          # 升序：从最后一条之后继续
            if last + 1 <= s:
                raise RuntimeError(f"{path}: 分页没有进展 (start={s})")
            s = last + 1
        else:                      # 降序：把 end 往前挪
            if last - 1 >= e:
                raise RuntimeError(f"{path}: 分页没有进展 (end={e})")
            e = last - 1
        if s > e:
            break
    return rows


def month_ranges(start: int, end: int):
    d = datetime.fromtimestamp(start / 1000, timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    while int(d.timestamp() * 1000) <= end:
        nxt = (d + timedelta(days=32)).replace(day=1)
        a, b = int(d.timestamp() * 1000), int(nxt.timestamp() * 1000) - 1
        yield d.strftime("%Y-%m"), max(a, start), min(b, end), b
        d = nxt


def write_rows(path: Path, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    seen, uniq = set(), []
    for r in rows:
        k = json.dumps(r, sort_keys=True, separators=(",", ":"))
        if k not in seen:
            seen.add(k)
            uniq.append((entry_ts(r), r))
    uniq.sort(key=lambda x: x[0])
    tmp = path.with_suffix(".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        for _, r in uniq:
            f.write(json.dumps(r, separators=(",", ":"), ensure_ascii=False) + "\n")
    tmp.replace(path)
    stats["files"] += 1
    stats["rows"] += len(uniq)


def fetch_month(ds: str, inst: dict, a: int, b: int):
    iid = inst["instrument_id"]
    if ds == "klines":
        rows = []
        for w in range(a, b + 1, WINDOW):
            rows += page_all("klines", w, min(w + WINDOW - 1, b), instrument_id=iid, interval=KLINE_INTERVAL)
        return rows
    if ds == "book_depth":
        rows = []
        for w in range(a, b + 1, WINDOW):
            rows += page_all("book-depth", w, min(w + WINDOW - 1, b), instrument_id=iid, interval=DEPTH_INTERVAL)
        return rows
    if ds == "funding":
        return page_all("funding", a, b, instrument_id=iid)
    if ds == "book_sample":
        rows, day0 = [], int(datetime.fromisoformat(START).replace(tzinfo=timezone.utc).timestamp() * 1000)
        k = 0
        t = day0
        while t <= b:
            if t >= a:
                # 窗口起点在一天内轮换（0/3/6/.../21 点），避免只看同一个时段
                ws = t + (k % 8) * 3 * 3_600_000
                we = min(ws + 3 * 3_600_000 - 1, b, now_ms() - 120_000)
                if ws < we:
                    snaps = page_all("book-history", ws, we, cursor_mode=True,
                                     instrument_id=iid, depth=SAMPLE_DEPTH, sort="asc")
                    snaps.sort(key=entry_ts)
                    rows += snaps[::SAMPLE_THIN]
            t += SAMPLE_EVERY_DAYS * DAY
            k += 1
        return rows
    raise ValueError(ds)


def job(args):
    ds, inst, ym, a, b, month_end, end = args
    sym = inst.get("symbol") or str(inst["instrument_id"])
    path = OUT / ds / sym / f"{ym}.jsonl.gz"
    complete = month_end < end - 2 * DAY
    if complete and path.exists():
        return ds, sym, ym, "skip", None
    try:
        rows = fetch_month(ds, inst, a, b)
        write_rows(path, rows)
        return ds, sym, ym, len(rows), None
    except Exception as e:  # 记下来，继续其他任务
        stats["errors"].append({"dataset": ds, "symbol": sym, "month": ym, "error": str(e)[:500]})
        return ds, sym, ym, "error", str(e)[:200]


def main() -> int:
    run = datetime.now(timezone.utc)
    end = now_ms() - 120_000
    instruments = get("instruments")
    if not isinstance(instruments, list):
        print(f"instruments 返回的不是数组: {str(instruments)[:300]}", file=sys.stderr)
        return 1
    for i in instruments:
        i.pop("logo", None)
    inst_dir = OUT / "instruments"
    inst_dir.mkdir(parents=True, exist_ok=True)
    with gzip.open(inst_dir / f"{run:%Y-%m-%d}.json.gz", "wt", encoding="utf-8") as f:
        json.dump(instruments, f, separators=(",", ":"), ensure_ascii=False)
    if SYMBOLS:
        instruments = [i for i in instruments if i.get("symbol") in SYMBOLS]

    start = int(datetime.fromisoformat(START).replace(tzinfo=timezone.utc).timestamp() * 1000)
    jobs = []
    for inst in instruments:
        live = inst.get("ui_live_time")
        s = start
        if isinstance(live, (int, float)) and live > s:
            s = int(live)
        for ds in DATASETS:
            for ym, a, b, month_end in month_ranges(s, end):
                jobs.append((ds, inst, ym, a, b, month_end, end))

    print(f"{len(instruments)} 个合约, {len(jobs)} 个 (数据集, 合约, 月) 任务")
    done = {"ok": 0, "skip": 0, "error": 0}
    with ThreadPoolExecutor(WORKERS) as pool:
        for ds, sym, ym, res, err in pool.map(job, jobs):
            if res == "skip":
                done["skip"] += 1
            elif res == "error":
                done["error"] += 1
                print(f"ERROR {ds} {sym} {ym}: {err}")
            else:
                done["ok"] += 1
                print(f"{ds} {sym} {ym}: {res} 行")

    summary = {
        "run_utc": run.isoformat(), "base": BASE, "start": START, "datasets": DATASETS,
        "kline_interval": KLINE_INTERVAL, "depth_interval": DEPTH_INTERVAL,
        "instruments": len(instruments), "jobs": len(jobs), **done,
        "requests": stats["requests"], "files_written": stats["files"], "rows_written": stats["rows"],
        "errors": stats["errors"][:500], "error_count": len(stats["errors"]),
    }
    runs = OUT / "_runs"
    runs.mkdir(parents=True, exist_ok=True)
    (runs / f"{run:%Y%m%dT%H%M%SZ}.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1))
    print(json.dumps({k: v for k, v in summary.items() if k != "errors"}, ensure_ascii=False))
    return 0 if done["ok"] or done["skip"] else 1


if __name__ == "__main__":
    sys.exit(main())
