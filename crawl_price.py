"""
crawl_price.py —— 农产品行情采集（数据获取链路第 1 步）

目标站点：惠农网公开行情页 https://www.cnhnb.com/hangqing/cdlist-{product}-0-{cat}-0-0-{page}/
          product=0 抓全品类；product=2001302 抓「荔枝」品种页
抓取内容：行情日期、品种、产地、报价（元/斤）、来源链接
输出文件：data/crawl_price.csv

用法：
  python3 crawl_price.py                          # 抓前 3 页（默认）
  python3 crawl_price.py --pages 5 --delay 2      # 抓 5 页，每次间隔 2 秒
  python3 crawl_price.py --keyword 荔枝            # 只要品种名含「荔枝」的报价
  python3 crawl_price.py --cat 3                  # 指定品类（3 = 水果）
  python3 crawl_price.py --product 2001302 --pages 12   # 抓荔枝品种页 12 页（本项目主用）
  python3 crawl_price.py --offline data/sample_hangqing.html   # 离线解析本地快照
  python3 crawl_price.py --pages 1 --force        # 忽略 robots 提示（仅自测用）

依赖：requests、beautifulsoup4、lxml
"""

import argparse
import csv
import os
import re
import sys
import time
import urllib.robotparser
from datetime import datetime

import requests
from bs4 import BeautifulSoup

BASE = "https://www.cnhnb.com"
LIST_URL = BASE + "/hangqing/cdlist-{product}-0-{cat}-0-0-{page}/"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")
HEADERS = {"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"}
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")
OUT_CSV = os.path.join(DATA, "crawl_price.csv")

FIELDS = ["crawl_time", "quote_date", "category", "product", "origin",
          "price_yuan_per_jin", "price_text", "source_url"]


# ---------------------------------------------------------------- 网络层
_ROBOTS = {}


def robots_allowed(url, force=False):
    """读 robots.txt 判断是否允许抓取该路径（同一进程只读一次）。"""
    if "rp" in _ROBOTS:
        return _ROBOTS["rp"].can_fetch(UA, url) or bool(force)
    try:
        rp = urllib.robotparser.RobotFileParser()
        rp.set_url(BASE + "/robots.txt")
        rp.read()
        ok = rp.can_fetch(UA, url)
        _ROBOTS["rp"] = rp
    except Exception as exc:            # robots 拿不到时不阻断，但提示
        print(f"[warn] robots.txt 读取失败（{exc}），按允许处理")
        return True
    if not ok:
        print(f"[warn] robots.txt 不允许抓取：{url}")
        return bool(force)
    return True


def fetch(url, retry=3, timeout=15, delay=1.5):
    """带重试与限速的单页抓取，返回 HTML 文本。"""
    last = None
    for i in range(1, retry + 1):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=timeout)
            resp.encoding = resp.apparent_encoding or "utf-8"
            if resp.status_code == 200 and len(resp.text) > 5000:
                return resp.text
            last = f"HTTP {resp.status_code} / len={len(resp.text)}"
        except Exception as exc:
            last = f"{type(exc).__name__}: {exc}"
        print(f"[retry {i}/{retry}] {url} -> {last}")
        time.sleep(delay * i)
    print(f"[fail] {url} -> {last}")
    return None


# ---------------------------------------------------------------- 解析层
def parse(html, source_url, cat_label=""):
    """从列表页 HTML 中解析报价条目（与网络请求完全解耦）。"""
    soup = BeautifulSoup(html, "lxml")
    rows = []
    for li in soup.select("li.market-list-item"):
        spans = {s.get("class")[0]: s.get_text(strip=True)
                 for s in li.select("span") if s.get("class")}
        product = spans.get("product", "")
        price_text = spans.get("price", "")
        if not product or not price_text:
            continue
        m = re.search(r"([\d.]+)", price_text)
        if not m:
            continue
        a = li.find("a", href=True)
        rows.append({
            "quote_date": spans.get("time", ""),
            "category": cat_label,
            "product": product,
            "origin": spans.get("place", ""),
            "price_yuan_per_jin": m.group(1),
            "price_text": price_text,
            "source_url": (BASE + a["href"]) if a and a["href"].startswith("/") else source_url,
        })
    return rows


def keep(row, keyword):
    if not keyword:
        return True
    return keyword in row["product"] or keyword in row["origin"]


# ---------------------------------------------------------------- 主流程
def main():
    ap = argparse.ArgumentParser(description="农产品行情采集（惠农网公开行情页）")
    ap.add_argument("--pages", type=int, default=3, help="抓取页数，默认 3")
    ap.add_argument("--start", type=int, default=1, help="起始页码，默认 1")
    ap.add_argument("--cat", type=str, default="0", help="品类 id，0=全部，3=水果")
    ap.add_argument("--product", type=str, default="0",
                    help="品种 id，0=全品类；2001302=荔枝（本项目用）")
    ap.add_argument("--keyword", type=str, default="", help="只保留品种/产地含该关键词的行，如 荔枝")
    ap.add_argument("--delay", type=float, default=1.5, help="每次请求间隔秒数，默认 1.5")
    ap.add_argument("--retry", type=int, default=3, help="单页重试次数，默认 3")
    ap.add_argument("--timeout", type=int, default=15, help="请求超时秒数，默认 15")
    ap.add_argument("--offline", type=str, default="", help="离线模式：解析本地 HTML 快照")
    ap.add_argument("--out", type=str, default=OUT_CSV, help="输出 CSV 路径")
    ap.add_argument("--force", action="store_true", help="忽略 robots.txt 提示")
    args = ap.parse_args()

    os.makedirs(DATA, exist_ok=True)
    crawl_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    all_rows, seen = [], set()

    if args.offline:
        path = args.offline if os.path.isabs(args.offline) else os.path.join(HERE, args.offline)
        if not os.path.exists(path):
            sys.exit(f"[error] 找不到离线快照：{path}")
        with open(path, encoding="utf-8", errors="ignore") as f:
            html = f.read()
        rows = parse(html, "file://" + os.path.abspath(path), f"offline(cat={args.cat})")
        print(f"[offline] 解析 {path} -> {len(rows)} 条")
        all_rows.extend(rows)
    else:
        for page in range(args.start, args.start + args.pages):
            url = LIST_URL.format(product=args.product, cat=args.cat, page=page)
            if not robots_allowed(url, args.force):
                continue
            html = fetch(url, args.retry, args.timeout, args.delay)
            if not html:
                continue
            rows = parse(html, url, "荔枝" if args.product == "2001302" else f"cat={args.cat}")
            print(f"[page {page}] {url} -> {len(rows)} 条")
            all_rows.extend(rows)
            time.sleep(args.delay)

    out = []
    for r in all_rows:
        if not keep(r, args.keyword):
            continue
        key = (r["quote_date"], r["product"], r["origin"], r["price_yuan_per_jin"])
        if key in seen:
            continue
        seen.add(key)
        r["crawl_time"] = crawl_time
        out.append(r)

    with open(args.out, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(out)

    print("-" * 60)
    print(f"抓取完成：{len(all_rows)} 条原始 → 去重后 {len(out)} 条"
          f"{'（关键词：' + args.keyword + '）' if args.keyword else ''}")
    if out:
        dates = sorted({r["quote_date"] for r in out if r["quote_date"]})
        prods = {r["product"] for r in out}
        print(f"行情日期范围：{dates[0]} ~ {dates[-1]}" if dates else "")
        print(f"涉及品种：{len(prods)} 个 -> {', '.join(sorted(prods)[:10])}"
              f"{' …' if len(prods) > 10 else ''}")
    else:
        print("提示：当前页面没有匹配的报价。荔枝主产季为 5—7 月，非产季可先用 "
              "--offline data/sample_hangqing.html 验证解析逻辑，或去掉 --keyword 看全品类行情。")
    print(f"输出文件：{args.out}")


if __name__ == "__main__":
    main()
