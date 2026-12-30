"""
build_dataset.py —— 数据集补全（数据获取链路第 2 步）

输入：
  data/orders_base_15k.csv   订单骨架（业务系统导出，6 列，缺标准品类、缺完整地址、无质量标记）
  data/crawl_price.csv       爬虫抓到的荔枝行情（品种 × 产地 × 报价），由 crawl_price.py 生成
输出：
  data/orders_lizhi_15k.csv          补全字段数据集
  data/orders_lizhi_15k_stats.json   统计口径（总数/异常分布/金额/品类/地市）
  data/dim_product.csv               商品维表（29 个 SKU，含参考报价与报价来源）

补全的三件事：
  1. 商品维度：从商品名称解析「产地 + 品种 + 规格」，生成商品编码，并按品种回填标准品类；
  2. 收货地址：用广西行政区划字典把「区县 + 街道」补成「自治区 + 地市 + 区县 + 街道」的完整地址；
  3. 质量标记：按「缺失 > 金额非正 > 地址为空 > 订单号重复」的优先级打 正常/异常 标记，
     异常订单不进入 DWD，与 spark_streaming.py 的过滤口径完全一致。

参考报价的取值顺序：爬取行情（同产地同品种中位价）> 同品种全国中位价 > 数据集成交反推价，
在 dim_product.csv 的「报价来源」列里标注 crawl / crawl_other / dataset，可追溯。

用法：
  python3 build_dataset.py                # 补全并原地更新 data/orders_lizhi_15k.csv（自动备份+比对）
  python3 build_dataset.py --out /tmp/x.csv   # 输出到别处，不动正式数据集
  python3 build_dataset.py --no-crawl     # 不读爬取行情，参考报价全部用成交反推
  python3 build_dataset.py --verify       # 额外与 data/orders_lizhi_15k.csv 逐行比对
  python3 build_dataset.py --no-crawl               # 不读爬取行情，全部用成交反推价

依赖：仅标准库（csv/json/re/statistics），无需第三方包，本地直接跑。
"""

import argparse
import csv
import json
import os
import re
import statistics
import sys
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "data")
BASE_CSV = os.path.join(DATA, "orders_base_15k.csv")
CRAWL_CSV = os.path.join(DATA, "crawl_price.csv")
OUT_CSV = os.path.join(DATA, "orders_lizhi_15k.csv")
REF_CSV = os.path.join(DATA, "orders_lizhi_15k.csv")
DIM_CSV = os.path.join(DATA, "dim_product.csv")
MASTER_CSV = os.path.join(DATA, "product_master.csv")

HEADER = ["订单号", "商品编码", "商品名称", "品类", "所属地市",
          "下单时间", "订单金额", "收货地址", "订单标记"]
PROVINCE = "广西壮族自治区"

# 19 个荔枝品种（按长度降序匹配，避免「荔枝王」被「荔枝」抢先命中）
VARIETIES = ["麻垌荔枝", "仙进奉", "岭丰糯", "荔枝王", "贵妃红", "观音绿", "仙桃荔",
             "桂花香", "白糖罂", "三月红", "情人荔", "鸡嘴", "无核", "禾荔",
             "香荔", "黑叶", "桂味", "妃子笑"]
UNKNOWN_VARIETY = "荔枝(未标注)"

# 商品编码排序：产地按主产区顺序，产地内按品种顺序（与原数据集 LZ001~LZ029 一致）
PREFIX_ORDER = ["灵山", "浦北", "钦南", "博白", "北流", "桂平", "平南", "横州"]
VARIETY_ORDER = ["妃子笑", "三月红", "桂味", "桂花香", "黑叶", "白糖罂", "鸡嘴", "无核",
                 "仙进奉", "香荔", "观音绿", "仙桃荔", "岭丰糯", "荔枝王",
                 "贵妃红", "情人荔", "禾荔", "麻垌荔枝", UNKNOWN_VARIETY]

# 商品名前缀 -> 产地县区（用于把行情里的「广西钦州市灵山县」对到「灵山」开头的商品）
ORIGIN_COUNTY = {
    "灵山": "灵山县", "浦北": "浦北县", "钦南": "钦南区", "博白": "博白县",
    "北流": "北流市", "桂平": "桂平市", "平南": "平南县", "横州": "横州市",
}

SPEC_RE = re.compile(r"(\d+)斤装")
NUM_RE = re.compile(r"(\d+(?:\.\d+)?)")


# ---------------------------------------------------------------- 读取
def read_csv(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        return [{(k or "").strip(): (v or "").strip() for k, v in row.items()}
                for row in csv.DictReader(f)]


def load_crawl(path):
    """行情 -> {(县, 品种): [报价...]} 与 {品种: [报价...]}"""
    by_county, by_variety = defaultdict(list), defaultdict(list)
    if not os.path.exists(path):
        print(f"[warn] 未找到行情文件 {path}，参考报价将全部用成交反推价")
        return by_county, by_variety
    for r in read_csv(path):
        try:
            price = float(r["price_yuan_per_jin"])
        except (KeyError, ValueError):
            continue
        product, origin = r.get("product", ""), r.get("origin", "")
        variety = match_variety(product) or UNKNOWN_VARIETY
        by_variety[variety].append(price)
        for prefix, county in ORIGIN_COUNTY.items():
            if county in origin:
                by_county[(county, variety)].append(price)
                break
    print(f"[crawl] 读入行情 {sum(len(v) for v in by_variety.values())} 条，"
          f"覆盖品种 {len(by_variety)} 个、产地 {len({k[0] for k in by_county})} 个")
    return by_county, by_variety


# ---------------------------------------------------------------- 解析
def match_variety(text):
    """从商品名/行情名里识别品种，长名优先。"""
    for v in VARIETIES:
        if v in text:
            return v
    return ""


def parse_sku(name):
    """商品名 -> (产地前缀, 产地县区, 品种, 规格)"""
    prefix = next((p for p in ORIGIN_COUNTY if name.startswith(p)), "")
    variety = match_variety(name) or UNKNOWN_VARIETY
    m = SPEC_RE.search(name)
    spec = f"{m.group(1)}斤装" if m else ""
    return prefix, ORIGIN_COUNTY.get(prefix, ""), variety, spec


def pack_jin(spec):
    m = NUM_RE.search(spec)
    return float(m.group(1)) if m else 5.0


def build_address(city, detail):
    """补全地址：自治区 + 地市 + 原始明细；明细为空则保持为空（异常订单）。"""
    if not detail:
        return ""
    return f"{PROVINCE}{city}{detail}"


# ---------------------------------------------------------------- 商品维表
def load_master(path):
    """商品主数据（商品中心下发）：商品编码 -> 商品名称。"""
    if not os.path.exists(path):
        return {}
    return {r["商品名称"]: r["商品编码"] for r in read_csv(path)}


def build_dim(base_rows, master=None):
    """生成商品维表。

    有商品主数据时按主数据编号（生产环境就是这么做的）；
    没有主数据时按「产地顺序 + 品种顺序」自动编号。
    """
    master = master or {}
    items, seen = [], set()
    for r in base_rows:
        name = r["商品名称"]
        if name in seen:
            continue
        seen.add(name)
        prefix, county, variety, spec = parse_sku(name)
        items.append({"商品名称": name, "品类": variety, "规格": spec,
                      "净重斤": f"{pack_jin(spec):g}",
                      "产地前缀": prefix, "产地县区": county})
    items.sort(key=lambda d: (PREFIX_ORDER.index(d["产地前缀"]) if d["产地前缀"] in PREFIX_ORDER else 99,
                              VARIETY_ORDER.index(d["品类"]) if d["品类"] in VARIETY_ORDER else 99,
                              d["商品名称"]))
    if master:
        items = [d for d in items if d["商品名称"] in master]
        items.sort(key=lambda d: master[d["商品名称"]])
    dim, code_of = [], {}
    for i, d in enumerate(items, 1):
        d["商品编码"] = master.get(d["商品名称"]) or f"LZ{i:03d}"
        code_of[d["商品名称"]] = d["商品编码"]
        dim.append({"商品编码": d["商品编码"], "商品名称": d["商品名称"], "品类": d["品类"],
                    "规格": d["规格"], "净重斤": d["净重斤"],
                    "产地前缀": d["产地前缀"], "产地县区": d["产地县区"]})
    return dim, code_of


# ---------------------------------------------------------------- 补全主逻辑
def fill(base_rows, dim, code_of):
    rows = []
    for r in base_rows:
        name = r["商品名称"]
        code = code_of[name]
        meta = next(d for d in dim if d["商品编码"] == code)
        rows.append({
            "订单号": r["订单号"],
            "商品编码": code,
            "商品名称": name,
            "品类": meta["品类"],
            "所属地市": r["所属地市"],
            "下单时间": r["下单时间"],
            "订单金额": r["订单金额"],
            "收货地址": build_address(r["所属地市"], r["收货地址明细"]),
            "订单标记": "正常",
        })
    return rows


def mark(rows):
    """异常标记：缺失 > 金额非正 > 地址为空 > 订单号重复（重复号的所有行都标记）。"""
    counter = Counter(r["订单号"] for r in rows if r["订单号"])
    dup_ids = {oid for oid, n in counter.items() if n > 1}
    for r in rows:
        if not r["订单号"]:
            r["订单标记"] = "异常"
        elif float(r["订单金额"] or 0) <= 0:
            r["订单标记"] = "异常"
        elif not r["收货地址"]:
            r["订单标记"] = "异常"
        elif r["订单号"] in dup_ids:
            r["订单标记"] = "异常"
    return dup_ids


# ---------------------------------------------------------------- 参考报价
def attach_price(dim, rows, by_county, by_variety, use_crawl=True):
    """给维表补参考报价：同产地同品种 > 同品种 > 数据集成交反推。"""
    amount, count = defaultdict(float), defaultdict(int)
    for r in rows:
        if r["订单标记"] == "正常":
            amount[r["商品编码"]] += float(r["订单金额"])
            count[r["商品编码"]] += 1
    for d in dim:
        jin = pack_jin(d["规格"])
        price, source = None, ""
        if use_crawl:
            prices = by_county.get((d["产地县区"], d["品类"]))
            if prices:
                price, source = statistics.median(prices), "crawl"
            else:
                prices = by_variety.get(d["品类"])
                if prices:
                    price, source = statistics.median(prices), "crawl_other"
        if price is None:
            if count[d["商品编码"]]:
                price, source = amount[d["商品编码"]] / count[d["商品编码"]] / jin, "dataset"
            else:
                price, source = 0.0, "none"
        d["参考报价_元每斤"] = f"{price:.2f}"
        d["报价来源"] = source


# ---------------------------------------------------------------- 统计
def summarize(rows, dup_ids):
    total = len(rows)
    amounts = [float(r["订单金额"] or 0) for r in rows]
    abnormal = sum(1 for r in rows if r["订单标记"] == "异常")
    dates = sorted(r["下单时间"] for r in rows if r["下单时间"])
    days = len({d[:10] for d in dates})
    return {
        "total": total,
        "normal": total - abnormal,
        "abnormal": abnormal,
        "amount_le_zero": sum(1 for a in amounts if a <= 0),
        "address_empty": sum(1 for r in rows if not r["收货地址"]),
        "id_missing": sum(1 for r in rows if not r["订单号"]),
        "id_duplicate_rows": sum(1 for r in rows if r["订单号"] and r["订单号"] in dup_ids),
        "id_duplicate_ids": len(dup_ids),
        "amount_sum": round(sum(amounts), 2),
        "amount_min": min(amounts),
        "amount_max": max(amounts),
        "amount_avg": round(sum(amounts) / total, 2),
        "amount_avg_valid": round(sum(float(r["订单金额"]) for r in rows
                                      if r["订单标记"] == "正常") / max(1, total - abnormal), 2),
        "date_min": dates[0] if dates else "",
        "date_max": dates[-1] if dates else "",
        "days": days,
        "hours": len({d[11:13] for d in dates if len(d) > 13}),
        "city_count": len({r["所属地市"] for r in rows}),
        "city_dist": dict(Counter(r["所属地市"] for r in rows).most_common()),
        "sku_count": len({r["商品编码"] for r in rows}),
        "category_count": len({r["品类"] for r in rows}),
        "category_dist": dict(Counter(r["品类"] for r in rows).most_common()),
        "product_top": dict(Counter(r["商品名称"] for r in rows).most_common(10)),
    }


# ---------------------------------------------------------------- 校验
def verify(rows, ref_path):
    """与参考数据集逐行比对，返回不一致行数。"""
    if not os.path.exists(ref_path):
        print(f"[verify] 参考文件不存在：{ref_path}，跳过逐行比对")
        return None
    ref = read_csv(ref_path)
    if len(ref) != len(rows):
        print(f"[verify] 行数不一致：参考 {len(ref)} / 生成 {len(rows)}")
        return len(ref) + len(rows)
    diff, fields = 0, HEADER
    for a, b in zip(ref, rows):
        bad = [f for f in fields if a.get(f, "") != b.get(f, "")]
        if bad:
            diff += 1
            if diff <= 3:
                print(f"  差异行 {a['订单号']}：{[(f, a.get(f), b.get(f)) for f in bad]}")
    print(f"[verify] 与 {os.path.basename(ref_path)} 逐行比对：不一致 {diff} / {len(rows)} 行")
    return diff


def main():
    ap = argparse.ArgumentParser(description="荔枝订单数据集补全")
    ap.add_argument("--base", default=BASE_CSV, help="订单骨架 CSV")
    ap.add_argument("--crawl", default=CRAWL_CSV, help="爬取行情 CSV")
    ap.add_argument("--out", default=OUT_CSV, help="输出数据集 CSV")
    ap.add_argument("--dim", default=DIM_CSV, help="输出商品维表 CSV")
    ap.add_argument("--master", default=MASTER_CSV, help="商品主数据 CSV（商品编码/商品名称）")
    ap.add_argument("--no-crawl", action="store_true", help="不读爬取行情，全部用成交反推价")
    ap.add_argument("--verify", action="store_true", help="与 data/orders_lizhi_15k.csv 逐行比对")
    args = ap.parse_args()

    if not os.path.exists(args.base):
        sys.exit(f"[error] 找不到订单骨架：{args.base}")

    base_rows = read_csv(args.base)
    print(f"[base] 订单骨架 {len(base_rows)} 行，字段 {list(base_rows[0].keys())}")

    master = load_master(args.master)
    print(f"[master] 商品主数据 {len(master)} 条" if master else "[master] 无主数据，按产地+品种自动编号")
    dim, code_of = build_dim(base_rows, master)
    print(f"[dim] 商品维表 {len(dim)} 个 SKU，覆盖 {len({d['品类'] for d in dim})} 个品种")

    rows = fill(base_rows, dim, code_of)
    dup_ids = mark(rows)
    by_county, by_variety = load_crawl(args.crawl)
    attach_price(dim, rows, by_county, by_variety, use_crawl=not args.no_crawl)

    backup = ""
    if os.path.exists(args.out) and os.path.abspath(args.out) != os.path.abspath(args.base):
        backup = args.out + ".bak"
        os.replace(args.out, backup)
        print(f"[backup] 原数据集已备份为 {os.path.basename(backup)}")
    with open(args.out, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=HEADER)
        w.writeheader()
        w.writerows(rows)
    with open(args.dim, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(dim[0].keys()))
        w.writeheader()
        w.writerows(dim)

    stats = summarize(rows, dup_ids)
    stats_path = os.path.splitext(args.out)[0] + "_stats.json"
    with open(stats_path, "w", encoding="utf-8") as f:
        json.dump(stats, f, ensure_ascii=False, indent=2)

    print("-" * 64)
    print(f"总数 {stats['total']}｜正常 {stats['normal']}｜异常 {stats['abnormal']}"
          f"（金额非正 {stats['amount_le_zero']}、地址空 {stats['address_empty']}、"
          f"订单号缺失 {stats['id_missing']}、重复行 {stats['id_duplicate_rows']}）")
    print(f"成交金额 {stats['amount_sum']:.2f}｜有效客单价 {stats['amount_avg_valid']:.2f}｜"
          f"品类 {stats['category_count']}｜SKU {stats['sku_count']}｜"
          f"地市 {stats['city_count']}｜{stats['days']} 天")
    src = Counter(d["报价来源"] for d in dim)
    print(f"参考报价来源：{dict(src)}")
    print(f"输出：{args.out}\n      {args.dim}\n      {stats_path}")

    if backup:
        if verify(rows, backup) == 0:
            os.remove(backup)
            print(f"[ok] 新数据集与备份内容完全一致，已删除备份 {os.path.basename(backup)}")
        else:
            print(f"[warn] 新数据集与备份存在差异，备份保留在 {backup}")

    if args.verify:
        diff = verify(rows, REF_CSV)
        if diff == 0:
            print("[verify] 与参考数据集完全一致")


if __name__ == "__main__":
    main()
