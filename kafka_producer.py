# ============================================================
# kafka_producer.py —— Kafka 订单生产者
#
# 作用：把 15000 条广西荔枝订单数据集逐条转成 JSON，发送到 Kafka
#       topic：guangxi-eshop-stream
# 两种时间模式：
#   1) 默认（实时模式）：order_time 取“发送时刻”，并按比例注入
#      迟到乱序（--late-ratio）与超水位迟到（--beyond-ratio），
#      用于现场演示 Watermark 对乱序数据的处理与丢弃。
#   2) --keep-time：保留数据集里的历史下单时间，配合 offline_etl.py
#      做历史数据批量重跑（流批一体中的“批”）。
#
# 用法：
#   $env:PYTHONPATH="."
#   python producer/kafka_producer.py --rate 5 --limit 500
#   python kafka_producer.py --rate 5                 # 实时模拟，5 条/秒
#   python kafka_producer.py --rate 200 --loop        # 高速压测并循环
#   python kafka_producer.py --keep-time --limit 0    # 历史时间回放
#   python kafka_producer.py --dry-run --limit 5      # 只打印不发送
# ============================================================
import argparse
import csv
import json
import random
import sys
import time
from datetime import datetime, timedelta

import utils.config as config


# 中文表头 -> Kafka JSON 字段名
ALIASES = {
    "订单号": "order_id",
    "商品编码": "product_code",
    "商品名称": "product_name",
    "品类": "category",
    "所属地市": "city",
    "下单时间": "order_time",
    "订单金额": "amount",
    "收货地址": "address",
    "订单标记": "tag",
    "数据标记": "tag",
}


def load_orders(path):
    rows = []
    with open(path, encoding="utf-8-sig", newline="") as f:
        for raw in csv.DictReader(f):
            item = {}
            for k, v in raw.items():
                key = ALIASES.get((k or "").strip())
                if key:
                    item[key] = (v or "").strip()
            item["amount"] = float(item["amount"]) if item.get("amount") else 0.0
            item["order_id"] = item.get("order_id") or None   # 订单号缺失保持 null
            rows.append(item)
    return rows


def build_message(order, args, rng):
    """组装一条 Kafka 消息；实时模式下重写下单时间。"""
    msg = dict(order)
    if args.keep_time:
        return msg

    now = datetime.now()
    if rng.random() < args.beyond_ratio:
        # 超过水印阈值的迟到数据（Watermark 会将其丢弃，用于演示）
        ts = now - timedelta(seconds=rng.uniform(90, 180))
    elif rng.random() < args.late_ratio:
        # 水印内的乱序/迟到数据（Watermark 允许保留）
        ts = now - timedelta(seconds=rng.uniform(1, 50))
    else:
        ts = now
    msg["order_time"] = ts.strftime("%Y-%m-%d %H:%M:%S")
    return msg


def main():
    parser = argparse.ArgumentParser(description="广西荔枝订单 Kafka 生产者")
    parser.add_argument("--file", default=config.DATA_FILE, help="订单 CSV 数据集")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP, help="Kafka 地址")
    parser.add_argument("--topic", default=config.KAFKA_TOPIC, help="Topic 名称")
    parser.add_argument("--rate", type=float, default=5.0, help="发送速率（条/秒）")
    parser.add_argument("--limit", type=int, default=0, help="最多发送条数，0 表示不限")
    parser.add_argument("--loop", action="store_true", help="发完一轮后循环重发")
    parser.add_argument("--keep-time", action="store_true", help="保留历史下单时间")
    parser.add_argument("--late-ratio", type=float, default=0.05, help="水印内迟到比例")
    parser.add_argument("--beyond-ratio", type=float, default=0.01, help="超水印迟到比例")
    parser.add_argument("--dry-run", action="store_true", help="只打印，不连 Kafka")
    args = parser.parse_args()

    orders = load_orders(args.file)
    if not orders:
        sys.exit(f"数据集为空：{args.file}")
    print(f"[producer] 载入订单 {len(orders)} 条，topic={args.topic}，"
          f"模式={'历史时间回放' if args.keep_time else '实时模拟'}")

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap.split(","),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks=1, linger_ms=50,
        )
        print(f"[producer] 已连接 Kafka：{args.bootstrap}")

    rng = random.Random(2026)
    interval = 1.0 / args.rate if args.rate > 0 else 0
    sent = 0
    started = time.time()
    try:
        while True:
            for order in orders:
                msg = build_message(order, args, rng)
                if producer:
                    producer.send(args.topic, value=msg)
                if sent < 5 or sent % 200 == 0:
                    print(f"[{sent + 1}] {json.dumps(msg, ensure_ascii=False)}")
                sent += 1
                if args.limit and sent >= args.limit:
                    raise KeyboardInterrupt
                if interval:
                    time.sleep(interval)
            if not args.loop:
                break
            print(f"[producer] 一轮发送完成，共 {sent} 条，循环重发…")
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush()
            producer.close()
        cost = time.time() - started
        print(f"[producer] 结束：发送 {sent} 条，耗时 {cost:.1f}s，"
              f"平均 {sent / cost if cost else 0:.1f} 条/秒")


if __name__ == "__main__":
    main()
