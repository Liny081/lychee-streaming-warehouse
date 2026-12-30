# ============================================================
# load_ods.py —— 把历史订单 CSV 批量灌入 Hive ODS 层
# 用法：
#   spark-submit --master local[*] load_ods.py --file data/orders_lizhi_15k.csv
#   spark-submit --master local[*] load_ods.py --mode append   # 追加
# ============================================================
import argparse
import os

from pyspark.sql import functions as F

import utils.config as config
import analysis.transform as transform
from spark_streaming import build_spark, ensure_hive_tables

# CSV 中文表头（按任务书顺序）-> ODS 字段
CSV_COLUMNS = ["订单号", "商品编码", "商品名称", "品类", "所属地市",
               "下单时间", "订单金额", "收货地址", "订单标记"]
TARGET = ["order_id", "product_code", "product_name", "category",
          "city", "order_time", "amount", "address", "tag"]


def main():
    parser = argparse.ArgumentParser(description="历史订单 CSV -> Hive ODS")
    parser.add_argument("--file", default=config.DATA_FILE)
    parser.add_argument("--mode", default="overwrite", choices=["overwrite", "append"])
    args = parser.parse_args()

    spark = build_spark("GxEshopLoadODS")
    spark.sparkContext.setLogLevel("WARN")
    ensure_hive_tables(spark)

    df = (spark.read.option("header", True).option("encoding", "UTF-8")
          .csv(args.file))
    # 去掉表头可能带的 BOM，按位置改名，避免中文列名匹配问题
    cols = [c.replace("\ufeff", "").strip() for c in df.columns]
    if len(cols) != len(CSV_COLUMNS):
        raise SystemExit(f"列数不匹配：期望 {len(CSV_COLUMNS)} 列，实际 {len(cols)} 列 -> {cols}")
    for src, dst in zip(cols, TARGET):
        df = df.withColumnRenamed(src, dst)

    ods = transform.normalize(df.select(*TARGET))
    out = ods.select(*transform.ODS_COLUMNS).cache()
    table = config.hive_table(config.ODS_ORDER)
    cols = ", ".join(transform.ODS_COLUMNS)
    if args.mode == "overwrite":
        # insertInto 会忽略 mode，覆盖写必须用显式 INSERT OVERWRITE
        out.createOrReplaceTempView("v_ods")
        spark.sql(f"INSERT OVERWRITE TABLE {table} PARTITION (dt) SELECT {cols} FROM v_ods")
    else:
        out.write.mode("append").insertInto(table)
    print(f"[ODS] {args.file} -> {table}，写入 {out.count()} 条（mode={args.mode}）")
    spark.stop()


if __name__ == "__main__":
    main()
