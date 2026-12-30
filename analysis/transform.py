# ============================================================
# transform.py —— 流批一体的公共计算逻辑
# 实时任务 spark_streaming.py 与离线任务 offline_etl.py 都 import 本模块，
# 保证「同一套清洗 / 打标 / 聚合逻辑」在流与批两条链路上完全复用，
# 这正是任务书要求的 ForeachBatch 流批一体思想。
# ============================================================
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, StringType, StructField, StructType)

import utils.config as config

# Kafka JSON 的 9 个业务字段（与任务书字段一一对应）
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType()),      # 订单号
    StructField("product_code", StringType()),  # 商品编码
    StructField("product_name", StringType()),  # 商品名称
    StructField("category", StringType()),      # 品类（荔枝品种）
    StructField("city", StringType()),          # 所属地市
    StructField("order_time", StringType()),    # 下单时间
    StructField("amount", DoubleType()),        # 订单金额
    StructField("address", StringType()),       # 收货地址
    StructField("tag", StringType()),           # 数据标记 正常/异常
])

# ODS 表列顺序（含分区列 dt，insertInto 必须严格按此顺序）
ODS_COLUMNS = ["order_id", "product_code", "product_name", "category",
               "city", "order_time", "amount", "address", "tag", "dt"]
# DWD 表列顺序（含分区列 dt）
DWD_COLUMNS = ["order_id", "product_code", "product_name", "category",
               "city", "order_time", "amount", "address", "dt"]

_TAG_ABNORMAL = ("异常", "ERROR", "ABNORMAL", "error", "abnormal")


def parse_json(df):
    """Kafka value(二进制 JSON) -> 9 个业务字段。"""
    return (df.select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("d"))
              .select("d.*"))


def normalize(df):
    """字段规整 + 事件时间解析 + 分区列 dt / 小时列 hour。

    流（Kafka JSON）与批（Hive ODS 表）的入参字段名一致，因此同一个函数两边都能用。
    """
    amount = F.col("amount").cast("double")
    out = (df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("product_code")).alias("product_code"),
        F.trim(F.col("product_name")).alias("product_name"),
        F.trim(F.col("category")).alias("category"),
        F.trim(F.col("city")).alias("city"),
        F.trim(F.col("order_time")).alias("order_time"),
        amount.alias("amount"),
        F.trim(F.col("address")).alias("address"),
        F.trim(F.col("tag")).alias("tag"),
    )
        .withColumn("event_time", F.to_timestamp("order_time", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("dt", F.date_format("event_time", "yyyy-MM-dd"))
        .withColumn("hour", F.date_format("event_time", "HH")))
    # 时间非法的记录无法落分区，统一归到 1970-01-01 便于排查
    return out.withColumn("dt", F.coalesce(F.col("dt"), F.lit("1970-01-01")))


def duplicate_ids(df):
    """统计同一订单号出现多次的 order_id（订单号重复判定）。"""
    rows = (df.filter(F.col("order_id").isNotNull() & (F.col("order_id") != ""))
              .groupBy("order_id").count().filter(F.col("count") > 1)
              .select("order_id").limit(5000).collect())
    return {r["order_id"] for r in rows}


def classify(df, dup_ids=None):
    """按任务书异常口径打标：订单号缺失 / 重复、金额≤0、地址为空。

    返回新增 abnormal_reason 列（正常为 null），异常判定顺序与任务书一致。
    """
    dup_ids = set(dup_ids or [])
    cond_missing = F.col("order_id").isNull() | (F.col("order_id") == "")
    cond_dup = F.col("order_id").isin(list(dup_ids)) if dup_ids else F.lit(False)
    cond_amount = F.col("amount").isNull() | (F.col("amount") <= 0)
    cond_addr = F.col("address").isNull() | (F.col("address") == "")
    cond_time = F.col("event_time").isNull()
    cond_tag = F.upper(F.col("tag")).isin([t.upper() for t in _TAG_ABNORMAL])

    reason = (F.when(cond_missing, F.lit("订单号缺失"))
               .when(cond_dup, F.lit("订单号重复"))
               .when(cond_amount, F.lit("金额非正"))
               .when(cond_addr, F.lit("地址为空"))
               .when(cond_time, F.lit(config.EXTRA_RULE))
               .when(cond_tag, F.lit("源数据标记异常"))
               .otherwise(F.lit(None).cast("string")))
    return df.withColumn("abnormal_reason", reason)


def split_valid(labeled):
    """有效订单（DWD）与异常订单（告警）分流。"""
    valid = labeled.filter(F.col("abnormal_reason").isNull())
    abnormal = labeled.filter(F.col("abnormal_reason").isNotNull())
    return valid, abnormal


def agg_hour(valid):
    """DWS：按 日期 / 小时 / 品类 / 地市 聚合。"""
    return (valid.groupBy("dt", "hour", "category", "city")
                 .agg(F.count(F.lit(1)).alias("order_cnt"),
                      F.round(F.sum("amount"), 2).alias("total_amount")))


def build_ads(valid, abnormal):
    """ADS：日报表（品类 × 地市 × 日期），异常数单独从异常流统计。"""
    normal = (valid.groupBy("dt", "category", "city")
                   .agg(F.count(F.lit(1)).alias("day_order_cnt"),
                        F.round(F.sum("amount"), 2).alias("day_total_amount")))
    abn = (abnormal.groupBy("dt", "category", "city")
                    .agg(F.count(F.lit(1)).alias("abnormal_cnt")))
    return (normal.join(abn, ["dt", "category", "city"], "left_outer")
                  .select("dt", "category", "city",
                          F.col("day_order_cnt").cast("int").alias("day_order_cnt"),
                          F.col("day_total_amount").cast("decimal(14,2)").alias("day_total_amount"),
                          F.coalesce(F.col("abnormal_cnt"), F.lit(0)).cast("int").alias("abnormal_cnt")))


def is_empty(df):
    return len(df.take(1)) == 0
