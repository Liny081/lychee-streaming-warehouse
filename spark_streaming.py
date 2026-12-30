# ============================================================
# spark_streaming.py —— Structured Streaming 流批一体实时任务
#
# 链路：Kafka(guangxi-eshop-stream)
#      -> 解析 JSON -> Watermark(60s) 处理迟到乱序 -> 消息级去重
#      -> foreachBatch：
#           ① ODS 落 Hive（原始明细，按 dt 分区）
#           ② 异常打标，DWD 落 Hive（有效订单，ORC 分区）
#           ③ DWS 增量聚合写 MySQL（品类/地市/小时）
#           ④ 异常订单写 MySQL 告警表
#           ⑤ 刷新实时指标快照 realtime_order_index（成交额/订单量/客单价/异常数）
#
# 三大机制：Watermark 水印、Checkpoint 容错、ForeachBatch 流批逻辑复用
# 提交命令：
#   spark-submit --master local[*] --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 spark_streaming.py
# ============================================================
import argparse
import os

from pyspark.sql import SparkSession, functions as F

import utils.config as config
import utils.db as db
import analysis.transform as transform


def build_spark(app_name=None):
    """统一构建 SparkSession（开启 Hive 支持，保证能读写四层数仓）。"""
    spark = (SparkSession.builder
             .appName(app_name or config.APP_NAME)
             .config("spark.sql.warehouse.dir", config.WAREHOUSE_DIR)
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "Asia/Shanghai")
             .enableHiveSupport()
             .getOrCreate())
    # 动态分区覆盖写：只覆盖本次涉及的分区，历史分区保留
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("hive.exec.dynamic.partition", "true")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")
    return spark


def ensure_hive_tables(spark):
    """启动时自动执行 hive_ddl.sql（幂等，已存在则跳过）。"""
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql", "hive_ddl.sql")
    with open(path, encoding="utf-8") as f:
        sql_text = f.read()
    for stmt in sql_text.split(";"):
        body = "\n".join(line for line in stmt.splitlines()
                         if not line.strip().startswith("--")).strip()
        if body:
            spark.sql(body)
    print(f"[init] Hive 四层表已就绪：{config.HIVE_DB}"
          f"（{config.ODS_ORDER}/{config.DWD_ORDER}/{config.DWS_HOUR}/{config.ADS_DAILY}）")


def read_stream(spark, bootstrap, topic):
    """读取 Kafka 并完成 JSON 解析 + 水印 + 消息级去重。"""
    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", 2000)
           .option("kafka.session.timeout.ms", "30000")
           .option("kafka.request.timeout.ms", "40000")
           .option("kafka.heartbeat.interval.ms", "5000")
           .option("kafka.max.poll.records", "10")
           .load())
    parsed = transform.parse_json(raw)
    normalized = transform.normalize(parsed)
    # Watermark：允许 60 秒内的迟到/乱序数据，超期状态自动清理
    # dropDuplicates：按 (订单号, 下单时间, 金额) 做消息级去重，Kafka 重发不重复计数
    return (normalized
            .withWatermark("event_time", config.WATERMARK)
            .dropDuplicates(["order_id", "order_time", "amount"]))


def process_batch(batch_df, batch_id, spark=None):
    """foreachBatch 核心：一次微批同时完成 ODS/DWD 落仓 + MySQL 实时指标。"""
    spark = spark or batch_df.sparkSession
    if transform.is_empty(batch_df):
        return
    df = batch_df.persist()

    # 订单号重复：批内重复 + 与历史 DWD 中已存在的订单号比对（同号不同单）
    dup = transform.duplicate_ids(df)
    ids = [r["order_id"] for r in
           df.filter(F.col("order_id").isNotNull() & (F.col("order_id") != ""))
             .select("order_id").distinct().limit(5000).collect()]
    if ids:
        # 与 ODS 中已入仓的历史订单比对：同号不同单（跨微批重复）也要能识别，
        # 因此查 ODS（全量）而不是 DWD（只含有效订单）
        existed = (spark.table(config.hive_table(config.ODS_ORDER))
                   .filter(F.col("order_id").isin(ids))
                   .select("order_id").distinct().limit(5000).collect())
        dup |= {r["order_id"] for r in existed}

    labeled = transform.classify(df, dup).persist()
    valid, abnormal = transform.split_valid(labeled)

    # ① ODS：原始明细全量入仓（含异常）
    labeled.select(*transform.ODS_COLUMNS).write.mode("append") \
          .insertInto(config.hive_table(config.ODS_ORDER))
    # ② DWD：有效订单入仓
    valid.select(*transform.DWD_COLUMNS).write.mode("append") \
         .insertInto(config.hive_table(config.DWD_ORDER))

    # ③ DWS + ④ 告警 + ⑤ 实时指标快照 -> MySQL
    dws_rows = [(r["dt"], r["hour"], r["category"], r["city"],
                 int(r["order_cnt"]), float(r["total_amount"]))
                for r in transform.agg_hour(valid).collect()]
    alert_rows = [(r["order_id"], r["product_code"], r["product_name"], r["category"],
                   r["city"], float(r["amount"]) if r["amount"] is not None else None,
                   r["address"], r["abnormal_reason"], r["order_time"])
                  for r in abnormal.select(
                      "order_id", "product_code", "product_name", "category", "city",
                      "amount", "address", "abnormal_reason", "order_time").collect()]

    # 统计本微批有效订单：订单数、成交总金额
    batch_valid_agg = valid.agg(
        F.count(F.col("order_id")).alias("cnt"),
        F.sum(F.col("amount")).alias("sum_amt")
    ).collect()[0]

    cnt_val = batch_valid_agg["cnt"]
    sum_val = batch_valid_agg["sum_amt"]

    batch_add_order = int(cnt_val if cnt_val is not None else 0)
    batch_add_amount = float(sum_val if sum_val is not None else 0.0)
    batch_add_abnormal = int(abnormal.count())

    conn = db.get_conn()
    try:
        db.upsert_dws(conn, dws_rows)
        db.insert_alerts(conn, alert_rows)
        conn.commit()
        order_cnt, total_amount, abnormal_cnt, avg = db.refresh_realtime(
            conn,
            batch_add_order=batch_add_order,
            batch_add_amount=batch_add_amount,
            batch_add_abnormal=batch_add_abnormal
        )
        conn.commit()
    finally:
        conn.close()

    print(f"[batch {batch_id}] 本批 {df.count()} 条 | 有效 {valid.count()} 条 | "
          f"异常 {abnormal.count()} 条 | 累计订单 {order_cnt} | 累计成交 {total_amount:.2f} | "
          f"客单价 {avg:.2f} | 累计异常 {abnormal_cnt}")

    for frame in (df, labeled):
        frame.unpersist()


def main():
    parser = argparse.ArgumentParser(description="A组电商 Structured Streaming 实时任务")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=config.KAFKA_TOPIC)
    parser.add_argument("--checkpoint", default=config.CHECKPOINT_DIR)
    parser.add_argument("--trigger", default=config.TRIGGER_INTERVAL)
    parser.add_argument("--init-db", action="store_true", help="同时初始化 MySQL 表结构")
    parser.add_argument("--once", action="store_true", help="可用数据跑完一批即退出（测试用）")
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    ensure_hive_tables(spark)
    if args.init_db:
        db.execute_ddl_file(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                         "sql", "mysql_ddl.sql"))
        print("[init] MySQL 表结构已就绪")

    stream = read_stream(spark, args.bootstrap, args.topic)
    writer = (stream.writeStream
              .foreachBatch(lambda df, bid: process_batch(df, bid, spark))
              .option("checkpointLocation", args.checkpoint)
              .queryName("gx_eshop_stream"))
    if args.once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=args.trigger)

    query = writer.start()
    print(f"[stream] 已启动：topic={args.topic} 水印={config.WATERMARK} "
          f"checkpoint={args.checkpoint}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
