# ============================================================
# offline_etl.py —— SparkSQL 离线数仓 ETL（ODS -> DWD -> DWS -> ADS）
#
# 与实时任务共用 transform.py 的同一套清洗 / 打标 / 聚合逻辑，
# 实现“批重跑历史 + 流处理实时”的流批一体（ForeachBatch 逻辑复用）。
#
# 执行：
#   spark-submit --master local[*] offline_etl.py
#   spark-submit --master local[*] offline_etl.py --dry-run   # 只算不写 MySQL
# ============================================================
import argparse
import os

from pyspark.sql import functions as F

import utils.config as config
import utils.db as db
import analysis.transform as transform
from spark_streaming import build_spark, ensure_hive_tables


def main():
    parser = argparse.ArgumentParser(description="A组电商离线数仓 ETL")
    parser.add_argument("--dry-run", action="store_true", help="不写 MySQL")
    parser.add_argument("--report", default=None, help="离线分析报告输出路径（.md）")
    args = parser.parse_args()

    spark = build_spark("GxEshopOfflineETL")
    spark.sparkContext.setLogLevel("WARN")
    ensure_hive_tables(spark)

    # ---------- ODS -> DWD ----------
    ods = spark.table(config.hive_table(config.ODS_ORDER))
    ods_cnt = ods.count()
    normalized = transform.normalize(ods).cache()
    labeled = transform.classify(normalized, transform.duplicate_ids(normalized)).cache()
    valid, abnormal = transform.split_valid(labeled)

    # 注意：DataFrameWriter.insertInto 会忽略 mode，重跑会不断追加，
    # 离线重算必须用显式 INSERT OVERWRITE，保证幂等（重跑多少次结果一致）
    valid.createOrReplaceTempView("v_dwd")
    dwd_cols = ", ".join(transform.DWD_COLUMNS)
    spark.sql(f"INSERT OVERWRITE TABLE {config.hive_table(config.DWD_ORDER)} PARTITION (dt) "
              f"SELECT {dwd_cols} FROM v_dwd")
    print(f"[DWD] ODS {ods_cnt} 条 -> 有效 {valid.count()} 条，异常 {abnormal.count()} 条")

    # ---------- DWD -> DWS / ADS ----------
    dws = transform.agg_hour(valid).cache()
    ads = transform.build_ads(valid, abnormal).cache()
    dws.createOrReplaceTempView("v_dws")
    ads.createOrReplaceTempView("v_ads")
    spark.sql(f"INSERT OVERWRITE TABLE {config.hive_table(config.DWS_HOUR)} "
              "SELECT dt, hour, category, city, order_cnt, total_amount FROM v_dws")
    spark.sql(f"INSERT OVERWRITE TABLE {config.hive_table(config.ADS_DAILY)} "
              "SELECT dt, category, city, day_order_cnt, day_total_amount, abnormal_cnt FROM v_ads")
    print(f"[DWS] {dws.count()} 行（日期×小时×品类×地市）")
    print(f"[ADS] {ads.count()} 行（日期×品类×地市）")

    # ---------- 指标汇总（控制台 + 离线分析报告） ----------
    total = valid.agg(F.count(F.lit(1)).alias("cnt"),
                      F.round(F.sum("amount"), 2).alias("amt")).collect()[0]
    avg = round(float(total["amt"] or 0) / total["cnt"], 2) if total["cnt"] else 0.0
    top_cat = (dws.groupBy("category").agg(F.sum("order_cnt").alias("cnt"))
                  .orderBy(F.desc("cnt")).limit(10).collect())
    top_city = (dws.groupBy("city").agg(F.sum("order_cnt").alias("cnt"),
                                        F.round(F.sum("total_amount"), 2).alias("amt"))
                   .orderBy(F.desc("cnt")).collect())
    reasons = (abnormal.groupBy("abnormal_reason").agg(F.count(F.lit(1)).alias("cnt"))
                       .orderBy(F.desc("cnt")).collect())
    trend = (ads.groupBy("dt").agg(F.sum("day_order_cnt").alias("cnt"),
                                   F.round(F.sum("day_total_amount"), 2).alias("amt"),
                                   F.sum("abnormal_cnt").alias("abn"))
                .orderBy("dt").collect())

    print(f"[指标] 有效订单 {total['cnt']} 笔，成交金额 {total['amt']} 元，客单价 {avg} 元")
    print("[指标] 品类销量 Top10：" + "，".join(f"{r['category']}={r['cnt']}" for r in top_cat))
    print("[指标] 地市分布：" + "，".join(f"{r['city']}={r['cnt']}" for r in top_city))
    print("[指标] 异常原因：" + "，".join(f"{r['abnormal_reason']}={r['cnt']}" for r in reasons))

    # ---------- 同步 MySQL（供 Flask / 大屏查询） ----------
    if not args.dry_run:
        dws_rows = [(r["dt"], r["hour"], r["category"], r["city"],
                     int(r["order_cnt"]), float(r["total_amount"])) for r in dws.collect()]
        ads_rows = [(r["dt"], r["category"], r["city"], int(r["day_order_cnt"]),
                     float(r["day_total_amount"]), int(r["abnormal_cnt"])) for r in ads.collect()]
        conn = db.get_conn()
        try:
            db.replace_dws(conn, dws_rows)
            db.replace_ads(conn, ads_rows)
            conn.commit()
            rt = db.refresh_realtime(conn)
            conn.commit()
        finally:
            conn.close()
        print(f"[MySQL] DWS {len(dws_rows)} 行、ADS {len(ads_rows)} 行已同步；"
              f"实时快照 订单 {rt[0]} / 成交 {rt[1]:.2f} / 异常 {rt[2]} / 客单价 {rt[3]}")

    # ---------- 离线分析报告 ----------
    report_path = args.report or os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "output", "离线分析报告.md")
    lines = [
        "# 广西荔枝电商订单离线分析报告",
        "",
        f"- ODS 原始订单：{ods_cnt} 条",
        f"- DWD 有效订单：{total['cnt']} 条；异常订单：{ods_cnt - total['cnt']} 条",
        f"- 成交总金额：{total['amt']} 元",
        f"- 客单价（成交金额/有效订单量）：{avg} 元",
        "",
        "## 品类（荔枝品种）销量 Top10",
        "",
        "| 排名 | 品类 | 销量 |",
        "| --- | --- | --- |",
    ]
    for i, r in enumerate(top_cat, 1):
        lines.append(f"| {i} | {r['category']} | {r['cnt']} |")
    lines += ["", "## 各地市订单分布", "", "| 地市 | 订单量 | 成交金额(元) |", "| --- | --- | --- |"]
    for r in top_city:
        lines.append(f"| {r['city']} | {r['cnt']} | {r['amt']} |")
    lines += ["", "## 异常订单构成", "", "| 异常原因 | 数量 |", "| --- | --- |"]
    for r in reasons:
        lines.append(f"| {r['abnormal_reason']} | {r['cnt']} |")
    lines += ["", "## 每日成交趋势", "", "| 日期 | 订单量 | 成交金额(元) | 异常数 |", "| --- | --- | --- | --- |"]
    for r in trend:
        lines.append(f"| {r['dt']} | {r['cnt']} | {r['amt']} | {r['abn']} |")
    with open(report_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print(f"[报告] 已生成 {os.path.abspath(report_path)}")

    spark.stop()


if __name__ == "__main__":
    main()
