# ============================================================
# db.py —— MySQL 读写工具
# 实时任务在 foreachBatch 内直接调用本模块写入 MySQL，
# 不依赖 Spark JDBC 驱动 jar，部署更省事。
# ============================================================
import os
import pymysql
import utils.config as config


def get_conn(database=None):
    conf = config.mysql_conf()
    if database is not None:
        conf["database"] = database
    return pymysql.connect(**conf)


def execute_ddl_file(path):
    """执行 mysql_ddl.sql（按分号切分）。"""
    with open(path, encoding="utf-8") as f:
        sql = f.read()
    conn = get_conn(database=None)
    try:
        with conn.cursor() as cur:
            for stmt in [s.strip() for s in sql.split(";")]:
                if stmt and not all(line.strip().startswith("--") or not line.strip()
                                    for line in stmt.splitlines()):
                    cur.execute(stmt)
        conn.commit()
    finally:
        conn.close()


def reset_tables():
    """清空实时/同步表。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            for t in (config.MYSQL_RT, config.MYSQL_ALERT, config.MYSQL_DWS, config.MYSQL_ADS):
                cur.execute(f"TRUNCATE TABLE {t}")
        conn.commit()
    finally:
        conn.close()


def upsert_dws(conn, rows):
    """DWS 增量累加：同一 (dt,hour,category,city) 累加订单数与金额。"""
    if not rows:
        return 0
    sql = (f"INSERT INTO {config.MYSQL_DWS}"
           " (dt,hour,category,city,order_cnt,total_amount) VALUES (%s,%s,%s,%s,%s,%s)"
           " ON DUPLICATE KEY UPDATE order_cnt=order_cnt+VALUES(order_cnt),"
           " total_amount=total_amount+VALUES(total_amount)")
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
    return len(rows)


def replace_dws(conn, rows):
    """离线重算后整表覆盖。"""
    with conn.cursor() as cur:
        cur.execute(f"DELETE FROM {config.MYSQL_DWS}")
        if rows:
            cur.executemany(
                f"INSERT INTO {config.MYSQL_DWS}"
                " (dt,hour,category,city,order_cnt,total_amount) VALUES (%s,%s,%s,%s,%s,%s)", rows)


def replace_ads(conn, rows):
    """离线重算后整表覆盖 ADS。"""
    with conn.cursor() as cur:
        cur.execute(f"DELETE FROM {config.MYSQL_ADS}")
        if rows:
            cur.executemany(
                f"INSERT INTO {config.MYSQL_ADS}"
                " (dt,category,city,day_order_cnt,day_total_amount,abnormal_cnt)"
                " VALUES (%s,%s,%s,%s,%s,%s)", rows)


def insert_alerts(conn, rows):
    """异常订单告警，按 (order_id,order_time,reason) 幂等去重。"""
    if not rows:
        return 0
    sql = (f"INSERT IGNORE INTO {config.MYSQL_ALERT}"
           " (order_id,product_code,product_name,category,city,amount,address,reason,order_time)"
           " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)")
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
    return len(rows)


def refresh_realtime(conn, batch_add_order=None, batch_add_amount=None, batch_add_abnormal=None):
    """按批次增量累加更新实时指标快照（单行 id=1，幂等）。"""
    with conn.cursor() as cur:
        # 先读取当前已存在的指标
        cur.execute(f"SELECT order_cnt, total_amount, abnormal_cnt FROM {config.MYSQL_RT} WHERE id=1")
        row = cur.fetchone()
        if row:
            old_order, old_amt, old_abnormal = row
            new_order = old_order + batch_add_order
            new_amt = float(old_amt) + batch_add_amount
            new_abnormal = old_abnormal + batch_add_abnormal
        else:
            new_order = batch_add_order
            new_amt = batch_add_amount
            new_abnormal = batch_add_abnormal

        if new_order > 0:
            avg = round(new_amt / new_order, 2)
        else:
            avg = 0.0

        cur.execute(
            f"""INSERT INTO {config.MYSQL_RT}
            (id, order_cnt, total_amount, abnormal_cnt, avg_amount, order_time)
            VALUES (1, %s, %s, %s, %s, NOW())
            ON DUPLICATE KEY UPDATE
            order_cnt=VALUES(order_cnt),
            total_amount=VALUES(total_amount),
            abnormal_cnt=VALUES(abnormal_cnt),
            avg_amount=VALUES(avg_amount),
            order_time=VALUES(order_time)""",
            (int(new_order), float(new_amt), int(new_abnormal), avg)
        )
    return int(new_order), float(new_amt), int(new_abnormal), avg


def table_count(table):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            return cur.fetchone()[0]
    finally:
        conn.close()
