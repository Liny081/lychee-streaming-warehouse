# ============================================================
# flask_server.py —— Flask 后端接口
# 依赖：pip install flask pymysql flask-cors
# 作用：读取 gx_ec_mysql 中实时指标 + 离线 DWS/ADS + 异常告警，
#      统一返回给 ECharts 大屏（GET /api/eshop_data）
# 启动：python flask_server.py   （默认 0.0.0.0:5000）
# ============================================================
import argparse
from datetime import datetime

import pymysql
from flask import Flask, jsonify
from flask_cors import CORS

import utils.config as config


app = Flask(__name__)
CORS(app)

# ===================== 数据库配置 =====================
DB_CONFIG = {
    "host": config.MYSQL_HOST,
    "port": config.MYSQL_PORT,
    "user": config.MYSQL_USER,
    "password": config.MYSQL_PASSWORD,
    "database": config.MYSQL_DB,
    "charset": "utf8mb4",
}


def get_db_conn():
    return pymysql.connect(**DB_CONFIG)


def query(sql, args=None):
    conn = get_db_conn()
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, args or ())
            return cur.fetchall()
    finally:
        conn.close()


@app.route("/api/eshop_data", methods=["GET"])
def get_eshop_data():
    # 1. 实时成交金额、订单量、客单价、异常订单数
    rt_rows = query("""
        SELECT order_cnt, total_amount, abnormal_cnt, avg_amount,
               DATE_FORMAT(order_time, '%%Y-%%m-%%d %%H:%%i:%%s') AS order_time
        FROM realtime_order_index
        ORDER BY order_time DESC LIMIT 1
    """)
    if rt_rows:
        rt = rt_rows[0]
        rt["order_cnt"] = int(rt["order_cnt"] or 0)
        rt["total_amount"] = round(float(rt["total_amount"] or 0), 2)
        rt["abnormal_cnt"] = int(rt["abnormal_cnt"] or 0)
        rt["avg_amount"] = (round(rt["total_amount"] / rt["order_cnt"], 2)
                            if rt["order_cnt"] else 0.0)
    else:
        rt = {"order_cnt": 0, "total_amount": 0.00, "abnormal_cnt": 0,
              "avg_amount": 0.00, "order_time": None}

    # 2. 品类（荔枝品种）销量排行 + 占比
    cat_rows = query("""
        SELECT category AS name, SUM(order_cnt) AS value
        FROM dws_eshop_hour_stats GROUP BY category ORDER BY value DESC
    """)
    cat_total = sum(int(r["value"] or 0) for r in cat_rows) or 1
    category = [{"name": r["name"], "value": int(r["value"] or 0),
                 "percent": round(int(r["value"] or 0) * 100.0 / cat_total, 2)}
                for r in cat_rows]

    # 3. 地市订单分布
    area_rows = query("""
        SELECT city AS name, SUM(order_cnt) AS value
        FROM dws_eshop_hour_stats GROUP BY city ORDER BY value DESC
    """)
    area = [{"name": r["name"], "value": int(r["value"] or 0)} for r in area_rows]

    # 4. 近 5 日成交金额 / 订单量趋势（离线 ADS）
    day_rows = query("""
                     SELECT DATE_FORMAT(dt, '%%Y‑%%m‑%%d') AS dt,
                            SUM(day_order_cnt)          AS total_order,
                            SUM(day_total_amount)       AS total_money,
                            SUM(abnormal_cnt)           AS total_abnormal
                     FROM ads_eshop_daily_report
                     GROUP BY dt
                     ORDER BY dt DESC LIMIT 5
                     """)
    day_rows = list(day_rows)
    day_rows.reverse()
    day_trend = {"x": [r["dt"] for r in day_rows],
                 "y": [round(float(r["total_money"] or 0), 2) for r in day_rows],
                 "order": [int(r["total_order"] or 0) for r in day_rows]}
    abnormal = [int(r["total_abnormal"] or 0) for r in day_rows]

    # 5. 异常订单告警列表（实时写入的明细）
    alert_rows = query("""
        SELECT order_id, product_name, category, city, amount, reason,
               DATE_FORMAT(order_time, '%%Y-%%m-%%d %%H:%%i:%%s') AS order_time
        FROM realtime_abnormal_order
        ORDER BY order_time DESC, id DESC LIMIT 20
    """)
    alerts = [{"order_id": r["order_id"] or "（缺失）",
               "product_name": r["product_name"] or "-",
               "category": r["category"] or "-",
               "city": r["city"] or "-",
               "amount": float(r["amount"]) if r["amount"] is not None else 0.0,
               "reason": r["reason"],
               "order_time": r["order_time"]} for r in alert_rows]

    # 6. 拓展指标：分时段交易看板 + 品类销量短时预测
    hourly, forecast = _forecast_and_hourly()

    return jsonify({
        "realtime": rt,
        "category": category,
        "area": area,
        "dayTrend": day_trend,
        "abnormal": abnormal,
        "alerts": alerts,
        "hourly": hourly,
        "forecast": forecast,
        "updated": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    })


def _forecast_and_hourly():
    """拓展任务：① 分时段（24 小时）交易看板  ② 品类销量短时预测（一元线性回归）。"""
    rows = query("""
        SELECT DATE_FORMAT(dt, '%%m-%%d') AS d, hour, category, SUM(order_cnt) AS cnt
        FROM dws_eshop_hour_stats
        GROUP BY dt, hour, category ORDER BY dt, hour
    """)
    if not rows:
        return {"hours": [f"{h:02d}" for h in range(24)], "hourCount": [0] * 24}, \
               {"x": [], "series": [], "note": "暂无数据"}

    # ① 分时段看板：按小时汇总订单量
    hour_cnt = {f"{h:02d}": 0 for h in range(24)}
    for r in rows:
        hour_cnt[r["hour"]] = hour_cnt.get(r["hour"], 0) + int(r["cnt"] or 0)
    hourly = {"hours": list(hour_cnt.keys()), "hourCount": list(hour_cnt.values())}

    # ② 短时预测：取最近 12 个时段，对销量 Top3 品类做最小二乘线性拟合，预测下一时段
    slots = sorted({(r["d"], r["hour"]) for r in rows})
    recent = slots[-12:]
    cat_total = {}
    for r in rows:
        cat_total[r["category"]] = cat_total.get(r["category"], 0) + int(r["cnt"] or 0)
    top = [c for c, _ in sorted(cat_total.items(), key=lambda kv: -kv[1])[:3]]

    series = []
    for cat in top:
        by_slot = {(r["d"], r["hour"]): int(r["cnt"] or 0) for r in rows if r["category"] == cat}
        ys = [by_slot.get(s, 0) for s in recent]
        n = len(ys)
        if n >= 2:
            mean_x = (n - 1) / 2.0
            mean_y = sum(ys) / n
            denom = sum((i - mean_x) ** 2 for i in range(n))
            slope = (sum((i - mean_x) * (ys[i] - mean_y) for i in range(n)) / denom) if denom else 0
            pred = max(0.0, mean_y + slope * (n - mean_x))
        else:
            pred = float(ys[-1]) if ys else 0.0
        series.append({"name": cat, "data": ys + [round(pred, 1)]})

    x = [f"{d} {h}:00" for d, h in recent] + ["下一时段(预测)"]
    return hourly, {"x": x, "series": series, "note": "线性回归预测下一时段订单量"}


@app.route("/api/eshop_health", methods=["GET"])
def health():
    """自检接口：各表数据量，便于部署排错与截图。"""
    counts = {}
    for name in (config.MYSQL_RT, config.MYSQL_ALERT, config.MYSQL_DWS, config.MYSQL_ADS):
        try:
            counts[name] = int(query(f"SELECT COUNT(*) AS c FROM {name}")[0]["c"])
        except Exception as exc:  # noqa: BLE001
            counts[name] = f"error: {exc}"
    return jsonify({"status": "ok", "db": DB_CONFIG["database"], "tables": counts})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="A组电商 Flask 接口服务")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    print(f"[flask] 数据库 {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}")
    print(f"[flask] 接口 http://{args.host}:{args.port}/api/eshop_data")
    app.run(host=args.host, port=args.port, debug=args.debug)
