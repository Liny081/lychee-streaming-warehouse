import os

# ---------------- Kafka ----------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "192.168.88.151:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "guangxi-eshop-stream")

# ---------------- Hive（四层数仓，库名与建表 SQL 一致） ----------------
HIVE_DB = os.getenv("HIVE_DB", "gx_ec_hive")
ODS_ORDER = "ods_eshop_order"                 # ODS 原始订单
DWD_ORDER = "dwd_eshop_order_valid"           # DWD 清洗后有效订单
DWS_HOUR = "dws_eshop_hour_stats"             # DWS 小时粒度聚合
ADS_DAILY = "ads_eshop_daily_report"          # ADS 日报报表
WAREHOUSE_DIR = os.getenv("WAREHOUSE_DIR", "/root/hive_warehouse")

# ---------------- MySQL（业务库，供 Flask 查询） ----------------
MYSQL_HOST = os.getenv("MYSQL_HOST", "192.168.88.151")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "mysql")
MYSQL_DB = os.getenv("MYSQL_DB", "gx_ec_mysql")

MYSQL_RT = "realtime_order_index"        # 实时指标快照表（Structured Streaming 写入）
MYSQL_ALERT = "realtime_abnormal_order"  # 实时异常订单告警表
MYSQL_DWS = "dws_eshop_hour_stats"       # 离线 DWS 同步表（品类/地市/小时）
MYSQL_ADS = "ads_eshop_daily_report"     # 离线 ADS 同步表（日报）

# ---------------- Spark ----------------
APP_NAME = "GxEshopStreaming"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/root/PySpark/ckpt/guangxi_eshop")
# 60 秒水印处理迟到乱序数据
WATERMARK = os.getenv("WATERMARK", "60 seconds")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")

# ---------------- 业务维度 ----------------
# 本组业务品类为“广西荔枝”，品类字段下钻到品种粒度（19 个），
# 用于支撑“各品类销量排行 / 不同品类占比”指标与大屏图表。
BUSINESS_CATEGORY = "荔枝"
VARIETIES = [
    "妃子笑", "三月红", "桂味", "桂花香", "黑叶", "白糖罂", "鸡嘴", "无核",
    "仙进奉", "香荔", "观音绿", "仙桃荔", "岭丰糯", "荔枝王", "贵妃红",
    "情人荔", "禾荔", "麻垌荔枝", "荔枝(未标注)",
]

# 广西 14 个地市
CITIES = ["南宁", "柳州", "桂林", "梧州", "北海", "防城港", "钦州",
          "贵港", "玉林", "百色", "贺州", "河池", "来宾", "崇左"]

# 异常口径：订单金额≤0、收货地址为空、订单号缺失或重复
ABNORMAL_RULES = ["订单号缺失", "订单号重复", "金额非正", "地址为空"]
# 附加兜底校验：下单时间无法解析时无法落入分区，按异常处理
EXTRA_RULE = "下单时间非法"

# ---------------- 数据集 ----------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_FILE = os.getenv("DATA_FILE", os.path.join(os.path.dirname(BASE_DIR), "data", "orders_lizhi_15k.csv"))


def mysql_conf():
    """pymysql 连接参数。"""
    return dict(host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER,
                password=MYSQL_PASSWORD, database=MYSQL_DB,
                charset="utf8mb4", autocommit=False)


def hive_table(name):
    return f"{HIVE_DB}.{name}"
