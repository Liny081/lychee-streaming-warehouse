-- ============================================================
-- hive_ddl.sql
-- ODS/ DWD / DWS / ADS 四层数仓
-- 库名：gx_ec_hive
-- 执行方式：
--   spark-sql -f hive_ddl.sql
--   或 hive -f hive_ddl.sql
--   或由 spark_streaming.py / offline_etl.py 启动时自动建表
-- ============================================================

CREATE DATABASE IF NOT EXISTS gx_ec_hive;
USE gx_ec_hive;

-- ------------------------------------------------------------
-- ODS 层：原始订单明细（与 Kafka JSON 9 字段一一对应，不做任何清洗）
-- 分区字段 dt：按订单日期分区，TEXTFILE 保留原始文本便于追溯
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ods_eshop_order (
    order_id     STRING        COMMENT '订单号',
    product_code STRING        COMMENT '商品编码',
    product_name STRING        COMMENT '商品名称',
    category     STRING        COMMENT '品类（荔枝品种）',
    city         STRING        COMMENT '所属地市',
    order_time   STRING        COMMENT '下单时间 yyyy-MM-dd HH:mm:ss',
    amount       DECIMAL(12,2) COMMENT '订单金额',
    address      STRING        COMMENT '收货地址',
    tag          STRING        COMMENT '数据标记 正常/异常'
)
PARTITIONED BY (dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE;

-- ------------------------------------------------------------
-- DWD 层：清洗后的有效订单
-- 过滤规则：金额≤0、收货地址为空、订单号缺失或重复、下单时间非法
-- ORC + 分区，列裁剪/谓词下推效率更高
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwd_eshop_order_valid (
    order_id     STRING        COMMENT '订单号',
    product_code STRING        COMMENT '商品编码',
    product_name STRING        COMMENT '商品名称',
    category     STRING        COMMENT '品类（荔枝品种）',
    city         STRING        COMMENT '所属地市',
    order_time   STRING        COMMENT '下单时间',
    amount       DECIMAL(12,2) COMMENT '订单金额',
    address      STRING        COMMENT '收货地址'
)
PARTITIONED BY (dt STRING)
STORED AS ORC;

-- ------------------------------------------------------------
-- DWS 层：按 日期 / 小时 / 品类 / 地市 聚合，供大屏品类排行与地市分布
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dws_eshop_hour_stats (
    dt           STRING        COMMENT '日期',
    hour         STRING        COMMENT '小时 00-23',
    category     STRING        COMMENT '品类（荔枝品种）',
    city         STRING        COMMENT '所属地市',
    order_cnt    INT           COMMENT '订单量',
    total_amount DECIMAL(14,2) COMMENT '成交金额'
)
STORED AS ORC;

-- ------------------------------------------------------------
-- ADS 层：日报报表（品类 × 地市 × 日期），供大屏离线趋势查询
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ads_eshop_daily_report (
    dt               STRING        COMMENT '日期',
    category         STRING        COMMENT '品类（荔枝品种）',
    city             STRING        COMMENT '所属地市',
    day_order_cnt    INT           COMMENT '当日订单量',
    day_total_amount DECIMAL(14,2) COMMENT '当日成交金额',
    abnormal_cnt     INT           COMMENT '当日异常订单数'
)
STORED AS ORC;
