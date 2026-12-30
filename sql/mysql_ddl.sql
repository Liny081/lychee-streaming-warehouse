-- ============================================================
-- mysql_ddl.sql
-- 库名：gx_ec_mysql
-- 执行：mysql -uroot -p < mysql_ddl.sql
-- 说明：
--   1) realtime_order_index 实时指标快照，由 Structured Streaming 每微批刷新
--   2) realtime_abnormal_order 实时异常订单告警明细（大屏告警列表）
--   3) dws_eshop_hour_stats 离线 DWS 同步表（品类排行 / 地市分布）
--   4) ads_eshop_daily_report 离线 ADS 同步表（近 5 日趋势）
-- ============================================================

CREATE DATABASE IF NOT EXISTS gx_ec_mysql DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;
USE gx_ec_mysql;

-- 1. 实时指标快照（单行，id 固定为 1，避免历史快照堆积）
CREATE TABLE IF NOT EXISTS realtime_order_index (
    id           INT           NOT NULL DEFAULT 1 COMMENT '固定为 1 的当前快照',
    order_cnt    BIGINT        NOT NULL DEFAULT 0 COMMENT '累计订单量（有效订单）',
    total_amount DECIMAL(14,2) NOT NULL DEFAULT 0 COMMENT '累计成交金额',
    abnormal_cnt BIGINT        NOT NULL DEFAULT 0 COMMENT '累计异常订单数',
    avg_amount   DECIMAL(12,2) NOT NULL DEFAULT 0 COMMENT '客单价 = 成交金额/订单量',
    order_time   DATETIME      NOT NULL COMMENT '统计刷新时间',
    PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='实时订单指标快照';

-- 2. 实时异常订单告警
CREATE TABLE IF NOT EXISTS realtime_abnormal_order (
    id           BIGINT        NOT NULL AUTO_INCREMENT,
    order_id     VARCHAR(40)   DEFAULT NULL COMMENT '订单号（缺失时为空）',
    product_code VARCHAR(20)   DEFAULT NULL COMMENT '商品编码',
    product_name VARCHAR(80)   DEFAULT NULL COMMENT '商品名称',
    category     VARCHAR(40)   DEFAULT NULL COMMENT '品类（荔枝品种）',
    city         VARCHAR(40)   DEFAULT NULL COMMENT '所属地市',
    amount       DECIMAL(12,2) DEFAULT NULL COMMENT '订单金额',
    address      VARCHAR(255)  DEFAULT NULL COMMENT '收货地址',
    reason       VARCHAR(40)   NOT NULL COMMENT '异常原因',
    order_time   DATETIME      DEFAULT NULL COMMENT '下单时间',
    create_time  TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_alert (order_id, order_time, reason),
    KEY idx_alert_time (order_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='实时异常订单告警';

-- 3. 离线 DWS 同步表（小时粒度）
CREATE TABLE IF NOT EXISTS dws_eshop_hour_stats (
    dt           DATE          NOT NULL COMMENT '日期',
    hour         CHAR(2)       NOT NULL COMMENT '小时',
    category     VARCHAR(40)   NOT NULL COMMENT '品类（荔枝品种）',
    city         VARCHAR(40)   NOT NULL COMMENT '所属地市',
    order_cnt    BIGINT        NOT NULL DEFAULT 0 COMMENT '订单量',
    total_amount DECIMAL(14,2) NOT NULL DEFAULT 0 COMMENT '成交金额',
    PRIMARY KEY (dt, hour, category, city),
    KEY idx_dws_category (category),
    KEY idx_dws_city (city)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='DWS 小时聚合（离线同步）';

-- 4. 离线 ADS 同步表（日报）
CREATE TABLE IF NOT EXISTS ads_eshop_daily_report (
    dt               DATE          NOT NULL COMMENT '日期',
    category         VARCHAR(40)   NOT NULL COMMENT '品类（荔枝品种）',
    city             VARCHAR(40)   NOT NULL COMMENT '所属地市',
    day_order_cnt    INT           NOT NULL DEFAULT 0 COMMENT '当日订单量',
    day_total_amount DECIMAL(14,2) NOT NULL DEFAULT 0 COMMENT '当日成交金额',
    abnormal_cnt     INT           NOT NULL DEFAULT 0 COMMENT '当日异常订单数',
    PRIMARY KEY (dt, category, city),
    KEY idx_ads_dt (dt)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 日报（离线同步）';
