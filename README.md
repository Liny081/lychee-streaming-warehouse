# 广西荔枝电商订单实时数仓

基于 **Kafka + Spark Structured Streaming + Hive + MySQL + Flask** 的流批一体数据分析系统。以广西荔枝电商订单为业务场景，完成从数据采集、实时入仓、四层数仓建模到可视化大屏的完整链路。

**核心设计：流与批共用同一套清洗、打标、聚合逻辑**（`analysis/transform.py` 被流任务和离线任务同时 import），保证实时指标与离线报表口径完全一致，不会出现"实时一个数、日报另一个数"的问题。

![实时监控大屏](docs/dashboard.png)

---

## 一、业务场景

广西荔枝主产季集中在 5—7 月，产地分散（灵山、浦北、钦南、博白、北流、桂平、平南、横州等）、品种多（妃子笑、桂味、鸡嘴、无核等 19 个）、价格随产地和品种差异大。电商订单侧需要回答六个问题：

| 业务问题 | 系统指标 |
| --- | --- |
| 今天卖了多少？ | 成交总金额（实时累计 + 离线按日累计） |
| 卖了多少单？ | 有效订单量 |
| 每单多少钱？ | 客单价 = 成交金额 ÷ 有效订单量 |
| 哪些品种好卖？ | 品类销量排行 + 品类占比 |
| 货发到哪里？ | 收货地市订单分布 |
| 数据质量怎么样？ | 异常订单量与异常明细 |

---

## 二、系统架构

```
                        ┌──────────────┐  9 字段 JSON   ┌──────────────────────────┐
  订单数据集 CSV ──────▶ │ kafka_producer│ ─────────────▶ │ Kafka                     │
  15,000 条 / 9 字段     └──────────────┘                │ topic: guangxi-eshop-stream│
                                                         └────────────┬─────────────┘
                                                                      │
   ┌──────────────────────────────────────────────────────────────────▼──────────────────────────┐
   │  spark_streaming.py  ·  Structured Streaming                                                  │
   │  JSON 解析 → Watermark 60s（处理迟到乱序）→ dropDuplicates（消息级去重）                        │
   │  → foreachBatch 一次微批内完成：                                                                │
   │       ① ODS 原始明细落 Hive（按 dt 分区）                                                      │
   │       ② 异常打标 → DWD 有效订单落 Hive（ORC 分区）                                             │
   │       ③ DWS 小时粒度聚合写 MySQL                                                              │
   │       ④ 异常订单写 MySQL 告警表                                                                │
   │       ⑤ 刷新实时指标快照（成交额 / 订单量 / 客单价 / 异常数）                                     │
   └──────────────────┬────────────────────────────────────────────┬──────────────────────────────┘
                      │ 同一套 transform 逻辑                          │
   ┌──────────────────▼─────────────┐                   ┌──────────▼───────────────┐
   │  offline_etl.py · SparkSQL      │                   │  MySQL  gx_ec_mysql       │
   │  ODS→DWD→DWS→ADS 全量重算        │──────────────────▶│  realtime_order_index     │
   │  结果同步 MySQL                  │                   │  realtime_abnormal_order  │
   └─────────────────────────────────┘                   │  dws / ads 同步表          │
                                                          └──────────┬───────────────┘
                                                                     │
                                              ┌──────────────────────▼──────────────────┐
                                              │ flask_server.py  GET /api/eshop_data     │
                                              │ dashboard.html（ECharts，3 秒轮询）        │
                                              └──────────────────────────────────────────┘
```

---

## 三、数仓分层

| 层 | 表名 | 粒度 | 作用 |
| --- | --- | --- | --- |
| ODS | `ods_eshop_order` | 原始订单明细，按 `dt` 分区 | 原样落仓，不做任何过滤，可回溯 |
| DWD | `dwd_eshop_order_valid` | 有效订单明细，按 `dt` 分区，ORC | 剔除异常订单，供明细查询与下游聚合 |
| DWS | `dws_eshop_hour_stats` | 日期 × 小时 × 品类 × 地市 | 小时级轻度聚合，支撑分时段看板 |
| ADS | `ads_eshop_daily_report` | 日期 × 品类 × 地市 | 日报宽表，含订单量 / 成交额 / 异常数 |

MySQL 侧对应四张表：实时指标快照、异常告警明细、DWS 同步表、ADS 同步表。Flask 只读 MySQL，不直连 Hive，避免大屏查询拖垮数仓。

---

## 四、关键技术实现

### 1. 流批一体：一套逻辑，两条链路

`analysis/transform.py` 里是纯函数式的 DataFrame 变换（`parse_json` / `normalize` / `classify` / `split_valid` / `agg_hour` / `build_ads`），不含任何 `readStream` 或 `writeStream`。

```python
# 流任务：微批内调用
def process_batch(df, batch_id, spark):
    labeled = transform.classify(transform.normalize(df))
    valid, abnormal = transform.split_valid(labeled)
    ...  # 落 ODS / DWD / MySQL

# 离线任务：同一批函数，数据源换成 Hive 表
valid, abnormal = transform.split_valid(transform.classify(spark.table("ods_eshop_order")))
```

好处很直接：改一次异常规则，实时和离线同时生效，不会两边口径跑偏。这也是 `foreachBatch` 相比 `writeStream.foreach` 的价值——它拿到的是完整微批 DataFrame，可以复用批处理 API。

### 2. 乱序与重复：Watermark + 去重键

```python
return (normalized
        .withWatermark("event_time", "60 seconds")
        .dropDuplicates(["order_id", "order_time", "amount"]))
```

- **Watermark 60s**：允许 60 秒内迟到数据参与计算，超期状态由 Spark 自动清理，避免状态无限增长；
- **去重键用三元组**：只用 `order_id` 会把同一订单的正常重发也去掉，加上 `order_time` 和 `amount` 后，只有"完全相同的消息"才判定为重复投递。

生产端支持 `--late-ratio` 注入迟到数据、`--beyond-ratio` 注入超期数据，可实测水印边界的两种行为（保留 / 丢弃）。

### 3. 容错：Checkpoint 断点续跑

`checkpointLocation` 指向 `ckpt/guangxi_eshop`，记录 Kafka offset 与聚合状态。任务 `Ctrl+C` 重启后从上次 offset 继续，累计指标不重复计数。这是实时任务敢直接重启的前提。

### 4. 写入：动态分区覆盖

```python
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
```

只覆盖本批次涉及的 `dt` 分区，历史分区保留。默认的静态覆盖会把整张表清空重写，跑一次丢一次历史数据。

### 5. 异常打标：优先级链式判定

按业务影响排序，用 `when/otherwise` 链保证一条订单只命中一个主因：

```
订单号缺失 > 订单号重复 > 金额非正 > 地址为空 > 下单时间非法 > 源数据标记异常
```

同时保留 `abnormal_reason` 列落库，大屏告警列表能直接显示"这单为什么异常"，而不是只有一个计数。

---

## 五、运行结果

**实时任务控制台**（每 10 秒一个微批）：

```
[batch 2] 本批 590 条 | 有效 312 条 | 异常 278 条 | 累计订单 404 | 累计成交 142172.93 | 客单价 351.91 | 累计异常 278
[batch 3] 本批 405 条 | 有效  89 条 | 异常 316 条 | 累计订单 493 | 累计成交 179269.86 | 客单价 363.63 | 累计异常 594
```

> 异常占比高是因为压测阶段按比例注入了异常数据，专门验证告警链路能否在高压下正常触发。正常数据集本身的异常率是 0.87%。

![Spark Streaming 运行日志](docs/spark-streaming-log.png)

**三节点集群**：Node1（NameNode / ResourceManager / Kafka / MySQL）、Node2、Node3（DataNode / NodeManager）。

| | |
| --- | --- |
| ![Node1](docs/cluster-node1.png) | ![Node2](docs/cluster-node2.png) |
| ![Node3](docs/cluster-node3.png) | ![Kafka 生产者](docs/kafka-producer.png) |

**离线 ETL 与异常告警大屏**：

| | |
| --- | --- |
| ![离线分析日志](docs/offline-etl-log.png) | ![含异常告警的大屏](docs/dashboard-alert.png) |

---

## 六、数据来源

数据不是凭空造的，分两步：**先爬真实行情，再用行情校准订单数据集**。

### 1. 爬取行情 `crawl_price.py`

抓取惠农网公开行情列表页（`/hangqing/cdlist-{品种id}`，荔枝品种 id = 2001302），只读列表页，不登录、不碰后台接口。

工程上做了三件事：

- **先读 robots.txt**：该站仅禁止带参数的查询路径，行情列表页允许，脚本启动时用 `urllib.robotparser` 校验，不允许就不抓；
- **限速 + 退避重试**：每页间隔 `--delay` 秒（默认 2s），失败按 1×/2×/3× 递增退避；
- **请求与解析分离**：`--offline data/sample_hangqing.html` 可直接解析本地 HTML 快照，断网也能演示，也方便验证"站点改版后解析规则是否还成立"。

实测抓取 3 页得 43 条有效报价，覆盖 13 个品种、13 条广西产地报价（灵山县、浦北县、钦南区、博白县、武鸣区等）。输出 `data/crawl_price.csv`，每行带 `source_url` 可回溯原始页面。

### 2. 补全订单数据集 `build_dataset.py`

业务系统导出的订单骨架只有 6 列，需要补成 9 字段：

1. **商品维度**：从商品名解析「产地 + 品种 + 规格」（`灵山鸡嘴荔枝5斤装` → 灵山 / 鸡嘴 / 5斤装），匹配商品主数据回填编码与标准品类；
2. **收货地址**：用广西行政区划字典把「陆川县建设路906号」补全为「广西壮族自治区玉林市陆川县建设路906号」；原本为空的保持为空（这就是地址异常的真实来源）；
3. **质量标记**：按与流任务完全一致的优先级打「正常/异常」，保证离线数据集和实时判定口径统一；
4. **参考报价**：同产地同品种行情中位价 → 同品种全国中位价 → 数据集成交反推价，三级降级，来源在 `dim_product.csv` 的「报价来源」列标注 `crawl / crawl_other / dataset`，可追溯。

`--verify` 可对补全结果与既有数据集逐行比对，实测 **15,000 / 15,000 行 0 差异**。

### 3. 数据集概况

`data/orders_lizhi_15k.csv`：15,000 条广西荔枝订单，9 字段，UTF-8 BOM，逗号分隔。

| 维度 | 情况 |
| --- | --- |
| 时间跨度 | 2026-05-01 ~ 2026-07-31，92 天，24 小时全覆盖 |
| 商品 | 29 个 SKU，19 个品种，8 个产地（灵山/浦北/钦南/博白/北流/桂平/平南/横州） |
| 地域 | 14 个地市，下单高峰 10—12 点、19—22 点 |
| 异常 | 131 条，占比 0.87%（金额非正 51 / 地址为空 28 / 订单号缺失 12 / 订单号重复 40） |
| 金额 | 成交总额 5,406,449.45 元，有效客单价 362.06 元，正常订单金额中位 172.93 元 |

价格水平与「5 斤装荔枝 + 产地溢价」的实际行情吻合，不是随机数。

---

## 七、快速开始

### 环境

CentOS 7.x（3 节点，内存 ≥ 8G）｜JDK 1.8｜Hadoop 3.3.x｜Hive 3.1.2｜Spark 3.3.0｜Kafka 3.2.1｜MySQL 5.7+｜Python 3.9

改地址和账号只需动 `utils/config.py`，所有配置项都支持同名环境变量覆盖：

```bash
export KAFKA_BOOTSTRAP=192.168.88.151:9092
export MYSQL_HOST=192.168.88.151
export MYSQL_PASSWORD=******
```

### 启动

```bash
# 0. 建库建表
mysql -uroot -p < sql/mysql_ddl.sql
# Hive 表由 spark_streaming.py --init-db 自动创建，也可手动：spark-sql -f sql/hive_ddl.sql

# 1. Zookeeper → Kafka
zkServer.sh start
kafka-server-start.sh -daemon $KAFKA_HOME/config/server.properties
kafka-topics.sh --create --topic guangxi-eshop-stream \
  --bootstrap-server Node1:9092 --partitions 3 --replication-factor 1

# 2. 实时任务（先启动，等数据）
spark-submit --master local[*] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  spark_streaming.py --init-db

# 3. Kafka 生产者
PYTHONPATH=. python3 kafka_producer.py --rate 5 --loop

# 4. 离线数仓（可选，消费到 ODS 数据后执行）
spark-submit --master local[*] offline_etl.py

# 5. 接口 + 大屏
PYTHONPATH=. python3 flask_server.py
# 浏览器打开 dashboard/dashboard.html（接口不同时加 ?api=http://IP:5000）
```

> 所有脚本都需在项目根目录执行（`PYTHONPATH=.`），否则 `utils` / `analysis` 包无法导入。

### 验证

```bash
# Kafka 里能看到 9 字段 JSON
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic guangxi-eshop-stream

# 实时指标随生产持续增长
mysql> select * from realtime_order_index;
mysql> select * from realtime_abnormal_order limit 10;

# 四层数仓行数
hive> select count(*) from gx_ec_hive.ods_eshop_order;
hive> select count(*) from gx_ec_hive.dwd_eshop_order_valid;
hive> select count(*) from gx_ec_hive.dws_eshop_hour_stats;
hive> select count(*) from gx_ec_hive.ads_eshop_daily_report;

# 接口
curl http://127.0.0.1:5000/api/eshop_data    # realtime/category/area/dayTrend/abnormal/alerts/hourly/forecast
curl http://127.0.0.1:5000/api/eshop_health  # 各表行数
```

---

## 八、拓展：品类销量短时预测

`flask_server.py` 的 `_forecast_and_hourly()` 基于 DWS 层最近 12 个时段，对销量 Top3 品种用一元最小二乘线性回归外推下一时段订单量，负值截断为 0，结果由 `/api/eshop_data` 的 `forecast` 字段返回，大屏以虚线标注预测起点。

**已知局限**：线性回归只能刻画趋势，拟合不了荔枝的日内双峰（午间 + 晚间）周期。更好的做法是 Holt-Winters 三次指数平滑或按小时粒度做 SARIMA，并把 MAPE 回写到监控面板。当前版本刻意保持简单，是为了让预测逻辑本身可解释、可验证。

---

## 九、项目结构

```
.
├── analysis/
│   └── transform.py          # 流批共用的清洗/打标/聚合逻辑（核心）
├── utils/
│   ├── config.py             # 全部配置项，支持环境变量覆盖
│   └── db.py                 # MySQL 读写工具（pymysql）
├── sql/
│   ├── hive_ddl.sql          # Hive 四层建表
│   └── mysql_ddl.sql         # MySQL 建库建表
├── spark_streaming.py        # Structured Streaming 实时任务
├── offline_etl.py            # SparkSQL 离线数仓 ETL
├── load_ods.py               # 历史 CSV 批量灌入 ODS（无 Kafka 时先跑通离线链路）
├── kafka_producer.py         # 订单生产者，支持限速/循环/迟到数据注入
├── flask_server.py           # 接口 /api/eshop_data
├── crawl_price.py            # 数据获取①：爬取荔枝行情
├── build_dataset.py          # 数据获取②：订单骨架补全为 9 字段数据集
├── data/                     # 数据集与行情快照
├── dashboard/
│   └── dashboard.html        # ECharts 监控大屏（单文件，3 秒轮询）
└── docs/                     # 运行截图
```

---

## 十、这个项目没做什么

说清楚边界比吹功能更有用：

- **没有做权限和鉴权**。Flask 接口完全开放，生产环境需要加网关和 token。
- **没有做数据质量监控的自动化**。异常率目前只在控制台打印和落告警表，没有接告警通道（邮件/钉钉）。
- **单机 `local[*]` 模式跑 Spark**。三节点只承担了 HDFS 和 Kafka，Spark 没有真正上 YARN 集群，所以吞吐指标不代表集群能力。
- **数据集是半仿真的**。商品编码、名称、品类、产地、基准单价来自公开行情；订单号、下单时间、金额浮动、收货地址为生成。公开平台不提供他人订单明细，这是硬约束。
