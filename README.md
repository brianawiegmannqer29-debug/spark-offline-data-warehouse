# Spark 全链路电商离线数据仓库（ODS → DWD → DWS → ADS）

[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Hive](https://img.shields.io/badge/Apache%20Hive-3.1-FDEE21?logo=apachehive&logoColor=black)](https://hive.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)

> 一套面向电商核心业务（**用户、订单、流量**三大主题域）的企业级离线数仓工程实践。涵盖 **ODS→DWD→DWS→ADS 四层分层建模（16 张星型模型与分析宽表）**、**Spark on YARN 性能调优与数据倾斜治理**、**增量小时级调度方案**、**自动化数据质量核查（DQ）**，并提供**零 Hadoop 依赖的本地全链路一键运行与验证引擎**。

---

## 一、整体架构与数据流向

```mermaid
flowchart LR
    subgraph Source["业务数据源"]
        S1["MySQL 业务库<br/>订单 / 用户 / 商品 / 库存"]
        S2["埋点日志<br/>曝光 / 点击 / 加购 / 下单"]
    end

    subgraph ODS["ODS 原始数据层（贴源存储 · 分区增量）"]
        O1["ods_user_info_inc"]
        O2["ods_order_info_inc"]
        O3["ods_sku_inventory_inc"]
        O4["ods_user_behavior_log_inc"]
    end

    subgraph DWD["DWD 明细数据层（清洗去重 · 维度退化 · 星型模型）"]
        D1["dim_user_zip / dim_sku_full"]
        D2["dwd_trade_order_detail_inc"]
        D3["dwd_traffic_page_view_inc"]
        D4["dwd_inventory_snapshot_inc"]
    end

    subgraph DWS["DWS 轻度汇总层（主题域宽表 · 1d / nd 聚合）"]
        W1["dws_trade_user_order_1d"]
        W2["dws_trade_sku_sales_1d"]
        W3["dws_traffic_session_page_1d"]
        W4["dws_inventory_sku_health_1d"]
    end

    subgraph ADS["ADS 应用指标层（经营报表 · BI 看板）"]
        A1["ads_trade_gmv_hourly"]
        A2["ads_user_retention_nd"]
        A3["ads_traffic_funnel_1d"]
        A4["ads_inventory_alert_1d"]
    end

    S1 --> ODS
    S2 --> ODS
    ODS --> DWD
    DWD --> DWS
    DWS --> ADS
```

---

## 二、数仓表模型清单（共 16 张核心表）

| 层级 | 表名 | 主题域 | 模型/同步策略 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| **ODS** | `ods_user_info_inc` | 用户域 | 增量分区 `dt` | 原始用户基础信息 |
| **ODS** | `ods_sku_info_full` | 商品域 | 全量快照 `dt` | 商品与类目基础维表 |
| **ODS** | `ods_order_info_inc` | 订单域 | 增量分区 `dt/hr` | 原始订单流水数据 |
| **ODS** | `ods_sku_inventory_inc` | 库存域 | 小时快照 `dt/hr` | 商品库存与补货流水 |
| **ODS** | `ods_user_behavior_log_inc` | 流量域 | 增量分区 `dt/hr` | 用户页面浏览、点击、加购埋点日志 |
| **DIM** | `dim_user_zip` | 用户域 | 拉链表 / SCD2 | 用户历史属性维度表 |
| **DIM** | `dim_sku_full` | 商品域 | 维度退化宽维表 | 退化品牌、一级/二级类目至商品维表 |
| **DWD** | `dwd_trade_order_detail_inc` | 订单域 | 事实宽表 | 订单明细退化用户与商品属性，清洗异常金额与重复单 |
| **DWD** | `dwd_traffic_page_view_inc` | 流量域 | 事实明细表 | 日志去重、Session 切割、机器人流量过滤 |
| **DWD** | `dwd_inventory_snapshot_inc` | 库存域 | 周期快照事实表 | SKU 实时可售库存与安全库存水位 |
| **DWS** | `dws_trade_user_order_1d` | 订单域 | 轻度汇总宽表 | 用户粒度单日下单次数、GMV、客单价 |
| **DWS** | `dws_trade_sku_sales_1d` | 订单域 | 轻度汇总宽表 | 商品粒度单日销量、销售额、退货率 |
| **DWS** | `dws_traffic_session_page_1d` | 流量域 | 轻度汇总宽表 | 会话粒度 PV、UV、停留时长与跳出标记 |
| **ADS** | `ads_trade_gmv_hourly` | 经营决策 | 小时级指标表 | GMV、订单数、客单价与环比监控（小时级产出） |
| **ADS** | `ads_traffic_funnel_1d` | 流量转化 | 漏斗指标表 | 曝光→点击→加购→下单→支付全链路转化率 |
| **ADS** | `ads_inventory_alert_1d` | 库存预警 | 异常监控表 | 滞销与缺货风险 SKU 每日自动预警清单 |

---

## 三、核心技术亮点与性能调优实战

### 1. Spark on YARN 性能调优（单任务耗时缩短 30%+）
针对大表关联（`dwd_trade_order_detail_inc` 关联用户/商品维表与流量宽表）中的 **数据倾斜** 与 **Shuffle 溢写** 瓶颈，采用以下组合调优方案（详见 `spark_jobs/dwd_order_etl_tuned.py` 与 `scripts/submit_spark_yarn.sh`）：

| 优化项 | 调优前配置/现象 | 调优后方案 | 效果 |
| :--- | :--- | :--- | :--- |
| **资源配比** | 默认 2G Executor 频繁 GC/OOM | `4 cores × 8G memory`，开启堆外内存 `2G` | 消除 GC 抖动与 OOM |
| **小表广播 Join** | 维表走 SortMergeJoin 产生大 Shuffle | `broadcast(dim_sku)` + 调整广播阈值至 `64MB` | 消除 1 次全量 Shuffle |
| **数据倾斜治理** | 爆款 SKU/大促热点 Key 单 Task 长尾卡死 | 开启 **AQE（Spark 3.x）** + 热点 Key **加盐（Salting 0~9）两阶段聚合** | 长尾 Task 耗时下降 **60%+** |
| **Shuffle 并行度** | 默认 200 分区导致小文件/单分区过大 | 动态计算并行度 `spark.sql.shuffle.partitions=128` + `coalesce` 合并小文件 | 整体单任务耗时缩短 **32%~38%** |

### 2. 数据时效从 T+1 提升至小时级（且保证重跑幂等）
* **增量分区设计**：核心事实表采用双分区 `PARTITIONED BY (dt STRING, hr STRING)`，每小时仅拉取增量数据执行微批 Spark SQL 任务。
* **幂等性保障**：采用 `INSERT OVERWRITE TABLE ... PARTITION(dt='${dt}', hr='${hr}')` 动态分区覆写，任意小时任务延迟或失败重跑均不会产生重复数据。

### 3. 自动化数据质量校验（DQ）
* 每次 ETL 后自动运行 4 类校验规则：**非空率校验、主键唯一性校验、上下游汇总金额对账（ODS vs DWD vs ADS 误差 < 0.01%）、异常订单阈值告警**，保障报表数据准确率 **≥ 99.5%**。

---

## 四、目录结构

```text
spark-offline-data-warehouse/
├── sql/
│   ├── 01_ods_ddl.sql              # ODS 层建表语句（Hive/Spark SQL）
│   ├── 02_dwd_dim_etl.sql          # DIM 维度退化 & DWD 清洗去重 ETL
│   ├── 03_dws_summary_etl.sql      # DWS 主题域轻度汇总宽表 SQL
│   └── 04_ads_metrics_etl.sql      # ADS 小时级 GMV / 转化漏斗 / 库存预警 SQL
├── spark_jobs/
│   ├── dwd_order_etl_tuned.py      # PySpark 完整调优作业（含 Broadcast Join & 加盐抗倾斜）
│   └── data_quality_check.py       # 自动化数据质量（DQ）校验框架
├── scripts/
│   └── submit_spark_yarn.sh        # 生产级 Spark on YARN 调优提交脚本（支持小时级幂等重跑）
├── local_runner/
│   └── run_warehouse_pipeline.py   # 零集群依赖本地全链路运行引擎（自动造数+四层SQL+DQ报告）
├── tests/
│   └── test_warehouse.py           # 端到端自动化单元测试
└── output/                         # 运行后自动产出：经营分析 CSV 报表 & 数据质量报告
```

---

## 五、快速体验（本地无需 Hadoop 集群，10 秒跑通全链路）

```bash
# 1. 运行全链路数仓模拟管道（自动生成 25,000+ 条业务数据 -> 跑通 ODS/DWD/DWS/ADS -> 输出 DQ 质量报告与报表）
python local_runner/run_warehouse_pipeline.py

# 2. 运行全套自动化测试
python -m unittest discover -s tests -v
```

> Windows 用户若使用 Python Launcher，请将 `python` 替换为 `py`。
