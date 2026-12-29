-- ============================================================================
-- DIM & DWD 层 ETL（清洗去重、异常过滤、维度退化构建星型模型宽表）
-- 支持动态分区覆写，保证小时级重跑幂等性
-- ============================================================================

USE ecom_dw;
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET spark.sql.adaptive.enabled = true;
SET spark.sql.adaptive.skewJoin.enabled = true;

-- 1. 商品宽维表（维度退化）
CREATE TABLE IF NOT EXISTS dim_sku_full (
    sku_id         BIGINT,
    sku_name       STRING,
    category_l1    STRING,
    category_l2    STRING,
    brand_name     STRING,
    unit_price     DECIMAL(10,2),
    cost_price     DECIMAL(10,2),
    gross_margin_rate DECIMAL(6,4) COMMENT '毛利率',
    safety_stock   INT
)
PARTITIONED BY (dt STRING)
STORED AS ORC;

INSERT OVERWRITE TABLE dim_sku_full PARTITION (dt = '${dt}')
SELECT
    sku_id,
    TRIM(sku_name) AS sku_name,
    COALESCE(category_l1, 'UNKNOWN') AS category_l1,
    COALESCE(category_l2, 'UNKNOWN') AS category_l2,
    COALESCE(brand_name, 'OTHER')    AS brand_name,
    unit_price,
    cost_price,
    CASE WHEN unit_price > 0 THEN ROUND((unit_price - cost_price) / unit_price, 4) ELSE 0 END AS gross_margin_rate,
    COALESCE(safety_stock, 20) AS safety_stock
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY sku_id ORDER BY unit_price DESC) AS rn
    FROM ods_sku_info_full
    WHERE dt = '${dt}' AND sku_id IS NOT NULL
) t
WHERE rn = 1;

-- 2. DWD 订单明细事实宽表（去重 + 清洗异常金额 + 退化用户与商品维度）
CREATE TABLE IF NOT EXISTS dwd_trade_order_detail_inc (
    order_id        STRING,
    user_id         BIGINT,
    city_tier       STRING,
    age_group       STRING,
    sku_id          BIGINT,
    category_l1     STRING,
    brand_name      STRING,
    quantity        INT,
    order_amount    DECIMAL(12,2),
    discount_amount DECIMAL(12,2),
    pay_amount      DECIMAL(12,2),
    gross_profit    DECIMAL(12,2) COMMENT '预估毛利',
    order_status    STRING,
    channel         STRING,
    create_time     STRING,
    pay_time        STRING
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS ORC;

INSERT OVERWRITE TABLE dwd_trade_order_detail_inc PARTITION (dt = '${dt}', hr = '${hr}')
SELECT /*+ BROADCAST(s) */
    o.order_id,
    o.user_id,
    COALESCE(u.city_tier, 'UNKNOWN') AS city_tier,
    COALESCE(u.age_group, 'UNKNOWN') AS age_group,
    o.sku_id,
    COALESCE(s.category_l1, 'UNKNOWN') AS category_l1,
    COALESCE(s.brand_name, 'OTHER')    AS brand_name,
    o.quantity,
    o.order_amount,
    COALESCE(o.discount_amount, 0.00) AS discount_amount,
    o.pay_amount,
    ROUND(o.pay_amount - o.quantity * COALESCE(s.cost_price, 0), 2) AS gross_profit,
    o.order_status,
    o.channel,
    o.create_time,
    o.pay_time
FROM (
    -- 幂等去重：同一 order_id 保留最新记录，过滤负数金额和非法数量
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY create_time DESC) AS rn
    FROM ods_order_info_inc
    WHERE dt = '${dt}' AND hr = '${hr}'
      AND order_id IS NOT NULL
      AND quantity > 0
      AND order_amount >= 0
      AND pay_amount >= 0
) o
LEFT JOIN (
    SELECT user_id, city_tier, age_group
    FROM (
        SELECT user_id, city_tier, age_group,
               ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY update_time DESC) AS rn
        FROM ods_user_info_inc
        WHERE dt <= '${dt}'
    ) t WHERE rn = 1
) u ON o.user_id = u.user_id
LEFT JOIN dim_sku_full s
  ON o.sku_id = s.sku_id AND s.dt = '${dt}'
WHERE o.rn = 1;

-- 3. DWD 用户行为流量明细表（过滤爬虫流量与脏日志）
CREATE TABLE IF NOT EXISTS dwd_traffic_page_view_inc (
    log_id      STRING,
    session_id  STRING,
    user_id     BIGINT,
    sku_id      BIGINT,
    event_type  STRING,
    page_code   STRING,
    channel     STRING,
    stay_ms     INT,
    event_time  STRING
)
PARTITIONED BY (dt STRING, hr STRING)
STORED AS ORC;

INSERT OVERWRITE TABLE dwd_traffic_page_view_inc PARTITION (dt = '${dt}', hr = '${hr}')
SELECT
    log_id, session_id, user_id, sku_id, event_type, page_code, channel,
    CASE WHEN stay_ms < 0 OR stay_ms > 3600000 THEN 0 ELSE stay_ms END AS stay_ms,
    event_time
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY log_id ORDER BY event_time ASC) AS rn
    FROM ods_user_behavior_log_inc
    WHERE dt = '${dt}' AND hr = '${hr}'
      AND COALESCE(is_bot, 0) = 0
      AND session_id IS NOT NULL
) t
WHERE rn = 1;
