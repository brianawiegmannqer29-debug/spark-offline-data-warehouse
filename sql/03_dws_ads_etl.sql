-- ============================================================================
-- DWS 轻度汇总层 & ADS 应用指标层 ETL
-- 产出：用户/商品/流量主题域轻度汇总宽表 + 小时级 GMV / 转化漏斗 / 库存预警指标
-- ============================================================================

USE ecom_dw;

-- ----------------------------------------------------------------------------
-- DWS 1: 用户粒度交易汇总宽表（1日）
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dws_trade_user_order_1d (
    user_id           BIGINT,
    city_tier         STRING,
    order_cnt_1d      BIGINT,
    paid_order_cnt_1d BIGINT,
    gmv_1d            DECIMAL(14,2),
    gross_profit_1d   DECIMAL(14,2),
    avg_order_value   DECIMAL(12,2)
)
PARTITIONED BY (dt STRING)
STORED AS ORC;

INSERT OVERWRITE TABLE dws_trade_user_order_1d PARTITION (dt = '${dt}')
SELECT
    user_id,
    MAX(city_tier) AS city_tier,
    COUNT(DISTINCT order_id) AS order_cnt_1d,
    COUNT(DISTINCT CASE WHEN order_status = 'PAID' THEN order_id END) AS paid_order_cnt_1d,
    ROUND(SUM(CASE WHEN order_status = 'PAID' THEN pay_amount ELSE 0 END), 2) AS gmv_1d,
    ROUND(SUM(CASE WHEN order_status = 'PAID' THEN gross_profit ELSE 0 END), 2) AS gross_profit_1d,
    ROUND(
        SUM(CASE WHEN order_status = 'PAID' THEN pay_amount ELSE 0 END) /
        NULLIF(COUNT(DISTINCT CASE WHEN order_status = 'PAID' THEN order_id END), 0), 2
    ) AS avg_order_value
FROM dwd_trade_order_detail_inc
WHERE dt = '${dt}'
GROUP BY user_id;

-- ----------------------------------------------------------------------------
-- DWS 2: 商品粒度销售汇总宽表（1日）
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dws_trade_sku_sales_1d (
    sku_id         BIGINT,
    category_l1    STRING,
    brand_name     STRING,
    sales_qty_1d   BIGINT,
    gmv_1d         DECIMAL(14,2),
    refund_cnt_1d  BIGINT,
    refund_rate_1d DECIMAL(6,4)
)
PARTITIONED BY (dt STRING)
STORED AS ORC;

INSERT OVERWRITE TABLE dws_trade_sku_sales_1d PARTITION (dt = '${dt}')
SELECT
    sku_id,
    MAX(category_l1) AS category_l1,
    MAX(brand_name)  AS brand_name,
    SUM(CASE WHEN order_status = 'PAID' THEN quantity ELSE 0 END) AS sales_qty_1d,
    ROUND(SUM(CASE WHEN order_status = 'PAID' THEN pay_amount ELSE 0 END), 2) AS gmv_1d,
    COUNT(DISTINCT CASE WHEN order_status = 'REFUNDED' THEN order_id END) AS refund_cnt_1d,
    ROUND(
        COUNT(DISTINCT CASE WHEN order_status = 'REFUNDED' THEN order_id END) /
        NULLIF(COUNT(DISTINCT order_id), 0), 4
    ) AS refund_rate_1d
FROM dwd_trade_order_detail_inc
WHERE dt = '${dt}'
GROUP BY sku_id;

-- ----------------------------------------------------------------------------
-- ADS 1: 小时级 GMV 经营监控报表（T+1 -> 小时级核心交付物）
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ads_trade_gmv_hourly (
    dt             STRING,
    hr             STRING,
    channel        STRING,
    paid_user_cnt  BIGINT,
    paid_order_cnt BIGINT,
    gmv            DECIMAL(14,2),
    aov            DECIMAL(12,2) COMMENT '客单价'
)
STORED AS ORC;

INSERT OVERWRITE TABLE ads_trade_gmv_hourly
SELECT
    dt,
    hr,
    channel,
    COUNT(DISTINCT CASE WHEN order_status = 'PAID' THEN user_id END) AS paid_user_cnt,
    COUNT(DISTINCT CASE WHEN order_status = 'PAID' THEN order_id END) AS paid_order_cnt,
    ROUND(SUM(CASE WHEN order_status = 'PAID' THEN pay_amount ELSE 0 END), 2) AS gmv,
    ROUND(
        SUM(CASE WHEN order_status = 'PAID' THEN pay_amount ELSE 0 END) /
        NULLIF(COUNT(DISTINCT CASE WHEN order_status = 'PAID' THEN order_id END), 0), 2
    ) AS aov
FROM dwd_trade_order_detail_inc
WHERE dt = '${dt}'
GROUP BY dt, hr, channel;

-- ----------------------------------------------------------------------------
-- ADS 2: 全链路流量转化漏斗表（日粒度）
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ads_traffic_funnel_1d (
    dt             STRING,
    channel        STRING,
    view_uv        BIGINT,
    click_uv       BIGINT,
    cart_uv        BIGINT,
    order_uv       BIGINT,
    pay_uv         BIGINT,
    view_to_pay_rate DECIMAL(6,4)
)
STORED AS ORC;

INSERT OVERWRITE TABLE ads_traffic_funnel_1d
SELECT
    dt,
    channel,
    COUNT(DISTINCT CASE WHEN event_type = 'VIEW'  THEN user_id END) AS view_uv,
    COUNT(DISTINCT CASE WHEN event_type = 'CLICK' THEN user_id END) AS click_uv,
    COUNT(DISTINCT CASE WHEN event_type = 'CART'  THEN user_id END) AS cart_uv,
    COUNT(DISTINCT CASE WHEN event_type = 'ORDER' THEN user_id END) AS order_uv,
    COUNT(DISTINCT CASE WHEN event_type = 'PAY'   THEN user_id END) AS pay_uv,
    ROUND(
        COUNT(DISTINCT CASE WHEN event_type = 'PAY' THEN user_id END) /
        NULLIF(COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN user_id END), 0), 4
    ) AS view_to_pay_rate
FROM dwd_traffic_page_view_inc
WHERE dt = '${dt}'
GROUP BY dt, channel;
