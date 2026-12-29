-- ============================================================================
-- ODS 层建表语句（Hive / Spark SQL）
-- 覆盖：用户、商品、订单、库存、流量日志五大源表，支持 dt/hr 小时级增量分区
-- ============================================================================

CREATE DATABASE IF NOT EXISTS ecom_dw;
USE ecom_dw;

-- 1. 原始用户信息表（增量分区）
CREATE EXTERNAL TABLE IF NOT EXISTS ods_user_info_inc (
    user_id        BIGINT    COMMENT '用户ID',
    user_name      STRING    COMMENT '脱敏用户名',
    gender         STRING    COMMENT '性别: M/F/U',
    age_group      STRING    COMMENT '年龄段',
    city_tier      STRING    COMMENT '城市线级: T1/T2/T3/T4',
    register_channel STRING  COMMENT '注册渠道',
    register_time  STRING    COMMENT '注册时间',
    update_time    STRING    COMMENT '更新时间'
)
COMMENT 'ODS层-用户增量表'
PARTITIONED BY (dt STRING COMMENT '业务日期 yyyy-MM-dd')
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');

-- 2. 原始商品与类目表（每日全量）
CREATE EXTERNAL TABLE IF NOT EXISTS ods_sku_info_full (
    sku_id         BIGINT        COMMENT 'SKU ID',
    sku_name       STRING        COMMENT '商品名称',
    category_l1    STRING        COMMENT '一级类目',
    category_l2    STRING        COMMENT '二级类目',
    brand_name     STRING        COMMENT '品牌名称',
    unit_price     DECIMAL(10,2) COMMENT '标价',
    cost_price     DECIMAL(10,2) COMMENT '成本价',
    safety_stock   INT           COMMENT '安全库存阈值'
)
COMMENT 'ODS层-商品全量表'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');

-- 3. 原始订单流水表（小时级增量分区，支撑 T+1 -> 小时级时效提升）
CREATE EXTERNAL TABLE IF NOT EXISTS ods_order_info_inc (
    order_id       STRING        COMMENT '订单ID',
    user_id        BIGINT        COMMENT '用户ID',
    sku_id         BIGINT        COMMENT 'SKU ID',
    quantity       INT           COMMENT '购买数量',
    order_amount   DECIMAL(12,2) COMMENT '订单应付金额',
    discount_amount DECIMAL(12,2) COMMENT '优惠金额',
    pay_amount     DECIMAL(12,2) COMMENT '实付金额',
    order_status   STRING        COMMENT '状态: CREATED/PAID/CANCELLED/REFUNDED',
    channel        STRING        COMMENT '下单渠道: APP/MINI_PROG/WEB/LIVE',
    create_time    STRING        COMMENT '下单时间 yyyy-MM-dd HH:mm:ss',
    pay_time       STRING        COMMENT '支付时间'
)
COMMENT 'ODS层-订单小时级增量表'
PARTITIONED BY (dt STRING, hr STRING COMMENT '小时 00-23')
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');

-- 4. 原始库存快照表（小时级）
CREATE EXTERNAL TABLE IF NOT EXISTS ods_sku_inventory_inc (
    sku_id         BIGINT COMMENT 'SKU ID',
    warehouse_code STRING COMMENT '仓库编码',
    available_qty  INT    COMMENT '可售库存',
    locked_qty     INT    COMMENT '锁定库存',
    snapshot_time  STRING COMMENT '快照时间'
)
COMMENT 'ODS层-库存小时级快照表'
PARTITIONED BY (dt STRING, hr STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');

-- 5. 原始用户行为埋点日志表（小时级增量）
CREATE EXTERNAL TABLE IF NOT EXISTS ods_user_behavior_log_inc (
    log_id         STRING COMMENT '日志唯一ID',
    session_id     STRING COMMENT '会话ID',
    user_id        BIGINT COMMENT '用户ID',
    sku_id         BIGINT COMMENT '浏览商品ID',
    event_type     STRING COMMENT '事件: VIEW/CLICK/CART/ORDER/PAY',
    page_code      STRING COMMENT '页面编码',
    channel        STRING COMMENT '流量渠道',
    stay_ms        INT    COMMENT '页面停留毫秒数',
    is_bot         TINYINT COMMENT '爬虫标记: 0正常 1异常',
    event_time     STRING COMMENT '事件时间戳'
)
COMMENT 'ODS层-用户行为埋点日志表'
PARTITIONED BY (dt STRING, hr STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');
