"""
PySpark 离线数仓性能调优核心作业示例
核心优化策略：
1. 开启 Spark 3.x AQE（自适应查询执行）自动合并小分区与动态处理倾斜 Join
2. 维表 Broadcast Join 消除大表 Shuffle
3. 热点 SKU 聚合采用两阶段加盐（Salting 0~9）解决数据倾斜长尾问题
4. 动态分区覆写保障小时级任务重跑幂等性
"""

import argparse
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def create_tuned_spark_session(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .enableHiveSupport()
        # 开启 AQE 自适应执行与自动倾斜 Join 优化
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
        # 广播小表阈值调优（默认 10MB -> 64MB）
        .config("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))
        # Shuffle 并行度与压缩调优
        .config("spark.sql.shuffle.partitions", "128")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        # 动态分区覆写，确保小时级重跑幂等
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def build_dwd_order_wide_table(spark: SparkSession, dt: str, hr: str) -> None:
    """构建 DWD 订单明细宽表（清洗去重 + Broadcast Join 维度退化）"""
    ods_order = (
        spark.table("ecom_dw.ods_order_info_inc")
        .filter((F.col("dt") == dt) & (F.col("hr") == hr))
        .filter(
            F.col("order_id").isNotNull()
            & (F.col("quantity") > 0)
            & (F.col("order_amount") >= 0)
            & (F.col("pay_amount") >= 0)
        )
    )

    # 窗口函数按 order_id 幂等去重
    dedup_win = Window.partitionBy("order_id").orderBy(F.col("create_time").desc())
    order_clean = (
        ods_order.withColumn("rn", F.row_number().over(dedup_win))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    dim_sku = spark.table("ecom_dw.dim_sku_full").filter(F.col("dt") == dt)
    dim_user = (
        spark.table("ecom_dw.ods_user_info_inc")
        .filter(F.col("dt") <= dt)
        .select("user_id", "city_tier", "age_group")
        .dropDuplicates(["user_id"])
    )

    # 小表显式广播 Join，消除 Shuffle 开销
    dwd_order = (
        order_clean.alias("o")
        .join(F.broadcast(dim_sku).alias("s"), F.col("o.sku_id") == F.col("s.sku_id"), "left")
        .join(dim_user.alias("u"), F.col("o.user_id") == F.col("u.user_id"), "left")
        .select(
            F.col("o.order_id"),
            F.col("o.user_id"),
            F.coalesce(F.col("u.city_tier"), F.lit("UNKNOWN")).alias("city_tier"),
            F.coalesce(F.col("u.age_group"), F.lit("UNKNOWN")).alias("age_group"),
            F.col("o.sku_id"),
            F.coalesce(F.col("s.category_l1"), F.lit("UNKNOWN")).alias("category_l1"),
            F.coalesce(F.col("s.brand_name"), F.lit("OTHER")).alias("brand_name"),
            F.col("o.quantity"),
            F.col("o.order_amount"),
            F.coalesce(F.col("o.discount_amount"), F.lit(0.0)).alias("discount_amount"),
            F.col("o.pay_amount"),
            F.round(F.col("o.pay_amount") - F.col("o.quantity") * F.coalesce(F.col("s.cost_price"), F.lit(0.0)), 2)
            .alias("gross_profit"),
            F.col("o.order_status"),
            F.col("o.channel"),
            F.col("o.create_time"),
            F.col("o.pay_time"),
            F.lit(dt).alias("dt"),
            F.lit(hr).alias("hr"),
        )
    )

    # 合并输出小文件，动态覆写对应 (dt, hr) 分区
    dwd_order.coalesce(8).write.mode("overwrite").insertInto("ecom_dw.dwd_trade_order_detail_inc")


def aggregate_sku_sales_with_salting(spark: SparkSession, dt: str, salt_buckets: int = 10) -> None:
    """
    针对大促爆款 SKU 聚合数据倾斜的两阶段加盐聚合（Salting）：
    Stage 1: 为 sku_id 拼接随机盐前缀 (0 ~ salt_buckets-1) 进行局部预聚合，打散热点 Task
    Stage 2: 去掉盐前缀进行全局二次汇总，彻底消除单个 Reduce Task 长尾卡死
    """
    dwd_df = (
        spark.table("ecom_dw.dwd_trade_order_detail_inc")
        .filter((F.col("dt") == dt) & (F.col("order_status") == "PAID"))
    )

    # Stage 1: 加盐局部聚合
    stage1 = (
        dwd_df.withColumn("salt", (F.rand() * salt_buckets).cast("int"))
        .groupBy("sku_id", "salt", "category_l1", "brand_name")
        .agg(
            F.sum("quantity").alias("part_qty"),
            F.sum("pay_amount").alias("part_gmv"),
        )
    )

    # Stage 2: 去盐全局汇总
    stage2 = (
        stage1.groupBy("sku_id", "category_l1", "brand_name")
        .agg(
            F.sum("part_qty").alias("sales_qty_1d"),
            F.round(F.sum("part_gmv"), 2).alias("gmv_1d"),
            F.lit(0).alias("refund_cnt_1d"),
            F.lit(0.0).alias("refund_rate_1d"),
        )
        .withColumn("dt", F.lit(dt))
    )

    stage2.coalesce(4).write.mode("overwrite").insertInto("ecom_dw.dws_trade_sku_sales_1d")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tuned Spark Offline DW ETL Job")
    parser.add_argument("--dt", required=True, help="Business date yyyy-MM-dd")
    parser.add_argument("--hr", required=True, help="Hour 00-23")
    args = parser.parse_args()

    spark_session = create_tuned_spark_session(f"ecom_dw_etl_{args.dt}_{args.hr}")
    try:
        build_dwd_order_wide_table(spark_session, args.dt, args.hr)
        aggregate_sku_sales_with_salting(spark_session, args.dt)
    finally:
        spark_session.stop()
