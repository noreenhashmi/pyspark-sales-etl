"""PySpark sales ETL: clean raw sales data and build daily aggregates."""
import argparse
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

def clean_sales(df):
    df = (df.withColumn("order_date", F.to_date("order_date"))
            .withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unit_price", F.col("unit_price").cast("double"))
            .withColumn("category", F.trim(F.lower(F.col("category"))))
            .filter(F.col("order_id").isNotNull() & (F.col("quantity") > 0) & (F.col("unit_price") >= 0)))
    w = Window.partitionBy("order_id").orderBy(F.col("order_date").desc())
    df = df.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")
    return df.withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))

def daily_aggregate(df):
    return (df.groupBy("order_date", "category")
              .agg(F.count("order_id").alias("orders"),
                   F.sum("quantity").alias("units_sold"),
                   F.round(F.sum("revenue"), 2).alias("total_revenue"))
              .orderBy("order_date", "category"))

def main():
    p = argparse.ArgumentParser(); p.add_argument("--input", required=True); p.add_argument("--output", required=True)
    a = p.parse_args()
    spark = SparkSession.builder.appName("sales-etl").getOrCreate()
    result = daily_aggregate(clean_sales(spark.read.csv(a.input, header=True, inferSchema=True)))
    result.write.mode("overwrite").partitionBy("order_date").parquet(a.output)
    spark.stop()

if __name__ == "__main__":
    main()
