import argparse
from datetime import datetime
import deequ_checks
import etl
import writer
import spark_builder
import sys
def main():
    p = argparse.ArgumentParser()
    p.add_argument('--date',help='date argument',required = False)
    args = p.parse_args()
    proc_date = args.date or datetime.utcnow().strftime("%Y_%m_%d")
    spark = spark_builder.get_spark("testing pyspark run")
    df = etl.read_daily_data(spark,"gs://spark-datasets-gdstest/products",proc_date)
    deequ_checks.run_quality_checks(spark, df)
    df2 = etl.sculpt_scd2(df,proc_date)
    writer.write_to_staging(df2, "de-practice-lab-512112", "product_dwh", "dim_products_staging")
    writer.merge_scd2_bq("de-practice-lab-512112", "product_dwh", "dim_products_staging","dim_products")
    writer.archive_processed_csv("spark-datasets-gdstest",proc_date)
    spark.stop()
    sys.exit(0)

if __name__ == "__main__":
    main()