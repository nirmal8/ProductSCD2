from google.cloud import storage,bigquery
def write_to_staging(df,project,dataset,staging_table):
    df.select("product_id", "name", "category", "price", "supplier", "status","effective_start_date", "effective_end_date", "is_current").write \
      .format('bigquery') \
      .option('table',f"{project}.{dataset}.{staging_table}") \
      .option('temporaryGCSBucket','dataproc-test-bucket123') \
      .mode('overwrite') \
      .save()
def merge_scd2_bq(project,dataset,staging_table,target_table):
    key = "product_id"
    cols = ["name", "category", "price", "supplier", "status"]
    on = f"T.{key} = S.{key} and T.is_current"
    changes = " or ".join(f"T.{c}<>S.{c}" for c in cols)

    merge_sql = f"""
    merge `{project}.{dataset}.{target_table}` as T
    using `{project}.{dataset}.{staging_table}` as S
    on {on}
    when matched and {changes} then
    update set
    T.is_current = False,
    T.effective_end_date = S.effective_start_date
    """
    insert_query = f"""
    insert into `{project}.{dataset}.{target_table}` select * from `{project}.{dataset}.{staging_table}`
    """
    client = bigquery.Client(project = project)
    job = client.query(merge_sql)
    job.result()
    staging_job = client.query(insert_query)
    staging_job.result()
    print(f"Merge completed: {job.job_id}")
def archive_processed_csv(bucket_name:str,proc_date:str):
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    src= bucket.blob(f"products/input/products_{proc_date}.csv")
    dst_name = f"products/archive/products_{proc_date}.csv"
    bucket.copy_blob(src,bucket,dst_name)
    src.delete()
