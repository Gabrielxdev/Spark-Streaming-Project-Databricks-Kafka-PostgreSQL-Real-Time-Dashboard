from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F

# Decorador @dp.table: transforma a função abaixo em um DATASET do pipeline.
# Como a função retorna um DataFrame STREAMING, o resultado é uma STREAMING TABLE
# (tabela que cresce incrementalmente a cada novo dado no source).
# name="finguard.bronze.fraud_watchlist" define onde a tabela será publicada no Unity Catalog.
@dp.table(
    name="finguard.silver.fraud_watchlist"
    ,comment="Fraud watchlist raw stream data ingested by auto loader"
)
def fraud_watchlist_silver() -> DataFrame:

    bronze_df=(spark.readStream.table("finguard.bronze.fraud_watchlist"))

    cleaned_df=bronze_df.select(
    F.upper(F.col("watchlist_id")).alias("watchlist_id"),
    F.col("watch_type"),
    F.upper(F.col("entity_id")).alias("entity_id"),
    F.upper(F.col("risk_level")).alias("risk_level"),
    F.upper(F.col("action")).alias("action"),
    F.col("reason_code"),
    F.col("reason_description"),
    F.col("status"),
    F.to_timestamp(F.col("effective_from"), "dd-MMM-yyyy HH:mm:ss").alias("effective_from"),
    F.col("reported_by"),
    F.col("reported_source"), 
    F.col("country"),
    F.col("city"),
    F.col("source_file").alias("source_file"),
    F.col("ingestion_timestamp").alias("bronze_ingestion_timestamp"), 
    F.current_timestamp().alias("silver_ingestion_timestamp")
    )

    # O DataFrame retornado é o conteúdo da streaming table.
    # A cada update do pipeline, o Auto Loader lê os arquivos novos e 
    # o resultado é ACUMULADO (append) na tabela finguard.bronze.fraud_watchlist.
    return cleaned_df