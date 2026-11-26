from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F

# Decorador @dp.table: transforma a função abaixo em um DATASET do pipeline.
# Como a função retorna um DataFrame STREAMING, o resultado é uma STREAMING TABLE
# (tabela que cresce incrementalmente a cada novo dado no source).
# name="finguard.bronze.fraud_watchlist" define onde a tabela será publicada no Unity Catalog.
@dp.table(
    name="finguard.bronze.fraud_watchlist"
    ,comment="Fraud watchlist raw stream data ingested by auto loader"
)
def fraud_watchlist_bronze() -> DataFrame:

    # ---- INGESTÃO (camada BRONZE) -------------------------------------------
    # Auto Loader (formato "cloudFiles"): ingere arquivos continuamente de um
    # diretório. Ele monitora o caminho e processa APENAS os arquivos novos a
    # cada execução, guardando o progresso em checkpoints — nada é lido duas vezes.
    # cloudFiles.format=json: os arquivos de entrada são JSON.
    # cloudFiles.inferColumnTypes=true: o Spark deduz os tipos (data, número etc.)
    # em vez de tratar tudo como texto.
    streaming_df=(spark.readStream
              .format("cloudFiles")
              .option("cloudFiles.format", "json")
              .option("cloudFiles.inferColumnTypes","true")
              .load("/Volumes/finguard/source/fraud_watchlist/source_data/")
    )

    parsed_streaming_df=streaming_df.select(
    F.col("watchlist_id"),
    F.col("watch_type"),
    F.col("entity_id"),
    F.col("risk_level"),
    F.col("action"),
    F.col("reason_code"),
    F.col("reason_description"),
    F.col("status"),
    F.col("effective_from"),
    F.col("reported_by"),
    F.col("reported_source"),
    F.col("country"),
    F.col("city"),
    F.col("_rescued_data"),
    F.col("_metadata.file_path").alias("source_file"),
    F.current_timestamp().alias("ingestion_timestamp")
    )

    # O DataFrame retornado é o conteúdo da streaming table.
    # A cada update do pipeline, o Auto Loader lê os arquivos novos e 
    # o resultado é ACUMULADO (append) na tabela finguard.bronze.fraud_watchlist.
    return parsed_streaming_df