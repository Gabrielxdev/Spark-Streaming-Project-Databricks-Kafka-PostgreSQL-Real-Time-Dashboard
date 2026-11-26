from pyspark import pipelines as dp           # framework de pipelines declarativos: os decoradores @dp.table criam as tabelas
from pyspark.sql.dataframe import DataFrame   # tipo de retorno da função (apenas para "tipar" o código, ajuda no autocomplete)
import json                                    # usado para converter o JSON de conexão (string) em dicionário Python
from pyspark.sql.functions import col         # col() serve para referenciar colunas de um DataFrame
from pyspark.sql.types import (                # tipos usados para montar o schema como StructType/StructField
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    BooleanType,
)
import pyspark.sql.functions as F             # F = apelido para funções do Spark SQL (ex.: current_timestamp)

# ============================================================================
# DEFINIÇÃO DA TABELA BRONZE (camada bruta da arquitetura medalhão)
# ============================================================================
# @dp.table transforma a função abaixo em uma STREAMING TABLE do pipeline.
# Como ela retorna um DataFrame de STREAMING (readStream), o Spark grava
# os dados de forma incremental: cada atualização processa só as mensagens novas.
@dp.table(
    name="finguard.silver.transactions",      # nome 3 partes: catalogo.schema.tabela (sobrescreve o schema padrão do pipeline)
    comment="Parsed and cleaned transactions data"  # documentação que aparece no Unity Catalog
)

@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_card_number", "card_number IS NOT NULL")
@dp.expect_or_drop("valid_merchant_id", "merchant_id IS NOT NULL")
@dp.expect("valid_amount", "amount > 0")
def transactions_silver() -> DataFrame: 
    bronze_df = spark.readStream.table("finguard.bronze.transactions")

    # Schema definido como StructType com StructFields, derivado do JSON de exemplo
    schema = StructType([
        StructField("transaction_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("card_number", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("payment_channel", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("transaction_timestamp", TimestampType(), True),
        StructField("is_international", BooleanType(), True),
        StructField("status", StringType(), True),
    ])

    # 1º select: converte o texto JSON em struct e prepara os metadados do Kafka
    transformed_df = bronze_df.select(
        # A coluna "value" do bronze contém cada mensagem do Kafka como STRING
        # (ex.: '{"transaction_id": "T1", ...}' — todo o JSON em uma coluna só).
        # O from_json faz o inverso do to_json: transforma esse texto de volta
        # em um STRUCT tipado, usando o schema definido acima. O .alias("data")
        # dá o nome "data" a esse struct — resultado: UMA coluna aninhada
        # data: struct<transaction_id, customer_id, ...> (campos ainda agrupados).
        F.from_json(col("value"), schema).alias("data"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("ingest_timestamp").alias("bronze_ingestion_timestamp")
    # 2º select: abre o struct "data" em colunas individuais
    ).select(
        # O "data.*" espalha cada campo do struct como uma coluna própria do
        # DataFrame: em vez de uma coluna data (struct), ganhamos as colunas
        # transaction_id, customer_id, amount, etc. soltas e individualmente
        # acessíveis. É o padrão JSON -> struct -> colunas.
        F.col("data.*"),
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
        F.col("bronze_ingestion_timestamp"),
        F.current_timestamp().alias("silver_ingestion_timestamp")
    )

    # O transformed_df JÁ está pronto: o 2º select acima abriu o struct "data"
    # em colunas individuais (o struct "data" não existe mais neste ponto).
    # Tentar outro "data.*" aqui daria CANNOT_RESOLVE_STAR_EXPAND, além de
    # descartar os metadados do Kafka. Devolvemos o DataFrame completo:
    # campos da transação + metadados Kafka + timestamps de ingestão.
    return transformed_df