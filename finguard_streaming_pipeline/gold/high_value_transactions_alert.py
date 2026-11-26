from pyspark import pipelines as dp           # framework de pipelines declarativos: os decoradores @dp.table criam as tabelas
from pyspark.sql.dataframe import DataFrame   # tipo de retorno da função (apenas para "tipar" o código, ajuda no autocomplete)
import pyspark.sql.functions as F             # F = apelido para funções do Spark SQL (ex.: current_timestamp)


# @dp.table transforma a função abaixo em uma STREAMING TABLE do pipeline.
# Como ela retorna um DataFrame de STREAMING (readStream), o Spark grava
# os dados de forma incremental: cada atualização processa só as mensagens novas.
@dp.table(
    name="finguard.gold.high_value_transactions_alert",      # nome 3 partes: catalogo.schema.tabela (sobrescreve o schema padrão do pipeline)
    comment="Alert details where transaction has been performed with value higher than what is configured by customer"  # documentação que aparece no Unity Catalog
)
def high_value_transactions_alert() -> DataFrame:

    transactions = spark.readStream.table("finguard.silver.transactions")

    # ------------------------------------------------------------------------
    # DIMENSÃO ESTÁTICA (clientes): spark.read (SEM "Stream") carrega a tabela
    # INTEIRA uma única vez, como um snapshot em memória, no início de cada
    # microbatch. Aqui não existe checkpoint nem incrementalidade — ela é
    # relida por completo a cada execução. Padrão de dimensão/conformação.
    # ------------------------------------------------------------------------
    customers = spark.read.table("finguard.silver.customers")

    # ------------------------------------------------------------------------
    # STREAM-STATIC JOIN: a cada microbatch, só as transações NOVAS fluem pelo
    # join, e cada uma é enriquecida com os atributos do cliente do snapshot.
    # É o equivalente a um PROCV: para cada linha da esquerda (transação),
    # busca a correspondência pela chave na direita (cliente).
    # Vantagem: join com lado estático NÃO cria estado no Spark Streaming —
    # dispensa watermark e não cresce o state store (diferente de stream-stream).
    # ------------------------------------------------------------------------
    joined_df = (transactions.join(customers, "customer_id", "left")
                    .filter(F.col("amount") > F.col("transaction_limit"))
                    .select(
                        F.concat_ws("-", F.lit("ALERT"), F.col("transaction_id")).alias("alert_id"),
                        F.lit("HIGH_VALUE_TRANSACTION").alias("alert_type"),
                        F.current_timestamp().alias("alert_ts"),
                        transactions.transaction_id,
                        transactions.customer_id,
                        F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias("customer_name"),
                        customers.email.alias("customer_email"),
                        transactions.amount.alias("transaction_amount"),
                        customers.transaction_limit,
                        transactions.currency,
                        transactions.merchant_name, 
                        transactions.merchant_category, 
                        transactions.transaction_type, 
                        transactions.payment_channel, 
                        transactions.city,
                        transactions.country,
                        transactions.is_international, 
                        transactions.transaction_timestamp,
                        transactions.status
                )
        )

    return joined_df




