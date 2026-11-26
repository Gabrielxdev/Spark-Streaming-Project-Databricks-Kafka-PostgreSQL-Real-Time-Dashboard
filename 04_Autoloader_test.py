# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# =============================================================================
# TESTE DO AUTO LOADER — ler os JSONs de watchlist e levar à tabela bronze
# =============================================================================
# Caminho da pasta-fonte: o MESMO Volume onde o notebook
# "fraud_watchlist_data_generator" grava os arquivos JSON (um por registro).
source_path='/Volumes/finguard/source/fraud_watchlist/source_data/'

# COMMAND ----------

# Listar o que já existe na pasta-fonte NESTE momento.
# dbutils.fs.ls devolve nome, caminho, tamanho (bytes) e data de modificação
# de cada arquivo — uma "espiada" na fonte antes de começar a ingestão.
# (Se a lista estiver vazia, o gerador ainda não gravou nenhum JSON.)
dbutils.fs.ls(source_path)

# COMMAND ----------

# =============================================================================
# 1. DEFINIR A FONTE DE DADOS — Auto Loader (spark.readStream)
# =============================================================================
# spark.readStream monta uma LEITURA EM STREAMING: um "olho" monitorando a
# pasta, pronto para processar cada arquivo novo que cair nela.
# .format("cloudFiles") = AUTO LOADER, o mecanismo do Databricks que:
#   - processa automaticamente só os arquivos NOVOS (nunca reprocessa antigos);
#   - deduz sozinho o schema dos JSONs na primeira execução.
input_stream=(spark.readStream
              # "cloudFiles" ativa o modo Auto Loader (arquivos chegando em pasta)
              .format("cloudFiles")
              # os arquivos dessa pasta estão no formato JSON
              .option("cloudFiles.format", "json")
              # pasta onde o Auto Loader SALVA o schema que deduziu, para
              # lembrar nas próximas execuções (e detectar mudanças de colunas)
              .option("cloudFiles.schemaLocation", "/Volumes/finguard/source/fraud_watchlist/schema/")
              # inferColumnTypes=true: tenta adivinhar os tipos (número, data...)
              # em vez de tratar todas as colunas como texto/string
              .option("cloudFiles.inferColumnTypes","true")
              # .load() aponta qual pasta monitorar — ATENÇÃO: não lê nada ainda!
              # Só monta a "receita" da leitura (Spark é preguiçoso: executa depois)
              .load(source_path)
)


# COMMAND ----------

# =============================================================================
# 2. TRANSFORMAÇÃO leve — enriquecer cada registro com colunas de auditoria
# =============================================================================
from pyspark.sql import functions as F  # biblioteca de funções do Spark (F.col, F.current_timestamp, ...)

# Ainda é streaming: o select é aplicado a cada micro-batch que chegar.
tranformed_df=input_stream.select(
    # "*" = mantém TODAS as colunas originais do JSON
    # (watchlist_id, entity_id, risk_level, action, ...)
    "*",
    # _metadata é uma coluna ESPECIAL do streaming com informações sobre o
    # arquivo lido; aqui extraímos o caminho do arquivo de origem de cada
    # registro — auditoria: dá pra saber de qual JSON aquele dado veio
    F.col("_metadata.file_path").alias("file_path"),
    # carimbo (timestamp) de QUANDO o dado foi processado no Databricks
    F.current_timestamp().alias("ingestion_timestamp")
)

# COMMAND ----------

# =============================================================================
# 3. GRAVAR NA TABELA DELTA — a camada BRONZE do medallion
# =============================================================================
# writeStream define COMO e PARA ONDE o streaming é gravado.
# ATENÇÃO: é só AQUI, ao gravar, que a leitura realmente executa.
streaming_query=(tranformed_df.writeStream
              .format("delta")  # grava como tabela Delta (formato do lakehouse)
              # outputMode "Append": só ADICIONA linhas novas à tabela,
              # nunca apaga/reescreve o que já está lá
              .outputMode("Append")
              # CHECKPOINT = o "caderno de anotações" do streaming: guarda até
              # qual arquivo já foi processado. É ele que garante que numa nova
              # execução só os arquivos NOVOS sejam lidos (sem duplicar dados)
              .option("checkpointLocation", "/Volumes/finguard/source/fraud_watchlist/checkpoint/")
              # trigger availableNow=True: em vez de rodar eternamente como
              # streaming "de verdade", processa tudo o que já chegou e PARA
              # (modo "lote incremental" — perfeito para teste com trigger único)
              .trigger(availableNow=True)
              # destino: tabela da camada bronze, registrada no Unity Catalog
              .toTable("finguard.bronze.fraud_watchlist_batch_test")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Conferir o resultado: ver as linhas gravadas na tabela de TESTE do bronze
# MAGIC -- (com as colunas de auditoria file_path e ingestion_timestamp)
# MAGIC select * from finguard.bronze.fraud_watchlist_batch_test