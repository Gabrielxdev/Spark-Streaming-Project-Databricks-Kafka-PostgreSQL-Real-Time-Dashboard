from pyspark import pipelines as dp           # framework de pipelines declarativos: os decoradores @dp.table criam as tabelas
from pyspark.sql.dataframe import DataFrame   # tipo de retorno da função (apenas para "tipar" o código, ajuda no autocomplete)
import json                                    # usado para converter o JSON de conexão (string) em dicionário Python
from pyspark.sql.functions import col         # col() serve para referenciar colunas de um DataFrame
import pyspark.sql.functions as F             # F = apelido para funções do Spark SQL (ex.: current_timestamp)

# ============================================================================
# DEFINIÇÃO DA TABELA BRONZE (camada bruta da arquitetura medalhão)
# ============================================================================
# @dp.table transforma a função abaixo em uma STREAMING TABLE do pipeline.
# Como ela retorna um DataFrame de STREAMING (readStream), o Spark grava
# os dados de forma incremental: cada atualização processa só as mensagens novas.
@dp.table(
    name="finguard.bronze.transactions",      # nome 3 partes: catalogo.schema.tabela (sobrescreve o schema padrão do pipeline)
    comment="Transactions raw stream data ingested by kafka"  # documentação que aparece no Unity Catalog
)
def transactions_bronze() -> DataFrame: 
    
    # ------------------------------------------------------------------------
    # ETAPA 1 — BUSCAR AS CREDENCIAIS DO KAFKA (de forma segura)
    # ------------------------------------------------------------------------
    # dbutils.secrets.get lê um SECRETO do Databricks (nunca fica visível no código,
    # nem nos logs — aparece como [REDACTED]). O secret é um JSON com todos os
    # dados de conexão, então fazemos: string JSON -> dicionário Python.
    kafka_connection_json=dbutils.secrets.get(scope="finguard-scope", key="kafka_connection_details")
    kafka_config=json.loads(kafka_connection_json)   # agora kafka_config é um dicionário: {'bootstrap_servers': ..., 'api_key': ...}
    bootstrap_servers=kafka_config['bootstrap_servers']  # endereço do cluster Kafka (ex.: 'pkc-xxxx.eastus.azure.confluent.cloud:9092')
    api_key =  kafka_config['api_key']                   # usuário da API do Kafka (Confluent Cloud)
    api_secret = kafka_config['api_secret']              # senha da API — vem do secret, nunca hardcoded
    topic = kafka_config['topic']                         # tópico Kafka a consumir (ex.: credit_card_transactions)

    # ------------------------------------------------------------------------
    # ETAPA 2 — MONTAR A STRING DE AUTENTICAÇÃO (JAAS)
    # ------------------------------------------------------------------------
    # JAAS é o formato padrão Java de configurar login. O Kafka do Databricks é
    # "shaded" (empacotado com prefixo próprio para evitar conflitos), por isso a
    # classe começa com 'kafkashaded.' — usar 'org.apache.kafka...' direto dá erro.
    # As chaves {api_key} e {api_secret} são preenchidas pelo f-string.
    jaas_config = f'''
    kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{api_key}" password="{api_secret}";
    '''
    # ------------------------------------------------------------------------
    # ETAPA 3 — CRIAR O STREAM (ler o Kafka continuamente)
    # ------------------------------------------------------------------------
    # spark.readStream = leitura em STREAMING (dados chegam sem parar).
    # .format('kafka') = usa o conector Kafka do Spark.
    # Cada .option(...) configura uma parte da conexão.
    streaming_df = (spark.readStream.format('kafka')               # 1. fonte de dados = conector Kafka
        .option('kafka.bootstrap.servers', bootstrap_servers)      # 2. endereço(s) do cluster Kafka (Confluent Cloud)
        .option('subscribe', topic)                                # 3. tópico a escutar continuamente (credit_card_transactions)
        .option('kafka.security.protocol', 'SASL_SSL')             # 4. segurança: autenticação (SASL) + criptografia (SSL/TLS)
        .option('kafka.sasl.mechanism', 'PLAIN')                   # 5. mecanismo de autenticação: usuário + senha (protegido pelo SSL)
        .option('kafka.sasl.jaas.config', jaas_config)             # 6. credenciais (JAAS montado na Etapa 2)
        .option('startingOffsets', 'earliest')                     # 7. ponto de PARTIDA do stream:
                                                                    #     'earliest' = processa o histórico existente antes das mensagens novas
                                                                    #     'latest'   = ignora o histórico e processa só o que chegar DEPOIS de agora
                                                                    #     (depois do 1º checkpoint, o Spark gerencia os offsets e ignora esta opção)
        .load())                                                  # .load() executa a leitura e devolve o DataFrame
    # Neste ponto streaming_df tem as colunas CRUAS do Kafka:
    # key (binário), value (binário), topic, partition, offset, timestamp, timestampType
    
    # ------------------------------------------------------------------------
    # ETAPA 4 — SELECIONAR E CONVERTER AS COLUNAS ÚTEIS
    # ------------------------------------------------------------------------
    # O Kafka entrega key e value como BINÁRIO (bytes). Como o payload é JSON
    # em texto, fazemos cast para string. As outras colunas já vêm prontas.
    # O select devolve um DataFrame "pratinho" para gravar na tabela bronze.
    parsed_streaming_df = streaming_df.select(
        col("key").cast("string"),        # chave da mensagem: bytes -> string (identifica a transação; vem do produtor)
        col("value").cast("string"),      # conteúdo da mensagem: bytes -> string (o payload JSON da transação)
        col("topic"),                     # já vem como string — não precisa de cast
        col("partition"),                 # nº da partição de origem (int) — o Kafka divide o tópico em partições para paralelismo
        col("offset"),                    # posição da mensagem na partição (int/long) — funciona como um "ID sequencial" da mensagem
        col("timestamp"),                 # quando a mensagem foi gravada no Kafka (timestamp)
        col("timestampType"),              # tipo do timestamp: 0 = createTime (definida pelo produtor),
                                        #                    1 = logAppendTime (definida pelo broker ao gravar)
        F.current_timestamp().alias("ingest_timestamp")  # coluna NOVA: hora exata em que o pipeline processou a linha (útil para auditoria)
    )

    # O return entrega o DataFrame final. O pipeline se encarrega de GRAVAR
    # tudo isso na tabela finguard.bronze.transactions — sem INSERT, sem save.
    return parsed_streaming_df




