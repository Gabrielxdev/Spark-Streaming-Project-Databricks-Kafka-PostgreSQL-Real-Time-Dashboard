
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F


@dp.table(
name="finguard.gold.fraud_card_alert"
,comment="Alert details where transaciton has been performed with value higher than what is configured by customer"
)
def fraud_card_alert() -> DataFrame:
    # Lê a tabela SILVER de transações em MODO STREAMING (incremental):
    # cada atualização processa apenas as transações novas que chegaram
    transactions=spark.readStream.table("finguard.silver.transactions")
    # Lê a lista de vigilância de fraude (fraud_watchlist) também em streaming
    fraud_watchlist=spark.readStream.table("finguard.silver.fraud_watchlist")

    # Lê os clientes em MODO BATCH (leitura completa da tabela): clientes mudam pouco,
    # então leitura em lote é suficiente (e mais simples) aqui
    customers=spark.read.table("finguard.silver.customers")

    # ================= WATERMARK (marca d'água) =================
    # O QUE É: quando unimos DUAS tabelas de streaming (join), o Spark precisa
    # guardar na memória ("estado") cada linha recebida, esperando chegar sua
    # correspondência na OUTRA tabela.
    #
    # O PROBLEMA: sem regra de expiração, o Spark guardaria as linhas PARA SEMPRE,
    # "será que uma transação com este cartão vai chegar ainda?".
    # A memória encheria e o pipeline falharia.
    #
    # A SOLUÇÃO: o watermark é um PRAZO DE VALIDADE para esse estado.
    # "5 minutes" significa:
    #   - o Spark observa a MAIS RECENTE transação vista até agora
    #   - qualquer linha guardada a mais de 5 minutos atrás dessa é DESCARTADA
    #     (chegou tarde demais, não vale mais a pena esperar correspondência)
    #
    # ANALOGIA: um restaurante anota os pedidos numa lista e vai riscando os
    # itens à medida que a cozinha entrega. O watermark é a regra "se um pedido
    # tiver mais de 5 minutos sem novidade, tira da lista" — a lista nunca cresce
    # indefinidamente.
    #
    # AQUI: as transações são ordenadas por transaction_timestamp
    transactions_with_watermark=transactions.withWatermark("transaction_timestamp", "5 minutes")
    # E a watchlist é ordenada por effective_from (quando o item entrou na lista).
    # AMBOS os lados do join precisam de watermark — é assim que o Spark calcula
    # quando uma correspondência não vai mais acontecer
    fraud_watchlist_with_watermark=fraud_watchlist.withWatermark("effective_from", "5 minutes")

    # Cria os ALERTAS DE FRAUDE cruzando transações com a lista de vigilância
    fraud_detected=(
            # 1º JOIN (inner): cruza transações com a watchlist.
            # "inner" = só gera resultado quando a transação TEM correspondência:
            # ou seja, transações cujo cartão está na lista de fraude
            transactions_with_watermark.join(
                    fraud_watchlist_with_watermark,
                    # Condição: o número do CARTÃO da transação é igual
                    # ao entity_id (entidade monitorada) na watchlist
                    transactions_with_watermark.card_number==fraud_watchlist_with_watermark.entity_id,
                    "inner"
            # 2º JOIN (left): busca os dados do CLIENTE da transação.
            # "left" = mantém TODOS os matches de fraude mesmo se o cliente
            # não for encontrado (as colunas de cliente ficam NULL)
            ).join(
                customers,
                transactions_with_watermark.customer_id==customers.customer_id,
                "left"
            # select: escolhe e renomeia as colunas do resultado final
            ).select(
                
                # ===== Identificação do alerta =====
            # alert_id: monta um ID único concatenando "FRAUD-<id_transação>-<id_watchlist>"
            # (ex.: "FRAUD-12345-987")
            F.concat_ws("-", F.lit("FRAUD"), F.col("transaction_id"), F.col("watchlist_id")).alias("alert_id"),
            # Tipo fixo do alerta — todas as linhas geradas por esta regra
            F.lit("FRAUD_WATCHLIST_MATCH").alias("alert_type"),
            # Momento em que o alerta foi gerado (hora atual do processamento)
            F.current_timestamp().alias("alert_timestamp"),
            
            # ===== Dados da transação =====
            transactions_with_watermark.transaction_id,
            transactions_with_watermark.customer_id,
            # E-mail do cliente (buscado no 2º join; NULL se não achar)
            customers.email.alias("customer_email"),
            # Nome completo: concatena primeiro + último nome com espaço
            F.concat_ws(" ", customers.first_name, customers.last_name).alias("customer_name"),
            transactions_with_watermark.card_number,
            transactions_with_watermark.amount,
            transactions_with_watermark.currency,
            transactions_with_watermark.merchant_id,
            transactions_with_watermark.merchant_name,
            transactions_with_watermark.merchant_category,
            transactions_with_watermark.transaction_type,
            transactions_with_watermark.payment_channel,
            transactions_with_watermark.device_id,
            # Cidade/país renomeados para deixar claro que são DA TRANSAÇÃO
            # (a watchlist também tem colunas city/country — por isso o alias)
            transactions_with_watermark.city.alias("transaction_city"),
            transactions_with_watermark.country.alias("transaction_country"),
            transactions_with_watermark.transaction_timestamp,
            transactions_with_watermark.is_international,
            transactions_with_watermark.status.alias("transaction_status"),
            
            # ===== Dados da vigilância de fraude (watchlist) =====
            # Colunas vindas do 1º join com a fraud_watchlist
            F.col("watchlist_id"),
            F.col("watch_type"),
            F.col("risk_level"),
            F.col("action"),
            F.col("reason_code"),
            F.col("reason_description"),
            # effective_from renomeado para não confundir com a marca d'água
            F.col("effective_from").alias("watchlist_effective_from"),
            F.col("reported_by"),
            F.col("reported_source"),
            # Cidade/país renomeados para indicar que são DA WATCHLIST
            fraud_watchlist_with_watermark.city.alias("watchlist_city"),
            fraud_watchlist_with_watermark.country.alias("watchlist_country")

            )


    )
    # Retorna o DataFrame de streaming — o pipeline materializa
    # incrementalmente na tabela gold finguard.gold.fraud_card_alert
    return fraud_detected


    