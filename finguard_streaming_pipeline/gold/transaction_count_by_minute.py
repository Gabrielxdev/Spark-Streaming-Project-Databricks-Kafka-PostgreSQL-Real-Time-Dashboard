
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F


@dp.table(
name="finguard.gold.transaction_count_by_minute"
,comment="Number of transactions received per 1-minute window"
)
def transaction_count_by_minute() -> DataFrame:

    transactions = spark.readStream.table("finguard.silver.transactions")

    # ================== 2. WATERMARK (marca d'água) ===========================
    #
    # O PROBLEMA QUE ELE RESOLVE:
    # Em streaming, o Spark NUNCA sabe quando 'acabou' — dados podem chegar a
    # qualquer momento, e alguns chegam ATRASADOS. Para agrupar por janela de
    # tempo, ele precisa guardar na memória cada janela até ter certeza de que
    # nenhuma transação daquela janela vai chegar mais. Se esperasse para
    # sempre, a memória encheria e o pipeline quebraria.
    #
    # O WATERMARK EM UMA FRASE:
    # É uma política de expiração: 'eu só espero por dados atrasados até
    # 5 minutos; depois disso, considero a janela fechada e limpo a memória'.
    #
    # EXEMPLO PASSO A PASSO (com watermark de 5 minutos):
    #   Chegada 1 | transação 10:00:30 -> guarda na janela 10:00–10:01.
    #               Máximo visto: 10:00:30
    #   Chegada 2 | transação 10:01:10 -> guarda na janela 10:01–10:02.
    #               Máximo visto: 10:01:10. A janela 10:00 terminou há apenas
    #               40 segundos (< 5 min), então AINDA PODE receber dados
    #               atrasados e continua na memória
    #   Chegada 3 | transação 10:08:00 -> máximo visto: 10:08:00. Agora as
    #               janelas 10:00, 10:01, 10:02... terminaram há MAIS de 5 min
    #               em relação a esse máximo. O Spark FECHA essas janelas:
    #               grava o resultado FINAL na tabela e apaga o estado
    #
    #Esse "cursor" — máximo visto − 5 min — é justamente o que o Spark chama #de    watermark. No exemplo da última linha: watermark = 10:06:01 − 5 min = 10:01:01,    #que já passou do fim da janela (10:01) → fecha. É a versão #2D da ideia: tudo que  #está atrás do cursor está "para trás demais" para ser aceito em janelas novas.
    #
    # OS DOIS EFEITOS PRÁTICOS:
    #   1. Limita a memória: só janelas 'recentes' ficam guardadas — o estado
    #      nunca cresce infinitamente.
    #   2. Define o limite de atraso aceito: uma transação que chega DEPOIS da
    #      sua janela ter sido fechada é DESCARTADA (não entra na tabela).
    #      É a troca: você escolhe quanto de atraso tolera em troca de memória.
    #
    # COMO ESCOLHER OS 5 MINUTOS (decisão de negócio):
    #   - Muito curto (ex.: 1 min)  -> menos memória, mas dados atrasados
    #                                  são perdidos
    #   - Muito longo (ex.: 1 hora) -> menos perda, mas mais memória e janelas
    #                                  recentes ficam 'provisórias' por mais
    #                                  tempo
    #   Aqui as transações de cartão chegam quase em tempo real, então 5 min
    #   é uma tolerância razoável.
    #
    # DETALHE QUE COSTUMA CONFUNDIR: o watermark NÃO apaga dados da tabela —
    # ele descarta apenas o ESTADO em processamento (o 'rascunho' das janelas
    # em aberto). O que já foi gravado permanece gravado.
    transactions_with_watermark = transactions.withWatermark("transaction_timestamp", "5 minutes")

    # ================== 3. JANELA DE 1 MINUTO + CONTAGEM ======================
    # F.window("coluna", "1 minute") cria uma JANELA DE TAMBOUR (tumbling window):
    # divide a linha do tempo em fatias FIXAS e sem sobreposição —
    # 10:00:00–10:01:00, 10:01:00–10:02:00, 10:02:00–10:03:00...
    # Cada transação cai em EXATAMENTE UMA fatia, conforme seu timestamp.
    #
    # groupBy + agg Monta a contagem: 'count("*")' conta TODAS as linhas
    # dentro de cada janela e o resultado ganha o nome 'transaction_count'.
    # A watermark definida acima diz ao Spark QUANDO uma janela pode ser
    # considerada 'fechada' (resultado final) e descartada da memória.
    transaction_count_df=transactions_with_watermark.groupBy(
        F.window("transaction_timestamp", "1 minute")
    ).agg(
        F.count("*").alias("transaction_count")
    )

    # ================== 4. AJUSTE FINAL DAS COLUNAS ===========================
    # O groupBy com F.window devolve uma coluna do tipo STRUCT chamada 'window',
    # com dois campos dentro: 'start' (início da fatia) e 'end' (fim da fatia).
    # Aqui a gente 'abre' essa struct com window.start / window.end para que a
    # tabela final tenha colunas simples e fáceis de consultar no SQL:
    #   window_start      -> ex.: 2026-11-26 10:00:00
    #   window_end        -> ex.: 2026-11-26 10:01:00
    #   transaction_count -> ex.: 42
    transaction_count_df=transaction_count_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("transaction_count")
    )

    return transaction_count_df
  