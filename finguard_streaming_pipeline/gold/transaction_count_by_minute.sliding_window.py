
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql import functions as F


@dp.table(
name="finguard.gold.transaction_count_by_minute_sliding_window"
,comment="Number of transactions per 5-minute sliding window, sliding every 1 minute"
)
def transaction_count_by_minute() -> DataFrame:

    transactions = spark.readStream.table("finguard.silver.transactions")

  
    #    # O PROBLEMA QUE ELE RESOLVE:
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
    # A REGRA é sempre: uma janela pode ser fechada quando
    #   (máximo timestamp já visto) - (fim da janela) >= 5 minutos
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

    # ================== 3. JANELA DESLIZANTE (SLIDING WINDOW) ==================
    # F.window(coluna, duração, deslizamento) — os DOIS últimos parâmetros:
    #
    #   duração = "5 minute"  -> cada janela cobre 5 MINUTOS de dados
    #   deslizamento (slide) = "1 minute" -> uma NOVA janela é criada a cada
    #                           1 minuto
    #
    # DIFERENÇA PARA A JANELA DE TAMBOUR (tumbling, do outro arquivo):
    #   - Tumbling: duração = deslizamento (1 min / 1 min). Fatias FIXAS e sem
    #     sobreposição; cada transação cai em EXATAMENTE UMA janela.
    #   - Sliding: duração > deslizamento (5 min / 1 min). As janelas ficam
    #     SOBREPOSTAS e cada transação entra em VÁRIAS janelas ao mesmo tempo.
    #
    # EXEMPLO: uma transação às 10:00:30 entra em TODAS as janelas que
    # 'enxergam' esse instante — 5 janelas, cada uma iniciando 1 min depois da
    # anterior (as janelas são sempre alinhadas a múltiplos do slide):
    #
    #   09:56:00–10:01:00  <- contém 10:00:30
    #   09:57:00–10:02:00  <- contém 10:00:30
    #   09:58:00–10:03:00  <- contém 10:00:30
    #   09:59:00–10:04:00  <- contém 10:00:30
    #   10:00:00–10:05:00  <- contém 10:00:30
    #
    # PARA QUE SERVE ISSO? Para responder perguntas como 'quantas transações
    # nos ÚLTIMOS 5 minutos?' a cada minuto. O mesmo instante pode aparecer
    # com contagens diferentes em linhas diferentes, dependendo da janela
    # escolhida para consulta (ex.: a janela 10:00–10:05 só vê transações
    # a partir das 10:00; a 09:57–10:02 enxerga um pouco antes).
    #
    # CUIDADO AO INTERPRETAR: como as janelas se sobrepõem, cada transação é
    # contada 5 vezes no total (uma vez por janela). SOMAR a coluna
    # transaction_count de todas as linhas NÃO dá o total de transações —
    # o número só faz sentido DENTRO de uma janela específica.
    #
    # O EFEITO NA MEMÓRIA: com slide de 1 min e duração de 5 min, existem
    # 5 janelas abertas simultaneamente por instante — o estado é ~5x maior
    # que o da janela tumbling. A watermark (seção 2) continua mandando em
    # TODAS elas: uma janela (sliding ou não) só é fechada quando
    # (máximo timestamp já visto) - (fim da janela) >= 5 minutos.
    #
    # 'count("*")' conta as linhas dentro de cada janela; o resultado ganha o
    # nome 'transaction_count'.
    transaction_count_df=transactions_with_watermark.groupBy(
        F.window("transaction_timestamp", "5 minute", "1 minute")
    ).agg(
        F.count("*").alias("transaction_count")
    )

    # ================== 4. AJUSTE FINAL DAS COLUNAS ===========================
    # O groupBy com F.window devolve uma coluna do tipo STRUCT chamada 'window',
    # com dois campos dentro: 'start' (início da janela) e 'end' (fim da janela).
    # Aqui a gente 'abre' essa struct com window.start / window.end para que a
    # tabela final tenha colunas simples e fáceis de consultar no SQL.
    # ATENÇÃO: como a duração da janela é 5 min, o 'end' fica SEMPRE 5 minutos
    # depois do 'start' (e NÃO 1 minuto depois, como no arquivo tumbling):
    #   window_start      -> ex.: 2026-11-26 10:00:00
    #   window_end        -> ex.: 2026-11-26 10:05:00
    #   transaction_count -> ex.: 42 (transações entre 10:00 e 10:05)
    transaction_count_df=transaction_count_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("transaction_count")
    )

    return transaction_count_df
  