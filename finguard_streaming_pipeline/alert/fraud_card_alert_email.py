
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame

# Bibliotecas padrão do Python para envio de e-mail via SMTP:
#   smtplib      = cliente SMTP (conexão e envio do e-mail)
#   MIMEText     = encapsula o conteúdo do e-mail (aqui, corpo em HTML)
#   MIMEMultipart= encapsula o e-mail completo (cabeçalhos De/Para/Assunto + corpo)
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart


# =============================================================================
# FUNÇÃO: send_email — envia um e-mail pelo Gmail via SMTP
# =============================================================================
def send_email(to_email, subject, body, from_email, app_password):
    """Sends an email using Gmail SMTP server."""
    # 1. Monta o objeto do e-mail (envelope) com o corpo em HTML
    msg = MIMEMultipart()
    msg["From"] = from_email      # remetente (conta Gmail que envia)
    msg["To"] = to_email          # destinatário (e-mail do cliente que será alertado)
    msg["Subject"] = subject      # linha de assunto
    msg.attach(MIMEText(body, "html"))  # anexa o corpo, indicando que é HTML

    # 2. Conecta ao servidor SMTP do Gmail na porta 587
    #    ('with' garante que a conexão é fechada no fim, mesmo com erro)
    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()  # 3. Upgrade para TLS (conexão criptografada)
        # 4. Autentica na conta do Gmail: usuário + "App Password"
        #    (o Gmail não aceita a senha normal de login em apps, só App Password
        #    gerada nas configurações de segurança do Google)
        server.login(from_email, app_password)
        # 5. Envia a mensagem montada
        server.send_message(msg)


# =============================================================================
# FUNÇÕES: create_fraud_email_body — monta o corpo HTML do e-mail de fraude
# mask_card_number — esconde o número do cartão por segurança
# =============================================================================
def create_fraud_email_body(alert_data):
    """Creates the HTML email body for a fraud watchlist match alert."""
    # Recebe um dicionario 'alert_data' com os dados do alerta de fraude
    # gerado pela tabela finguard.gold.fraud_card_alert (que cruza transacoes
    # com a fraud_watchlist) e devolve uma string HTML pronta para o e-mail.
    return f"""<html><body style="font-family: Arial, sans-serif;">
<h2 style="color: #d9534f;">🚨 Fraud Alert - Watchlist Match</h2>
<p>Dear {alert_data['customer_name']},</p>
<p>We detected a transaction made with a card that appears on our fraud watchlist:</p>
<div style="background-color: #f8f9fa; padding: 15px; border-left: 4px solid #d9534f; margin: 20px 0;">
<h3 style="margin-top: 0;">Transaction Details</h3>
<ul style="list-style-type: none; padding-left: 0;">
<li><strong>Transaction ID:</strong> {alert_data['transaction_id']}</li>
<li><strong>Card:</strong> {alert_data['masked_card']}</li>
<li><strong>Amount:</strong> {alert_data['currency']} {alert_data['amount']:,.2f}</li>
<li><strong>Merchant:</strong> {alert_data['merchant_name']} ({alert_data['merchant_category']})</li>
<li><strong>Location:</strong> {alert_data['city']}, {alert_data['country']}</li>
<li><strong>Date/Time:</strong> {alert_data['transaction_timestamp']}</li>
</ul></div>
<div style="background-color: #fff3cd; padding: 15px; border-left: 4px solid #ffc107; margin: 20px 0;">
<h3 style="margin-top: 0;">Why you received this alert</h3>
<ul style="list-style-type: none; padding-left: 0;">
<li><strong>Risk Level:</strong> {alert_data['risk_level']}</li>
<li><strong>Reason:</strong> {alert_data['reason_description']} ({alert_data['reason_code']})</li>
</ul></div>
<p><strong>Action Required:</strong></p>
<ul>
<li>If you authorized this transaction, no action is needed.</li>
<li>If you did NOT authorize this, contact our fraud department immediately.</li>
</ul>
<p>For your security, we're monitoring your account closely.</p>
<hr style="margin: 20px 0; border: none; border-top: 1px solid #ddd;">
<p style="font-size: 12px; color: #6c757d;">
Alert ID: {alert_data['alert_id']}<br>
This is an automated message from FinGuard Transaction Monitoring System.
</p>
</body></html>"""


# =============================================================================
# FUNCAO: mask_card_number - esconde o numero do cartao por seguranca
# =============================================================================
def mask_card_number(card_number):
    """Shows only the last 4 digits of the card number."""
    # Mantem so os 4 ultimos digitos, prefixados com asteriscos: **** 1234
    if card_number is None:
        return "N/A"
    card_str = str(card_number)
    return "**** " + card_str[-4:]


# =============================================================================
# CONFIGURAÇÃO — lida ANTES da definição do sink (fora dele)
# =============================================================================
# Importante: o código dentro do @dp.foreach_batch_sink é serializado e
# executado em outro processo pelo pipeline. Por isso, lemos as configurações
# (remetente e senha) UMA VEZ aqui fora, no escopo global, para que a função
# do sink não precise recarregar nada em cada batch.

# Conta Gmail que vai ENVIAR os e-mails de alerta
EMAIL_FROM = "gabrielthiagodasilva8@gmail.com"
try:
    # Busca a App Password do Gmail no Databricks Secret Scope 'finguard-scope',
    # chave 'gmail_api_key' — a senha nunca fica escrita no código.
    APP_PASSWORD = dbutils().secrets().get("finguard-scope", "gmail_api_key")
except Exception as e:
    # Se o secret não existir/estiver inacessível, registra o erro e segue
    # com None; o sink depois pula o envio em vez de quebrar o pipeline.
    print(f"❌ Failed to retrieve Gmail API key from secrets: {e}")
    APP_PASSWORD = None


# =============================================================================
# SINK: send_fraud_alert_emails — recebe os alertas de fraude e envia os e-mails
# =============================================================================
# O QUE É UM SINK?
# No pipeline, cada dataset (streaming table / MV) GRAVA O RESULTADO numa tabela
# do Unity Catalog. Mas e quando queremos que o resultado vá para OUTRO LUGAR,
# que não é uma tabela? Por exemplo: enviar um e-mail, gravar no Kafka, escrever
# numa tabela que o pipeline não controla... Para isso existe o SINK.
#
# O PROBLEMA: enviar e-mail NÃO é uma operação de DataFrame (não dá para escrever
# "SELECT para o Gmail"). Precisamos de Python puro: um laço 'for' que, alerta por
# alerta, monta o HTML e chama o SMTP.
#
# A SOLUÇÃO: @dp.foreach_batch_sink. Ele transforma esta função num DESTINO do
# pipeline com lógica Python LIVRE. O Spark processa os dados em streaming e,
# de tempos em tempos, entrega um "punhado" de linhas novas para a função tratar.
#
# COMO FUNCIONA O MICRO-BATCH? (analogia do carteiro)
# O streaming NÃO entrega os e-mails um por um, nem espera juntar TUDO do dia.
# O Spark junta os alertas novos que chegaram num intervalo (um MICRO-BATCH)
# e chama esta função UMA VEZ por punhado:
#   df       = o DataFrame com SÓ as linhas novas desse punhado (aqui, os
#              alertas de fraude que entraram desde a última chamada)
#   batch_id = o número sequencial do punhado (0, 1, 2, ...) — útil para logs
# É como um carteiro que sai para entregar várias vezes ao dia, sempre com
# apenas as cartas que chegaram desde a última rodada.
#
# name="fraud_email_notifier_sink": é o NOME de registro deste destino. Ele
# precisa ser igual ao 'target=' do fluxo (@dp.append_flow) lá embaixo — é esse
# casamento de nomes que conecta "a tabela de alertas" ao "código que envia e-mail".
#
# IMPORTANTE: DENTRO de um sink, 'df.collect()' e laços 'for' SÃO permitidos —
# diferente das definições de tabela (streaming tables/MVs), onde essas coisas
# são proibidas, pois o sink é exatamente o lugar da lógica imperativa/Python.
@dp.foreach_batch_sink(name="fraud_email_notifier_sink")
def send_fraud_alert_emails(df, batch_id):
    """ForEachBatch sink that sends fraud watchlist match email alerts."""

    # 'df' é um DataFrame normal (não-streaming) contendo apenas os alertas
    # novos deste micro-batch. A partir daqui é Python comum sobre esses dados.

    # Se a senha do Gmail não pôde ser carregada, não adianta tentar enviar:
    # registra o problema e sai do batch sem enviar nada (falha "graceful").
    if APP_PASSWORD is None:
        print(f"❌ Batch {batch_id}: Gmail API key not available, skipping fraud email notifications")
        return

    # df.collect() move TODAS as linhas do micro-batch para o driver (Python
    # puro). Só é viável porque cada punhado de alertas é pequeno — não faça
    # isso com milhões de linhas! Com a lista 'rows' em mãos, podemos iterar.
    rows = df.collect()
    print(f"📧 Batch {batch_id}: Processing {len(rows)} fraud alert(s)...")

    # Contadores para o resumo no fim do batch
    success_count = 0
    failure_count = 0

    # Processa UM alerta por vez: monta os dados, monta o e-mail e envia
    for row in rows:
        try:
            # Converte a Row do Spark em um dicionário simples com os campos
            # exatamente na ordem/estrutura que a função de corpo HTML espera
            alert_data = {
                'alert_id': row.alert_id,
                'customer_name': row.customer_name,
                'transaction_id': row.transaction_id,
                'masked_card': mask_card_number(row.card_number),
                'amount': float(row.amount),
                'currency': row.currency,
                'merchant_name': row.merchant_name,
                'merchant_category': row.merchant_category,
                'transaction_timestamp': str(row.transaction_timestamp),
                'city': row.transaction_city,
                'country': row.transaction_country,
                'risk_level': row.risk_level,
                'reason_code': row.reason_code,
                'reason_description': row.reason_description
            }

            # Monta assunto e corpo, e envia para o e-mail do CLIENTE afetado
            subject = f"🚨 Fraud Alert - Watchlist Match - {alert_data['alert_id']}"
            body = create_fraud_email_body(alert_data)

            send_email(row.customer_email, subject, body, EMAIL_FROM, APP_PASSWORD)

            success_count += 1
            print(f"  ✅ Fraud email sent to {row.customer_email} for transaction {row.transaction_id}")

        except Exception as e:
            # Um e-mail que falha NÃO derruba o batch: conta como falha e
            # segue para o próximo alerta.
            failure_count += 1
            print(f"  ❌ Error processing fraud alert {row.alert_id}: {e}")

    # Resumo do batch no log do pipeline
    print(f"📊 Batch {batch_id} complete: {success_count} succeeded, {failure_count} failed")


# =============================================================================
# FLOW: fraud_alert_email_stream — a "esteira" que leva os alertas até o sink
# =============================================================================
# O PROBLEMA QUE ESTA PARTE RESOLVE:
# O sink (função acima) é só o DESTINO — ele não sabe de onde vêm os dados, nem
# quando devem chegar. Falta a PEÇA QUE TRANSPORTA os alertas até ele.
#
# O QUE É O @dp.append_flow?
# Um FLOW é uma "esteira" dentro do pipeline. O append_flow cria uma conexão de
# SAÍDA para um destino (o parâmetro target) e despeja nela tudo o que a função
# retorna. Pense assim:
#
#   [tabela gold.fraud_card_alert]  ==>  [FLOW fraud_alert_email_stream]  ==>  [SINK fraud_email_notifier_sink]
#     (alertas detectados)              (esteira de transporte)                (código que envia e-mail)
#
# target="fraud_email_notifier_sink" = o nome do destino que recebe os dados.
# Repare que é EXATAMENTE o name= do @dp.foreach_batch_sink lá em cima.
# Esse casamento de nomes é o que "pluga" os dois lados — como o encaixe de um
# cano: o fluxo é o cano, o sink é a torneira no final.
#
# POR QUE NÃO LER A TABELA DIRETO NA FUNÇÃO DO SINK?
# Porque o sink não busca dados sozinho — ele apenas RECEBE o que um fluxo
# entrega. Sem um flow apontando para ele, o sink nunca seria executado.
@dp.append_flow(target="fraud_email_notifier_sink")
def fraud_alert_email_stream():
    """Streaming flow that reads fraud card alerts."""
    # O que a função retorna é o que corre pela esteira:
    # spark.readStream.table(...) lê a tabela finguard.gold.fraud_card_alert
    # em MODO STREAMING, ou seja, o fluxo fica "olhando" a tabela e, a cada
    # update do pipeline, entrega ao sink SOMENTE as linhas NOVAS (alertas que
    # ainda não foram processados).
    #
    # DETALHE IMPORTANTE — nada é perdido nem duplicado:
    # o pipeline guarda um ponto de controle (checkpoint) com o que já foi
    # entregue ao sink. Se você rodar o pipeline de novo SEM novos alertas,
    # nenhum e-mail é reenviado; se chegarem 3 alertas novos, só esses 3
    # atravessam a esteira. Cada alerta é entregue UMA única vez.
    return spark.readStream.table("finguard.gold.fraud_card_alert")

    # RESUMO DO CAMINHO COMPLETO (todos os arquivos do projeto):
    # 1. gold/fraud_card_alert.py  -> cruza transações com a watchlist e grava
    #    os alertas na tabela finguard.gold.fraud_card_alert
    # 2. ESTE fluxo               -> vigia a tabela e transporta cada alerta novo
    # 3. O sink acima             -> recebe o punhado e envia 1 e-mail por alerta