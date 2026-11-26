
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
# FUNÇÃO: create_alert_email_body — monta o corpo HTML do e-mail de alerta
# =============================================================================
def create_alert_email_body(alert_data):
    """Creates the HTML email body for a high-value transaction alert."""
    # Recebe um dicionário 'alert_data' com os dados da transação suspeita
    # (id, valor, limite do cliente, loja, local, data) e devolve uma string
    # HTML pronta para ser o corpo do e-mail. Os {campos} entre chaves são
    # substituídos pelos valores reais via f-string.
    return f"""<html><body style="font-family: Arial, sans-serif;">
<h2 style="color: #d9534f;">⚠️ High Value Transaction Alert</h2>
<p>Dear {alert_data['customer_name']},</p>
<p>We detected a transaction that exceeded your configured limit:</p>
<div style="background-color: #f8f9fa; padding: 15px; border-left: 4px solid #d9534f; margin: 20px 0;">
<h3 style="margin-top: 0;">Transaction Details</h3>
<ul style="list-style-type: none; padding-left: 0;">
<li><strong>Transaction ID:</strong> {alert_data['transaction_id']}</li>
<li><strong>Amount:</strong> {alert_data['currency']} {alert_data['transaction_amount']:,.2f}</li>
<li><strong>Your Limit:</strong> {alert_data['currency']} {alert_data['transaction_limit']:,.2f}</li>
<li><strong>Merchant:</strong> {alert_data['merchant_name']} ({alert_data['merchant_category']})</li>
<li><strong>Location:</strong> {alert_data['city']}, {alert_data['country']}</li>
<li><strong>Date/Time:</strong> {alert_data['transaction_timestamp']}</li>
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
# SINK: send_high_value_alert_emails — recebe os alertas e envia os e-mails
# =============================================================================
# @dp.foreach_batch_sink registra esta função como um SINK do pipeline:
# sempre que o fluxo que alimenta o sink (definido mais abaixo) tiver novos
# dados, o Spark entrega os dados como um DataFrame 'df' por MICRO-BATCH
# (batch_id = número sequencial do batch), e esta função roda uma vez por batch.
@dp.foreach_batch_sink(name="email_notifier_sink")
def send_high_value_alert_emails(df, batch_id):
    """ForEachBatch sink that sends email alerts for high-value transactions."""

    # Se a senha do Gmail não pôde ser carregada, não adianta tentar enviar:
    # registra o problema e sai do batch sem enviar nada (falha "graceful").
    if APP_PASSWORD is None:
        print(f"❌ Batch {batch_id}: Gmail API key not available, skipping email notifications")
        return

    # Coleta TODAS as linhas do batch para o driver (só é viável porque cada
    # batch de alertas é pequeno — poucas transações de alto valor).
    rows = df.collect()
    print(f"📧 Batch {batch_id}: Processing {len(rows)} alert(s)...")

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
                'transaction_amount': float(row.transaction_amount),
                'currency': row.currency,
                'transaction_limit': float(row.transaction_limit),
                'merchant_name': row.merchant_name,
                'merchant_category': row.merchant_category,
                'transaction_timestamp': str(row.transaction_timestamp),
                'city': row.city,
                'country': row.country
            }

            # Monta assunto e corpo, e envia para o e-mail do CLIENTE afetado
            subject = f"⚠️ High Value Transaction Alert - {alert_data['alert_id']}"
            body = create_alert_email_body(alert_data)

            send_email(row.customer_email, subject, body, EMAIL_FROM, APP_PASSWORD)

            success_count += 1
            print(f"  ✅ Email sent to {row.customer_email} for transaction {row.transaction_id}")

        except Exception as e:
            # Um e-mail que falha NÃO derruba o batch: conta como falha e
            # segue para o próximo alerta.
            failure_count += 1
            print(f"  ❌ Error processing alert {row.alert_id}: {e}")

    # Resumo do batch no log do pipeline
    print(f"📊 Batch {batch_id} complete: {success_count} succeeded, {failure_count} failed")


# =============================================================================
# FLOW: high_value_alert_stream — conecta a tabela gold ao sink de e-mail
# =============================================================================
# @dp.append_flow cria um FLOW de streaming que alimenta o sink acima.
# O fluxo é simples: lê continuamente a tabela de alertas
# 'finguard.gold.high_value_transactions_alert' (produzida pelo arquivo
# high_value_transactions_alert.py) e injeta cada novo alerta no sink
# 'email_notifier_sink'. A partir daí, cada alerta vira um e-mail enviado.
@dp.append_flow(target="email_notifier_sink")
def high_value_alert_stream():
    """Streaming flow that reads high-value transaction alerts."""
    return spark.readStream.table("finguard.gold.high_value_transactions_alert")