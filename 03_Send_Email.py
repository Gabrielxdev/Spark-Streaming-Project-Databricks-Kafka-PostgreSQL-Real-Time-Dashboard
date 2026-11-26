# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Create test email body
body = """
<html>
<body>

<h2>Test Email from Databricks</h2>

<p>This is a test email sent from Databricks notebook.</p>

<p>If you receive this, the email configuration is working correctly.</p>

<br>

<p>
Thanks<br>
<b>FinGuard Support Team</b>
</p>

</body>
</html>
"""

print(body)

# COMMAND ----------

# DBTITLE 1,Create test subject
subject = "Test Email from Databricks"

print(subject)

# COMMAND ----------

gmail_api_key = dbutils.secrets.get(
            scope="finguard-scope",
            key="gmail_api_key"
        )

# COMMAND ----------

import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

# Gmail account
EMAIL = "gabrielthiagodasilva8@gmail.com"
APP_PASSWORD = gmail_api_key

# Receiver
to_email = "leucides123@gmail.com"

# Create message
msg = MIMEMultipart()
msg["From"] = EMAIL
msg["To"] = to_email
msg["Subject"] = subject

# ------------------------------------------------------------------------
# msg.attach(...) → ANEXA O CONTEÚDO ao e-mail.
# MIMEText(body, "html") empacota a variável `body` (criada na célula 1) como
# um anexo de texto do tipo HTML. É isso que faz o Gmail renderizar o e-mail
# como uma "página" formatada (títulos, negrito...) em vez de texto puro.
# Um e-mail MIMEMultipart é tipo uma mala: o attach() coloca itens DENTRO dela.
# ------------------------------------------------------------------------
msg.attach(MIMEText(body, "html"))

try:


    # 1) Conexão com o servidor de envio do Gmail.
    # Todo e-mail precisa de um "carteiro": o servidor SMTP.
    # "smtp.gmail.com" é o endereço do servidor do Google e 587 é a PORTA
    # usada para envio autenticado. O "with" garante que a conexão
    # é fechada ao final, mesmo se der erro dentro do bloco.
    with smtplib.SMTP("smtp.gmail.com", 587) as server:

        # 2) starttls() = "ligar o modo seguro".
        # TLS criptografa a conversa com o servidor, para sua senha e o
        # conteúdo do e-mail não viajarem como texto aberto pela rede.
        # Sempre chame ANTES do login.
        server.starttls()

        # 3) login() = se identificar no servidor.
        # Passa a conta (EMAIL) e a senha de app (APP_PASSWORD, guardada
        # em variável na célula anterior). É como mostrar o RG na agência.
        server.login(EMAIL, APP_PASSWORD)

        # 4) send_message() = postar a carta.
        # Envia o objeto `msg` inteiro (cabeçalhos De/Para/Assunto + corpo
        # HTML anexado). O servidor lê os campos "From"/"To" do msg
        # para saber de quem para quem entregar.
        server.send_message(msg)

    # Se chegou até aqui, nenhuma linha acima lançou erro → envio OK.
    print("✅ Email sent successfully!")

# Se QUALQUER linha do try lançar erro (login recusado, sem rede,
# servidor fora...), a execução "pula" para cá: pegamos o erro na
# variável `e` e só IMPRIMIMOS, sem derrubar o notebook.
except Exception as e:
    print("❌ Error sending email:", e)