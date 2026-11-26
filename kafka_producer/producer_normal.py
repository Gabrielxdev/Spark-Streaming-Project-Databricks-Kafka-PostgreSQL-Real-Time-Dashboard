from __future__ import annotations

# Bibliotecas padrão usadas para serializar dados, registrar eventos,
# sortear valores, tratar sinais do sistema e controlar o tempo.
import json
import logging
import random
import signal
import time
from pathlib import Path

# Cliente que envia mensagens para um tópico Kafka.
from confluent_kafka import Producer

# Componentes do projeto: configurações, geradores de dados e validação.
from config import Settings, load_settings
from customer_generator import CustomerGenerator
from merchant_generator import MerchantGenerator
from fraud_engine import FraudEngine
from transaction_generator import TransactionGenerator
from utils import validate_json_payload

# Configura o formato das mensagens de log exibidas durante a execução.
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
# Cria um logger específico para este módulo.
logger = logging.getLogger(__name__)


def _build_payload(txn) -> dict:
    """Converte uma transação em dados prontos para serem enviados ao Kafka."""
    # Obtém um dicionário com os campos da transação.
    payload = txn.to_dict()
    # Remove campos internos de fraude; se não existirem, nada acontece.
    payload.pop("fraud_score", None)
    payload.pop("fraud_reason", None)
    # Devolve o conteúdo que será validado e serializado como JSON.
    return payload

#Sorteia um número inteiro de 100000 a 999999 e o junta ao prefixo "TXN".
# Por exemplo: "TXN482193". Esse resultado é salvo no campo transaction_id da transação.
def _prepare_transaction(txn):
    """Atribui à transação um identificador e um valor aleatórios."""
    # Gera um identificador com o prefixo TXN e seis algarismos.
    txn.transaction_id = f"TXN{random.randint(100000, 999999)}"
    # Sorteia um valor entre 1,00 e 99.999,99, com duas casas decimais.
    txn.amount = round(random.uniform(1.0, 99999.99), 2)
    # Devolve o mesmo objeto, agora com os campos atualizados.
    return txn


def _create_producer(settings: Settings) -> Producer:
    """Cria e configura o cliente Kafka usando as credenciais informadas."""
    # Junta endereço, autenticação e opções de confiabilidade do produtor.
    config = {
        # Endereço(s) do cluster Kafka.
        "bootstrap.servers": settings.bootstrap_servers,
        # Usa conexão TLS e autenticação SASL com usuário e senha.
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": settings.api_key,
        "sasl.password": settings.api_secret,
        # Identificador que permite reconhecer este produtor no cluster.
        "client.id": "credit-card-stream-simulator-normal",
        # Aguarda confirmação de todas as réplicas configuradas.
        "acks": "all",
        # Tenta novamente em caso de falha transitória, aguardando 500 ms.
        "retries": 5,
        "retry.backoff.ms": 500,
        # Evita duplicatas quando o produtor precisa reenviar mensagens.
        "enable.idempotence": True,
    }
    # Instancia o produtor da biblioteca confluent-kafka com essas opções.
    return Producer(config)


def _delivery_report(err, msg) -> None:
    """Registra o resultado confirmado pelo Kafka para cada mensagem."""
    transaction_id = msg.key()
    if isinstance(transaction_id, bytes):
        transaction_id = transaction_id.decode("utf-8", errors="replace")
    if err is not None:
        logger.error("Delivery failed for %s | topic=%s | %s", transaction_id, msg.topic(), err)
        return
    logger.info(
        "Delivered %s | topic=%s | partition=%s | offset=%s",
        transaction_id, msg.topic(), msg.partition(), msg.offset(),
    )


def main() -> None:
    """Prepara os dados e publica transações sem sinalização de fraude."""
    # Lê as configurações do projeto (por exemplo, variáveis de ambiente).
    settings = load_settings()

    # Cria uma configuração equivalente, mas com a porcentagem de fraude zerada.
    # Assim, os demais valores originais são preservados sem alterar settings.
    settings_no_fraud = Settings(
        bootstrap_servers=settings.bootstrap_servers,
        api_key=settings.api_key,
        api_secret=settings.api_secret,
        topic_name=settings.topic_name,
        transactions_per_second=settings.transactions_per_second,
        fraud_percentage=0.0,
        total_customers=settings.total_customers,
        total_merchants=settings.total_merchants,
        random_seed=settings.random_seed,
        base_dir=settings.base_dir,
    )

    # Conecta o produtor ao Kafka usando a configuração sem fraude.
    producer = _create_producer(settings_no_fraud)

    # Define a pasta onde os geradores salvarão os arquivos CSV.
    data_dir = settings_no_fraud.base_dir / "data"
    # Gera clientes e salva os dados no CSV indicado em output_path.
    customers = CustomerGenerator(
        total_customers=settings_no_fraud.total_customers,
        seed=settings_no_fraud.random_seed,
        output_path=data_dir / "customers.csv",
    ).generate()
    # Gera comerciantes de forma análoga e salva outro CSV.
    merchants = MerchantGenerator(
        total_merchants=settings_no_fraud.total_merchants,
        seed=settings_no_fraud.random_seed,
        output_path=data_dir / "merchants.csv",
    ).generate()

    # Cria o mecanismo de fraude com porcentagem zero.
    fraud_engine = FraudEngine(fraud_percentage=settings_no_fraud.fraud_percentage, seed=settings_no_fraud.random_seed)
    # Prepara o gerador de transações com os clientes e comerciantes gerados.
    txn_gen = TransactionGenerator(
        customers=customers,
        merchants=merchants,
        fraud_engine=fraud_engine,
        random_seed=settings_no_fraud.random_seed,
        transactions_per_second=settings_no_fraud.transactions_per_second,
    )

    # Esta variável controla a repetição do laço principal.
    running = True

    def _handle_signal(sig, frame):
        """Pede ao laço principal que pare ao receber um sinal do sistema."""
        nonlocal running
        # Registra qual sinal foi recebido e altera a condição do while.
        logger.warning("Received signal %s. Stopping.", sig)
        running = False

    # Registra a função que será chamada ao pressionar Ctrl+C ou encerrar o processo.
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        # Informa o início do envio e o tópico de destino.
        logger.info("Starting normal producer for topic=%s", settings_no_fraud.topic_name)
        # Continua gerando e enviando transações até receber um sinal de parada.
        while running:
            # Gera uma transação e atribui seu ID e valor aleatórios.
            txn = _prepare_transaction(txn_gen.generate_transaction())
            # Converte a transação para o formato que será publicado.
            payload = _build_payload(txn)
            # Não envia conteúdo que não esteja no formato esperado.
            if not validate_json_payload(payload):
                logger.error("Invalid payload generated; skipping")
                # Volta ao início do laço para tentar gerar outra transação.
                continue

            # Enfileira a mensagem no tópico; o ID é a chave Kafka e
            # o conteúdo é convertido de dicionário Python para texto JSON.
            producer.produce(
                settings_no_fraud.topic_name,
                key=txn.transaction_id,
                value=json.dumps(payload),
                on_delivery=_delivery_report,
            )
            # Processa callbacks e mantém a fila interna do produtor fluindo.
            producer.poll(0)
            # Enfileirar ainda não confirma entrega; o callback registra o resultado.
            logger.debug("Queued %s | Amount=%.2f", txn.transaction_id, txn.amount)
            # Aguarda o tempo necessário para manter a taxa configurada.
            time.sleep(1 / settings_no_fraud.transactions_per_second)

    except KeyboardInterrupt:
        # Trata a interrupção do teclado como um encerramento normal.
        logger.info("Interrupted by user; shutting down.")
    finally:
        # Tenta entregar mensagens ainda enfileiradas antes de sair.
        logger.info("Flushing producer and exiting.")
        remaining = producer.flush(timeout=10)
        if remaining:
            logger.error("Exiting with %s message(s) still pending delivery", remaining)


# Executa main somente quando este arquivo é iniciado diretamente,
# não quando ele é importado por outro módulo.
if __name__ == "__main__":
    main()
