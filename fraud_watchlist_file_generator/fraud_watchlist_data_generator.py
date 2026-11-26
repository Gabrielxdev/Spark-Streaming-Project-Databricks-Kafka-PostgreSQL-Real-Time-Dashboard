# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Generate fraud watchlist JSON files from CSV
# =============================================================================
# GERADOR DE ARQUIVOS JSON DE WATCHLIST DE FRAUDE (versão comentada didaticamente)
# -----------------------------------------------------------------------------
# RESUMO DO QUE ESTE CÓDIGO FAZ:
#   1. Lê um CSV com 341 registros de watchlist de fraude (cartões suspeitos)
#   2. Verifica no Volume de destino quais registros JÁ foram gravados antes
#   3. Retoma de onde parou (pula os registros já gravados)
#   4. Grava cada linha como UM arquivo JSON no Volume, com pausa de 5s entre
#      um e outro — simulando dados chegando "ao vivo", como um feed externo
# =============================================================================

# --- 1. IMPORTAÇÕES: as bibliotecas (ferramentas prontas) que vamos usar ---
import pandas as pd      # pandas: lê e manipula tabelas (o CSV vira um DataFrame)
import json              # json: converte dicionário Python <-> texto no formato JSON
import time              # time: usado no time.sleep(5) para pausar a execução
from datetime import datetime  # datetime: gera o timestamp usado no nome dos arquivos
import os                # os: utilitários do sistema operacional (não chega a ser usado aqui)

# --- 2. LER O CSV DE ORIGEM ---
# Caminho completo do CSV no Workspace (a "tabela-mãe" com os 341 registros)
csv_path = "/Workspace/Users/gabrielthiagodasilva8@gmail.com/finguard_project/fraud_watchlist_file_generator/fraud_watchlist.csv"

# pd.read_csv() lê o arquivo e devolve um DataFrame (tabela em memória):
# cada linha = 1 registro de watchlist; cada coluna = 1 campo (watchlist_id, risk_level, ...)
df = pd.read_csv(csv_path)

# entity_id são números de cartão com 16 dígitos. Se o pandas ler como número,
# ao virar JSON pode sair em notação científica (5.008e+15) ou perder precisão.
# .astype(str) garante que fique como texto puro: "5008514036965665".
df['entity_id'] = df['entity_id'].astype(str)

# --- 3. DEFINIR O DESTINO ---
# Caminho do Volume do Unity Catalog onde os JSONs serão gravados.
# /Volumes/... é o armazenamento governado do Databricks — é daqui que um
# pipeline (ex.: Auto Loader) pode ler esses arquivos como se fossem um feed.
output_path = "/Volumes/finguard/source/fraud_watchlist/source_data/"


# --- 4. CRIAR A PASTA DE DESTINO (se ainda não existir) ---
# dbutils é a API de utilitários do Databricks dentro dos notebooks.
# .fs.mkdirs cria a pasta e eventuais subpastas — como um "mkdir -p" no Linux.
# Obs.: em Volumes do Unity Catalog, gravamos arquivos via dbutils.fs / APIs do Databricks.
dbutils.fs.mkdirs(output_path)

# --- 5. DESCOBRIR DE ONDE RETOMAR (lógica de "resume") ---
# Objetivo: se esta célula já rodou antes e gravou alguns JSONs, descobrir
# qual foi o ÚLTIMO watchlist_id gravado para continuar do próximo,
# em vez de duplicar registros já gravados.
latest_watchlist_id = None  # vai guardar o maior ID já gravado (ex.: "wl000007")
try:
    # dbutils.fs.ls lista os arquivos da pasta → lista de objetos com .name e .path
    existing_files = dbutils.fs.ls(output_path)
    if existing_files:  # se a pasta NÃO está vazia, precisamos descobrir onde paramos
        print(f"Found {len(existing_files)} existing files in {output_path}")
        print("Scanning for latest watchlist_id...")
        
        max_id_num = 0  # guarda o maior NÚMERO de ID encontrado até agora (ex.: 7)
        # percorre cada arquivo já gravado na pasta de destino
        for file_info in existing_files:
            # só interessa arquivos .json (ignora qualquer outra coisa na pasta)
            if file_info.name.endswith('.json'):
                try:  # se um arquivo específico der problema, não derruba tudo
                    # lê os primeiros 10.000 bytes do arquivo JSON já gravado
                    # (cada arquivo tem ~380 bytes, então cabe inteiro)
                    content = dbutils.fs.head(file_info.path, 10000)
                    # json.loads: texto JSON → dicionário Python novamente
                    data = json.loads(content)
                    # pega o campo watchlist_id (ex.: "wl000001"); '' se não existir
                    watchlist_id = data.get('watchlist_id', '')
                    # ⚠️ ATENÇÃO (possível bug): o teste exige 'WL' MAIÚSCULO,
                    # mas os IDs do CSV são MINÚSCULOS ("wl000001"). Por isso,
                    # numa segunda execução nenhum ID "bate" e o código
                    # recomeça do zero — duplicando arquivos no Volume.
                    if watchlist_id.startswith('WL'):
                        # [2:] recorta da 3ª letra em diante: "WL000001" → "000001",
                        # e int() converte para número (1), para poder comparar tamanhos
                        id_num = int(watchlist_id[2:])
                        if id_num > max_id_num:  # encontramos um ID maior que os anteriores?
                            max_id_num = id_num                  # atualiza o maior número
                            latest_watchlist_id = watchlist_id   # e guarda o ID completo
                except Exception as e:
                    continue  # arquivo corrompido/ilegível? apenas pula para o próximo
        
        if latest_watchlist_id:  # achamos algum ID válido nos arquivos já gravados?
            print(f"Latest watchlist_id found: {latest_watchlist_id} (numeric: {max_id_num})")
            # Filtra o DataFrame: manter SOMENTE as linhas com ID MAIOR que o
            # último já gravado (ou seja, retomar exatamente de onde parou):
            #   passo 1 — cria coluna temporária _id_num com a parte numérica
            #             ("wl000008" → str[2:] → "000008" → int → 8)
            #   passo 2 — df[df[...] > max_id_num] mantém só as linhas posteriores
            #   passo 3 — .drop(...) remove a coluna temporária (era só um apoio)
            #   passo 4 — .reset_index(drop=True) renumera as linhas (0, 1, 2, ...)
            df['_id_num'] = df['watchlist_id'].str[2:].astype(int)
            df = df[df['_id_num'] > max_id_num].drop(columns=['_id_num']).reset_index(drop=True)
            print(f"Resuming from next record. {len(df)} rows remaining to process.\n")
        else:
            print("No valid watchlist_id found in existing files. Starting from beginning.\n")
    else:
        print("No existing files found. Starting from beginning.\n")
except Exception as e:
    print(f"Could not read existing files: {e}")
    print("Starting from beginning.\n")

# --- 6. GRAVAR CADA LINHA RESTANTE COMO UM ARQUIVO JSON ---
# Se após o filtro não sobrou nenhuma linha, todos os registros já foram gravados.
if len(df) == 0:
    print("All records have already been processed!")
else:
    print(f"Starting to process {len(df)} rows from fraud_watchlist.csv")
    print(f"Writing JSON files to: {output_path}")
    print("\n" + "="*60 + "\n")

    # iterrows() percorre o DataFrame linha por linha:
    # 'index' = posição da linha (0, 1, 2, ...) e 'row' = os valores daquela linha
    for index, row in df.iterrows():
        # row.to_dict() converte a linha em dicionário Python:
        # {'watchlist_id': 'wl000001', 'risk_level': 'high', 'action': 'ADD', ...}
        row_dict = row.to_dict()
        
        # redundante (já garantimos string no passo 2), mas reforça a conversão
        row_dict['entity_id'] = str(row_dict['entity_id'])
        
        # Print the entire row being written
        print(f"Entire row being written: {row_dict}")
        
        # nome de arquivo ÚNICO: data+hora até microssegundo (%f) + índice,
        # para nunca colidir mesmo se dois arquivos nascerem no mesmo segundo
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")  # ex.: 20261122_223132_568676
        filename = f"fraud_watchlist_{timestamp}_{index}.json"
        file_path = f"{output_path}/{filename}"  # caminho completo do arquivo no Volume
        
        # json.dumps serializa: dicionário Python → texto JSON em UMA linha
        # (ex.: {"watchlist_id": "wl000001", "risk_level": "high", ...})
        json_content = json.dumps(row_dict)
        # dbutils.fs.put grava o texto no arquivo do Volume
        # (overwrite=True = substitui, caso já exista arquivo com esse nome)
        dbutils.fs.put(file_path, json_content, overwrite=True)
        
        print(f"Row {index + 1}/{len(df)}: Written {filename}")
        print(f"  Watchlist ID: {row_dict.get('watchlist_id')}")
        
        # pausa de 5 segundos antes do próximo registro (menos no último),
        # simulando um feed externo "gotejando" dados em tempo real.
        # ⚠️ Com 341 linhas × 5s, a célula leva ~28 minutos para terminar.
        if index < len(df) - 1:
            print(f"  Waiting 5 seconds...\n")
            time.sleep(5)
    
    print("\n" + "="*60)
    print(f"\nCompleted! Generated {len(df)} JSON files in {output_path}")

# -----------------------------------------------------------------------------
# 📝 OBSERVAÇÕES FINAIS (resumo didático):
# 1. Cada linha do CSV vira UM arquivo JSON com nome único (timestamp), pronto
#    para ser consumido por um pipeline (Auto Loader / Spark Declarative Pipeline).
# 2. ⚠️ POSSÍVEL BUG na retomada: os IDs gravados são minúsculos ("wl000001"),
#    mas a checagem procura 'WL' maiúsculo. Numa 2ª execução, o código NÃO
#    encontra os arquivos anteriores e recomeça do wl000001, DUPLICANDO
#    registros. Correção simples: usar .lower() na comparação.
# 3. ⚠️ A execução anterior foi CANCELADA após ~7 arquivos (wl000001 a wl000007):
#    por causa do item 2, rodar de novo duplicaria esses 7 primeiros.
# -----------------------------------------------------------------------------