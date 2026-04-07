# Teste Tecnico - Engenheiro de Dados Junior (Olist)

Implementacao local do pipeline Medallion (Bronze -> Silver -> Gold) com PySpark + Delta Lake, simulando um fluxo proximo ao que seria orquestrado no Azure Data Factory e compartilhado via Delta Sharing.

## 1) Diagrama da arquitetura

```text
CSV (data/raw/*.csv)
        |
        v
[01_bronze.py]
  - leitura bruta dos 7 CSVs
  - adiciona ingestion_timestamp
  - grava Delta em delta/bronze/*
        |
        v
[02_silver.py]
  - tipagem de datas
  - remove nulos criticos (order_id/customer_id)
  - remove duplicidade de pedidos
  - filtra status relevantes (delivered/shipped)
  - consolida tabelas de negocio
  - cria resumo de pagamentos
  - grava em delta/silver/*
        |
        v
[03_gold.py]
  - cria visoes agregadas para consumo analitico
  - customer_summary / product_summary / seller_summary
  - grava em delta/gold/*
        |
        v
[04_share_simulation.py]
  - le Gold
  - exporta CSVs em output/*
  - imprime resumo executivo para dashboard externo
```

## 2) Decisoes de design

1. Filtro de status de pedido na Silver (`delivered`, `shipped`):
   - Status como `canceled`, `unavailable`, `invoiced`, `created`, `processing`, `approved` foram descartados da analise principal de vendas.
   - Justificativa: para analise comercial, o foco e pedido com fluxo logistico consolidado ou finalizado.
   - Essa regra fica na Silver (e nao Bronze) porque Bronze deve preservar o dado original sem opiniao de negocio.

2. Duplicidade de pedidos removida por `order_id` na Silver:
   - A deduplicacao evita inflar contagens de pedidos no Gold.
   - Mantive a primeira ocorrencia encontrada por `dropDuplicates(["order_id"])` para simplificar no contexto do teste.

3. Receita calculada como `price + freight_value`:
   - O enunciado pede receita total considerando frete.
   - Essa regra foi aplicada de forma consistente em customer/product/seller summaries para manter comparabilidade entre indicadores.

## 3) Como rodar o projeto

### 3.1 Dependencias

Ambiente local:

```bash
pip install -r requirements.txt
```

Ou conforme enunciado:

```bash
pip install pyspark delta-spark
```

### 3.2 Estrutura de dados

Coloque os arquivos CSV do Olist dentro de `data/raw/`:

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`

### 3.3 Execucao sequencial (orquestrada)

```bash
python pipeline_runner.py
```

### 3.4 Simulacao de compartilhamento da Gold

```bash
python 04_share_simulation.py
```

### 3.5 Execucao no Databricks via VS Code

1. Conecte a extensao Databricks ao seu workspace (Free Edition).
2. Sincronize este projeto para o Databricks workspace.
3. Abra `notebooks/olist_medallion_pipeline.ipynb` e execute as celulas na ordem.
4. Verifique os artefatos em `delta/` e `output/`.

## 4) O que mudaria em producao (Databricks + ADF + Delta Sharing)

1. Orquestracao:
   - Aqui usei `pipeline_runner.py`; em producao usaria Azure Data Factory com dependencias entre atividades, retries, alertas e SLA.

2. Governanca e qualidade:
   - Aqui as regras sao basicas; em producao incluiria expectativas de qualidade (ex.: Great Expectations/Delta Live Tables), contratos de schema e monitoramento de drift.

3. Publicacao/consumo:
   - Aqui simulo Delta Sharing via export CSV; em producao usaria Delta Sharing real com token pessoal, shares e recipients com controle de acesso.

4. Performance:
   - Aqui uso overwrite simples; em producao particionaria tabelas, usaria OPTIMIZE/ZORDER e estrategia incremental (MERGE/CDC).

## 5) Limitacoes

- Nao contempla carga incremental (somente carga full).
- Dedupe de pedidos usa regra simplificada (primeira ocorrencia).
- Nao inclui suite de testes automatizados.
- Nao inclui monitoramento/observabilidade e alertas.

## 6) Estrutura do projeto

```text
olist_medallion_pipeline/
  data/raw/                        # CSVs Olist (nao versionar)
  delta/                           # Tabelas Delta Bronze/Silver/Gold (nao versionar)
  output/                          # Exportacao simulada da Gold (nao versionar)
  notebooks/
    olist_medallion_pipeline.ipynb
  01_bronze.py
  02_silver.py
  03_gold.py
  04_share_simulation.py
  pipeline_runner.py
  config.py
  requirements.txt
  .gitignore
  README.md
```
