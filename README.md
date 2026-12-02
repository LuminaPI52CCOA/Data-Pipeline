# Data-Pipeline — Lumina Odontológica

Pipeline de Engenharia de Dados (ETL / Data Lakehouse) do ecossistema **Lumina**, responsável por ingerir, transformar e consolidar dados públicos de qualidade da água (SISAGUA), dados clínicos odontológicos (MySQL `Lumina`) e telemetria da plataforma para análise no **Amazon Athena** (`lumina_logs_db`) e visualização no **Grafana**.

---

## 1. Arquitetura da Pipeline (Medallion Architecture)

```text
[SISAGUA API / Dados Públicos]
         │
         ▼ (Cron Diário via Amazon EventBridge)
[AWS Lambda: lumina-extracao-sisagua] (Python 3.11)
         │
         ▼ (Grava CSVs brutos no S3 e dispara Glue StartJobRun)
[S3 Bucket: lumina-bronze]
         │
         ▼
[AWS Glue Job: src/glue_transformacao/job.py] (Apache Spark / PySpark)
         ├──▶ [S3 Bucket: lumina-silver] (controle_mensal, fluoreto, controle_semestral)
         └──▶ [S3 Bucket: lumina-gold]   (gold_fluoreto_mensal_eta, gold_parametros_agua_resumo)
         │
         ▼ (+ MySQL Lumina + Evidências de Logs via src/seed_gold_athena.py)
[S3 Gold & Silver + Amazon Athena: lumina_logs_db] ➔ [S3 Bucket: lumina-athena-results]
         │
         ▼ (Consultas analíticas, preditivas e prescritivas What-If)
[Grafana Dashboards: lumina_client & lumina_admin]
```

---

## 2. Catálogo de Dados da Camada Gold e Athena (`lumina_logs_db`)

Todas as tabelas analíticas são armazenadas em **Apache Parquet (compressão `SNAPPY`)** e registradas no banco **`lumina_logs_db`** (workgroup recomendado: `lumina_workgroup`).

| Camada | Tabela Athena (`lumina_logs_db`) | Localização S3 | Finalidade Principal |
| :--- | :--- | :--- | :--- |
| **Gold** | **`gold_fluoreto_mensal_eta`** | `s3://<BUCKET_GOLD>/sisagua/gold_fluoreto_mensal_eta/` | Série mensal de fluoreto P95, amostras, VMP, temperatura e `status_conformidade` (Portaria GM/MS 888 / CECOL). |
| **Gold** | **`gold_parametros_agua_resumo`** | `s3://<BUCKET_GOLD>/sisagua/gold_parametros_agua_resumo/` | Consolidado mensal de `Fluoreto (mg/L)`, `Cloro Residual Livre (mg/L)`, `Turbidez (uT)`, `pH` e `Cor (uH)`. |
| **Gold** | **`gold_correlacao_agua_carie`** | `s3://<BUCKET_GOLD>/sisagua/gold_correlacao_agua_carie/` | Cruzamento Bairro × ETA/SAC × Faixa Etária × Histórico de Cárie/Procedimentos (`indice_risco_ambiental`, `risco_relativo_vs_otimo`). |
| **Gold** | **`gold_previsao_campanhas_preventivas`** | `s3://<BUCKET_GOLD>/sisagua/gold_previsao_campanhas_preventivas/` | Série `REAL` (`MAE`/`MAPE`) + projeção `PREVISAO` (3 meses) e simulação prescritiva What-If (`cenario_baseline_casos` vs `cenario_campanha_casos`). |
| **Gold** | **`gold_telemetria_resumo`** | `s3://<BUCKET_GOLD>/logs/gold_telemetria_resumo/` | Agregação horária de logs (`nginx`, `backend`, `containers`, `system_auth`) para observabilidade e auditoria de erros/IPs. |
| **Silver** | **`silver_sisagua_semestral`** | `s3://<BUCKET_SILVER>/sisagua/tratado/controle_semestral/` | Base semestral tratada para auditoria de laudos censurados (`MENOR_LD` / `MENOR_LQ`). |
| **Silver** | **`logs_silver_parquet`** | `s3://<BUCKET_SILVER>/logs/` | Logs detalhados em Parquet particionados por `source`, `year`, `month`, `day`. |

> **Documentação detalhada:** consulte [`DICIONARIO_DE_DADOS_GOLD.md`](./DICIONARIO_DE_DADOS_GOLD.md) para schemas completos, regras de negócio e mapeamento nos painéis Grafana, e [`src/athena_gold_queries.sql`](./src/athena_gold_queries.sql) para as DDLs e consultas SQL do Athena.

---

## 3. Estrutura do Repositório

```text
Data-Pipeline/
├── .github/
│   └── workflows/
│       ├── data-pipeline-ci.yml         # CI: Lint e Testes Unitários automatizados
│       └── data-pipeline-cd.yml         # CD: Deploy de scripts Python/Spark no S3 sem recriar infra
├── src/
│   ├── lambda_extracao/                 # Código da Lambda de extração (Python 3.11)
│   ├── glue_transformacao/              # Script PySpark do Glue Job (Bronze -> Silver -> Gold)
│   ├── athena_gold_queries.sql          # DDLs das tabelas Gold/Silver e queries Grafana/Athena
│   └── seed_gold_athena.py              # Consolidação Gold (SISAGUA + MySQL + Logs) e registro Athena
├── test/
│   ├── test_lambda_extracao.py          # Testes unitários da Lambda de extração
│   └── test_seed_gold_athena.py         # Testes unitários da camada Gold e validações
├── terraform/                           # Módulo Terraform com Lambda, Glue Job e S3 scripts
├── DICIONARIO_DE_DADOS_GOLD.md          # Dicionário de dados da Camada Gold e catálogo Athena
├── requirements.txt                     # Dependências Python (boto3, pandas, pyarrow, etc.)
└── README.md
```

---

## 4. Ambientes e Execução na Infraestrutura

A pipeline foi desacoplada da infraestrutura web principal para garantir flexibilidade e economia de recursos no AWS Academy Learner Lab:

* **Ambiente `dev`:** A pipeline de dados **não roda em dev** para evitar custos e acelerar a subida das instâncias da API.
* **Ambiente `prod`:** Ativa e provisionada em conjunto com os 7 nós da infraestrutura para a apresentação final.
* **Ambiente `data` (Isolado):** Provisionável autonomamente no repositório `Infraestrutura` através do workflow dedicado do GitHub Actions **Data Pipeline Deploy/Destroy**, permitindo testar a ingestão, o Glue Job e o Athena sem ligar instâncias EC2 de backend ou frontend.

---

## 5. Testes Locais

Para executar os testes unitários da Lambda e da geração/validação da Camada Gold:

```bash
python3 -m unittest discover -s test -v
```
