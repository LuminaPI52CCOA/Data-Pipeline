# DICIONÁRIO DE DADOS — CAMADA GOLD & CATÁLOGO ATHENA (`Data-Pipeline`)

**Projeto:** Lumina Management — Data Lakehouse (SISAGUA + Saúde Bucal + Telemetria)  
**Banco Analítico:** Amazon Athena `lumina_logs_db` (Workgroup recomendado: `lumina_workgroup`)  
**Formato de Armazenamento:** Apache Parquet com compressão `SNAPPY` (`classification = 'parquet'`, `parquet.compression = 'SNAPPY'`)  
**Referências de Contrato e Código:**
* DDLs e Queries Analíticas: [`src/athena_gold_queries.sql`](./src/athena_gold_queries.sql)
* Job PySpark (Bronze → Silver → Gold): [`src/glue_transformacao/job.py`](./src/glue_transformacao/job.py)
* Consolidador Analítico, Preditivo, Prescritivo e Seed Athena: [`src/seed_gold_athena.py`](./src/seed_gold_athena.py)
* Dicionário completo (Bronze, Silver e Gold v3.0): [`../Base-de-Dados/DICIONARIO_DE_DADOS.md`](../Base-de-Dados/DICIONARIO_DE_DADOS.md)

---

## 📑 Índice
1. [Visão Geral da Arquitetura e Origem dos Dados](#1-visão-geral-da-arquitetura-e-origem-dos-dados)
2. [Contrato das Tabelas Gold (`lumina_logs_db`)](#2-contrato-das-tabelas-gold-lumina_logs_db)
   - [2.1 `gold_fluoreto_mensal_eta`](#21-gold_fluoreto_mensal_eta)
   - [2.2 `gold_parametros_agua_resumo`](#22-gold_parametros_agua_resumo)
   - [2.3 `gold_correlacao_agua_carie`](#23-gold_correlacao_agua_carie)
   - [2.4 `gold_previsao_campanhas_preventivas`](#24-gold_previsao_campanhas_preventivas)
   - [2.5 `gold_telemetria_resumo`](#25-gold_telemetria_resumo)
3. [Tabelas Silver Registradas no Catálogo Athena (`lumina_logs_db`)](#3-tabelas-silver-registradas-no-catálogo-athena-lumina_logs_db)
   - [3.1 `silver_sisagua_semestral`](#31-silver_sisagua_semestral)
   - [3.2 `logs_silver_parquet`](#32-logs_silver_parquet)
4. [Regras de Negócio da Camada Gold](#4-regras-de-negócio-da-camada-gold)
5. [Matriz de Consumo nos Painéis Grafana e Queries Athena](#5-matriz-de-consumo-nos-painéis-grafana-e-queries-athena)

---

## 1. Visão Geral da Arquitetura e Origem dos Dados

```text
[SISAGUA CSVs (Bronze)] ──▶ [AWS Glue Job: src/glue_transformacao/job.py]
                                 ├──▶ Silver S3 (controle_mensal, fluoreto, controle_semestral)
                                 └──▶ Gold S3 (gold_fluoreto_mensal_eta, gold_parametros_agua_resumo)

[MySQL Lumina (cliente, anamnese, consulta, consulta_procedimento, procedimento)]
[Evidências Logs (Back-end/evidencias/)]
[SISAGUA Tratado Sto André]
        │
        ▼
[src/seed_gold_athena.py]
        ├── Preserva part-* do Glue no S3 e grava complementos se ausentes
        ├── Gera gold_correlacao_agua_carie & gold_previsao_campanhas_preventivas
        ├── Gera logs_silver_parquet (Silver particionada) & gold_telemetria_resumo
        └── Registra DDLs no Amazon Athena (lumina_logs_db) via src/athena_gold_queries.sql
```

---

## 2. Contrato das Tabelas Gold (`lumina_logs_db`)

### 2.1 `gold_fluoreto_mensal_eta`

* **Localização S3:** `s3://<BUCKET_GOLD>/sisagua/gold_fluoreto_mensal_eta/`
* **Formato:** `PARQUET` / `SNAPPY`
* **Tabela Athena:** `lumina_logs_db.gold_fluoreto_mensal_eta`
* **Grão (Chave Lógica):** `(ano_referencia, mes_referencia, tipo_abastecimento, nome_forma, nome_eta, tipo_filtracao, ponto_monitoramento)` (chave de preservação Glue: `(ano_referencia, mes_referencia, tipo_abastecimento, nome_eta, ponto_monitoramento)`).
* **Origem:** `src/glue_transformacao/job.py` + complemento mensal de continuidade 2026 (`REDE DE DISTRIBUIÇÃO` / `SAC`) via `src/seed_gold_athena.py`.
* **Consumo:** `lumina_admin` (`id: 1`, `id: 2`, `id: 6`) e queries `C1`–`C4` de `src/athena_gold_queries.sql`.

| Coluna | Tipo Athena/Glue | Nulabilidade | Exemplo / Domínio | Descrição Técnica & Regra de Negócio |
| :--- | :---: | :---: | :--- | :--- |
| `ano_referencia` | `INT` | NOT NULL | `2026` | Ano civil de referência do laudo SISAGUA. |
| `mes_referencia` | `INT` | NOT NULL | `1` a `12` | Mês de referência da coleta/medição. |
| `periodo_data` | `STRING` | NOT NULL | `'2026-01-01'` a `'2026-11-01'` | Data normalizada `YYYY-MM-01` para Time Series. |
| `municipio` | `STRING` | NOT NULL | `'SANTO ANDRE'` | Município em caixa alta (`upper(trim(...))`). |
| `tipo_abastecimento` | `STRING` | NOT NULL | `'SAA'`, `'SAC'` | Modalidade de suprimento (`SAA` ou `SAC`). |
| `nome_forma` | `STRING` | NULL | `'GUSTAVO'`, `'OLHO DAGUA'` | Nome da forma de abastecimento no SISAGUA. |
| `nome_eta` | `STRING` | NULL | `'UTA GUSTAVO'`, `'OLHO DAGUA'` | Nome da ETA/UTA ou forma de abastecimento (fallback para `nome_forma`). |
| `tipo_filtracao` | `STRING` | NULL | `'SEM FILTRAÇÃO'`, `'FILTRAÇÃO RÁPIDA'`, `'NÃO INFORMADO'` | Tecnologia de filtração empregada. |
| `ponto_monitoramento` | `STRING` | NOT NULL | `'SAÍDA DO TRATAMENTO'`, `'REDE DE DISTRIBUIÇÃO'`, `'PONTO DE CONSUMO'` | Ponto físico da coleta da amostra. |
| `concentracao_fluoreto_p95` | `DOUBLE` | NOT NULL | `0.14` a `0.78` (`0.0` se censurado) | Máximo de `Percentil 95` para Fluoreto (mg/L); linhas com P95 nulo são descartadas. |
| `amostras_analisadas` | `INT` | NOT NULL | `14` a `152` (default `0`) | Quantidade de amostras no mês (`Número de amostras analisadas`). |
| `amostras_acima_vmp` | `INT` | NOT NULL | `0`, `1` | Quantidade de amostras > 1,5 mg/L (`Número de dados > 1,5 mg/L`). |
| `temperatura_media_c` | `DOUBLE` | NULL | `21.5` a `27.4` (°C) | Média das temperaturas máximas diárias no mês (campo contendo `'temperatura'`). |
| `status_conformidade` | `STRING` | NOT NULL | `'Sub-ótimo (Risco Cárie)'`, `'Ótimo (Ideal)'`, `'Supra-ótimo (Atenção)'`, `'Inaceitável (VMP Excedido)'`, `'Indeterminado'` | Classificação Portaria GM/MS nº 888/2021 e consenso CECOL. |

---

### 2.2 `gold_parametros_agua_resumo`

* **Localização S3:** `s3://<BUCKET_GOLD>/sisagua/gold_parametros_agua_resumo/`
* **Formato:** `PARQUET` / `SNAPPY`
* **Tabela Athena:** `lumina_logs_db.gold_parametros_agua_resumo`
* **Grão (Chave Lógica):** `(ano_referencia, mes_referencia, tipo_abastecimento, nome_eta, ponto_monitoramento, parametro, campo_metrica)`
* **Origem:** `src/glue_transformacao/job.py` + complemento em `src/seed_gold_athena.py`.
* **Consumo:** Query `C5` de `src/athena_gold_queries.sql` (evolução multiparâmetro em `SAA` para `Percentil 95`).

| Coluna | Tipo Athena/Glue | Nulabilidade | Exemplo / Domínio | Descrição Técnica & Regra de Negócio |
| :--- | :---: | :---: | :--- | :--- |
| `ano_referencia` | `INT` | NOT NULL | `2026` | Ano civil de referência. |
| `mes_referencia` | `INT` | NOT NULL | `1` a `12` | Mês de referência. |
| `periodo_data` | `STRING` | NOT NULL | `'2026-01-01'` a `'2026-11-01'` | Data normalizada `YYYY-MM-01`. |
| `tipo_abastecimento` | `STRING` | NOT NULL | `'SAA'`, `'SAC'` | Modalidade de suprimento hídrico. |
| `nome_forma` | `STRING` | NULL | `'GUSTAVO'`, `'OLHO DAGUA'` | Nome da forma de abastecimento. |
| `nome_eta` | `STRING` | NULL | `'UTA GUSTAVO'`, `'OLHO DAGUA'` | Nome da ETA/UTA (fallback `nome_forma`). |
| `ponto_monitoramento` | `STRING` | NOT NULL | `'SAÍDA DO TRATAMENTO'`, `'REDE DE DISTRIBUIÇÃO'`, `'PONTO DE CONSUMO'` | Local da coleta. |
| `parametro` | `STRING` | NOT NULL | `'Fluoreto (mg/L)'`, `'Cloro Residual Livre (mg/L)'`, `'Turbidez (uT)'`, `'pH'`, `'Cor (uH)'` | Parâmetro físico-químico filtrado. |
| `campo_metrica` | `STRING` | NOT NULL | `'Percentil 95'`, `'Número de amostras analisadas'` | Grandeza estatística filtrada. |
| `valor_medido` | `DOUBLE` | NOT NULL | `0.74`, `1.38`, `1.45`, `7.2`, `8.5`, `64.0` | Valor numérico convertido de PT-BR (`MENOR_LD`/`MENOR_LQ` = `0.0`). |

---

### 2.3 `gold_correlacao_agua_carie`

* **Localização S3:** `s3://<BUCKET_GOLD>/sisagua/gold_correlacao_agua_carie/`
* **Formato:** `PARQUET` / `SNAPPY`
* **Tabela Athena:** `lumina_logs_db.gold_correlacao_agua_carie`
* **Grão (Chave Lógica):** `(ano_referencia, mes_referencia, bairro, faixa_etaria)`
* **Origem:** `src/seed_gold_athena.py` (`build_correlacao_agua_carie_df`), cruzando `gold_fluoreto_mensal_eta` (`REDE DE DISTRIBUIÇÃO` em `SAA` e mediana mensal de `SAC`) com dados clínicos do MySQL `Lumina` (`cliente.bairro`, `cliente.data_nascimento`, `anamnese.historico_carie`, `consulta`, `consulta_procedimento`, `procedimento` — ou fallback `Banco-de-dados/lumina.sql`).
* **Consumo:** `lumina_client` (Pergunta 1 — painéis `id: 1` a `id: 6` e filtros `bairro`, `eta`, `sistema`, `faixa_etaria`, `status`), `lumina_admin` (`id: 4`, `id: 5`, `id: 7`, `id: 11`) e Query `P1` de `src/athena_gold_queries.sql`.

| Coluna | Tipo Athena/Glue | Nulabilidade | Exemplo / Domínio | Descrição Técnica & Regra de Negócio |
| :--- | :---: | :---: | :--- | :--- |
| `ano_referencia` | `INT` | NOT NULL | `2026` | Ano civil de referência. |
| `mes_referencia` | `INT` | NOT NULL | `1` a `11` | Mês de referência. |
| `periodo_data` | `STRING` | NOT NULL | `'2026-01-01'` a `'2026-11-01'` | Data normalizada `YYYY-MM-01`. |
| `bairro` | `STRING` | NOT NULL | `'Vila Luzita'`, `'Centro'`, `'Paraíso'` | Bairro de residência do paciente em Santo André (`cliente.bairro`). |
| `nome_eta` | `STRING` | NOT NULL | `'OLHO DAGUA'`, `'UTA GUSTAVO'`, `'SAC'` | ETA/UTA ou SAC mapeada ao bairro via `BAIRRO_ETA_MAP`. |
| `tipo_abastecimento` | `STRING` | NOT NULL | `'SAA'`, `'SAC'` | Modalidade de abastecimento do bairro. |
| `faixa_etaria` | `STRING` | NOT NULL | `'Infantil (0-12)'`, `'Adolescente (13-17)'`, `'Adulto (18-59)'`, `'Idoso (60+)'` | Faixa etária calculada sobre `cliente.data_nascimento`. |
| `concentracao_fluoreto_p95` | `DOUBLE` | NOT NULL | `0.14` a `0.74` (mg/L) | P95 de fluoreto na rede (`SAA`) ou mediana mensal (`SAC`). |
| `status_conformidade` | `STRING` | NOT NULL | `'Sub-ótimo (Risco Cárie)'`, `'Ótimo (Ideal)'`, etc. | Classificação Portaria GM/MS 888 / CECOL. |
| `total_pacientes` | `INT` | NOT NULL | `>= 1` | Pacientes monitorados na coorte `bairro × faixa_etaria`. |
| `pacientes_com_carie` | `INT` | NOT NULL | `0` a `total_pacientes` | Pacientes com `anamnese.historico_carie = 1`. |
| `taxa_carie_pct` | `DOUBLE` | NOT NULL | `0.0` a `100.0` (%) | `ROUND(100.0 * pacientes_com_carie / total_pacientes, 2)`. |
| `consultas_restauracao_canal` | `INT` | NOT NULL | `0`, `1`, `2`, ... | Consultas distintas no mês com `'Restauração em Resina'` ou `'Tratamento de Canal'`. |
| `indice_risco_ambiental` | `DOUBLE` | NOT NULL | `0.0` a `100.0` | Score 0–100 combinando déficit de fluoreto (peso `0.45`) e `taxa_carie_pct` (peso `0.55`). |
| `risco_relativo_vs_otimo` | `DOUBLE` | NOT NULL | Ex.: `1.00`, `2.35` | Razão frente à taxa de cárie da faixa ótima (`0.55–0.84 mg/L`) na `UTA GUSTAVO`. |
| `prioridade_campanha` | `STRING` | NOT NULL | `'Crítica'`, `'Alta'`, `'Moderada'`, `'Monitoramento'` | Prioridade prescritiva da coorte. |
| `acao_preventiva_recomendada` | `STRING` | NOT NULL | Texto orientativo | Recomendação clínica para a equipe (especializada para `'Infantil (0-12)'` quando `'Crítica'`). |

---

### 2.4 `gold_previsao_campanhas_preventivas`

* **Localização S3:** `s3://<BUCKET_GOLD>/sisagua/gold_previsao_campanhas_preventivas/`
* **Formato:** `PARQUET` / `SNAPPY`
* **Tabela Athena:** `lumina_logs_db.gold_previsao_campanhas_preventivas`
* **Grão (Chave Lógica):** `(ano_referencia, mes_referencia, bairro)`
* **Origem:** `src/seed_gold_athena.py` (`build_previsao_campanhas_df`), consumindo a série mensal de fluoreto por ETA/SAC e os agregados por bairro do mês-base de `gold_correlacao_agua_carie`.
* **Consumo:** `lumina_client` (Pergunta 2 — painéis `id: 7`, `id: 8` e filtros `prioridade`, `mes`), `lumina_admin` (Camada 3 Preditiva `id: 8`–`id: 10` e Camada 4 Prescritiva `id: 12`–`id: 13`) e queries `P2`–`P4` de `src/athena_gold_queries.sql`.

| Coluna | Tipo Athena/Glue | Nulabilidade | Exemplo / Domínio | Descrição Técnica & Regra de Negócio |
| :--- | :---: | :---: | :--- | :--- |
| `periodo_data` | `STRING` | NOT NULL | `'2026-01-01'` a `'2027-02-01'` | Data normalizada `YYYY-MM-01`. |
| `ano_referencia` | `INT` | NOT NULL | `2026`, `2027` | Ano de referência (`2026` no histórico e dez/2026; `2027` em jan–fev/2027). |
| `mes_referencia` | `INT` | NOT NULL | `1` a `12` | Mês de referência. |
| `tipo_registro` | `STRING` | NOT NULL | `'REAL'`, `'PREVISAO'` | `'REAL'` (histórico `2026-01` a `2026-11`) ou `'PREVISAO'` (`2026-12` a `2027-02`). |
| `bairro` | `STRING` | NOT NULL | `'Vila Luzita'`, `'Centro'`, `'Paraíso'` | Bairro em Santo André. |
| `nome_eta` | `STRING` | NOT NULL | `'OLHO DAGUA'`, `'UTA GUSTAVO'`, `'SAC'` | ETA/UTA ou SAC responsável. |
| `tipo_abastecimento` | `STRING` | NOT NULL | `'SAA'`, `'SAC'` | Modalidade de suprimento hídrico. |
| `fluoreto_real_mg_l` | `DOUBLE` | NULL | `0.14` a `0.74` (`NULL` em `PREVISAO`) | Concentração real observada (mg/L); nula nos meses projetados. |
| `fluoreto_previsto_mg_l` | `DOUBLE` | NOT NULL | `0.05` a `1.50` (mg/L) | Concentração prevista pelo modelo (média móvel ponderada + sensibilidade térmica + sazonalidade de verão). |
| `erro_absoluto_mae` | `DOUBLE` | NULL | `>= 0.0` | Erro absoluto `|real - previsto|` nos meses `REAL` (`idx >= 1`); `NULL` no 1º mês e em `PREVISAO`. |
| `erro_percentual_mape` | `DOUBLE` | NULL | `>= 0.0` (%) | Erro percentual `100.0 * |real - previsto| / max(real, 0.01)` nos meses `REAL` (`idx >= 1`). |
| `status_previsto` | `STRING` | NOT NULL | `'Sub-ótimo (Risco Cárie)'`, `'Ótimo (Ideal)'`, etc. | Classificação sanitária sobre valor real (`REAL`) ou previsto (`PREVISAO`). |
| `taxa_carie_estimada_pct` | `DOUBLE` | NOT NULL | `0.0` a `100.0` (%) | Taxa-base no histórico; em `PREVISAO`, inclui ajuste de sensibilidade para fluoreto `< 0.55 mg/L`. |
| `pacientes_elegiveis` | `INT` | NOT NULL | `>= 1` | Pacientes elegíveis no bairro no mês-base mais recente. |
| `cenario_baseline_casos` | `INT` | NOT NULL | `>= 0` | Casos esperados sem campanha: `round(pacientes_elegiveis * taxa_carie_estimada_pct / 100.0)`. |
| `cenario_campanha_casos` | `INT` | NOT NULL | `0` a `cenario_baseline_casos` | Casos esperados com campanha preventiva direcionada (What-If). |
| `reducao_estimada_pct` | `DOUBLE` | NOT NULL | `0.0` a `100.0` (%) | Redução percentual efetiva entre baseline e campanha. |
| `prioridade_campanha` | `STRING` | NOT NULL | `'Crítica'`, `'Alta'`, `'Moderada'`, `'Monitoramento'` | Prioridade prescritiva da campanha. |
| `recomendacao_campanha` | `STRING` | NOT NULL | Texto orientativo | Recomendação objetiva para a clínica no período. |

---

### 2.5 `gold_telemetria_resumo`

* **Localização S3:** `s3://<BUCKET_GOLD>/logs/gold_telemetria_resumo/`
* **Formato:** `PARQUET` / `SNAPPY`
* **Tabela Athena:** `lumina_logs_db.gold_telemetria_resumo`
* **Grão (Chave Lógica):** `(event_timestamp [hora], source, service_name, level, http_status, http_method, http_path, client_ip)`
* **Origem:** `src/seed_gold_athena.py` (`build_logs_dataframes`), agregando por hora os logs normalizados da Silver (`logs_silver_parquet`) construídos a partir de `Back-end/evidencias/`.
* **Consumo:** Queries `A1`–`A5` de `src/athena_gold_queries.sql` (observabilidade, taxa de erros HTTP, auditoria de IPs bloqueados e volumetria por serviço).

| Coluna | Tipo Athena/Glue | Nulabilidade | Exemplo / Domínio | Descrição Técnica & Regra de Negócio |
| :--- | :---: | :---: | :--- | :--- |
| `event_timestamp` | `TIMESTAMP` | NOT NULL | `2026-10-15 14:00:00.000` | Timestamp truncado na hora (`floor("h")`). |
| `source` | `STRING` | NOT NULL | `'nginx'`, `'backend'`, `'containers'`, `'system_auth'` | Origem coletora dos eventos. |
| `service_name` | `STRING` | NOT NULL | `'lumina-nginx'`, `'lumina-backend'`, `'lumina-app'`, `'lumina-host'` | Serviço emissor. |
| `level` | `STRING` | NOT NULL | `'INFO'`, `'WARN'`, `'ERROR'` | Severidade do evento. |
| `http_status` | `INT` | NULL | `200`, `201`, `401`, `403`, `404`, `500` | Código HTTP (preenchido para `nginx`). |
| `http_method` | `STRING` | NULL | `'GET'`, `'POST'`, `'PUT'`, `'DELETE'` | Método HTTP (preenchido para `nginx`). |
| `http_path` | `STRING` | NULL | `'/api/usuarios'`, `'/api/consultas'`, `'/admin/config'` | Rota/endpoint HTTP (preenchido para `nginx`). |
| `client_ip` | `STRING` | NULL | `'177.18.29.102'`, `'203.0.113.45'` | IP de origem (preenchido para `nginx` e `system_auth`). |
| `total_ocorrencias` | `BIGINT` | NOT NULL | `>= 1` | Quantidade agregada de eventos na hora. |

---

## 3. Tabelas Silver Registradas no Catálogo Athena (`lumina_logs_db`)

### 3.1 `silver_sisagua_semestral`
* **Localização S3:** `s3://<BUCKET_SILVER>/sisagua/tratado/controle_semestral/` (`PARQUET` / `SNAPPY`)
* **Origem:** `src/glue_transformacao/job.py` (sanitização de nomes de coluna do CSV semestral de Santo André).
* **Consumo:** Painel `id: 3` (*Dados Censurados na Silver MENOR_LD/LQ*) de `lumina_admin` e Query `P5` de `src/athena_gold_queries.sql`.
* **Colunas (36 colunas `STRING`):** `no_regiao`, `sg_uf`, `no_regional`, `no_municipio`, `co_municipio_ibge`, `tp_instituicao`, `sg_instituicao`, `no_instituicao`, `nu_cnpj_instituicao`, `no_escritorio_regional_local`, `nu_cnpj_escritorio_regional_local`, `tp_abastecimento`, `nu_solucao_abastecimento`, `no_solucao_abastecimento`, `no_eta`, `nu_ano`, `nu_semestre`, `tp_trimestre`, `dt_inclusao_registro`, `dt_formulario_cadastro`, `dt_coleta`, `dt_analise`, `pt_monitoramento`, `grupo_parametros`, `paarametro` *(grafia original do CSV)*, `tp_captacao`, `cat_manancial_superficial`, `no_manancial_superficial`, `cat_pt_captacao_subterranea`, `no_pt_captacao_subterranea`, `amostra`, `unidade`, `vmp`, `ld`, `lq`, `resultado`.

### 3.2 `logs_silver_parquet`
* **Localização S3:** `s3://<BUCKET_SILVER>/logs/` (`PARQUET` / `SNAPPY`, particionada por `source`, `year`, `month`, `day`; reparo de partições via `MSCK REPAIR TABLE`).
* **Consumo:** Query `A6` de `src/athena_gold_queries.sql` (drill-down de exceções `ERROR`/`WARN` no backend).
* **Colunas:** `event_timestamp TIMESTAMP`, `level STRING`, `message STRING`, `http_status INT`, `http_method STRING`, `http_path STRING`, `client_ip STRING`, `service_name STRING`, `logger_class STRING`; **Partições:** `source STRING`, `year STRING`, `month STRING`, `day STRING`.

---

## 4. Regras de Negócio da Camada Gold

1. **Classificação Portaria GM/MS nº 888/2021 & Consenso CECOL (`classificar_fluoreto`):**
   * `< 0.55 mg/L` → `'Sub-ótimo (Risco Cárie)'`
   * `0.55` a `0.84 mg/L` → `'Ótimo (Ideal)'`
   * `> 0.84` e `< 1.50 mg/L` → `'Supra-ótimo (Atenção)'`
   * `>= 1.50 mg/L` → `'Inaceitável (VMP Excedido)'`
   * `NULL` → `'Indeterminado'`
2. **Tratamento de Dados Censurados (`MENOR_LD` / `MENOR_LQ`):**
   * Valores iguais a `MENOR_LD` ou `MENOR_LQ` são convertidos em `0.0` mg/L no Glue Job (`parse_sisagua_double`) e no script Python (`parse_valor_sisagua`); vírgulas decimais PT-BR são convertidas para ponto antes do cast para `DOUBLE`.
   * Na tabela `silver_sisagua_semestral`, `resultado` permanece em texto para auditoria da taxa de censura laboratorial.
3. **Índice de Risco Ambiental (`indice_risco_ambiental`):**
   * `comp_agua`: se `p95 < 0.55`, `40.0 + 60.0 * min(1.0, (0.55 - p95) / 0.35)`; se `0.55 <= p95 <= 0.84`, `max(0.0, (0.70 - p95) / 0.15) * 25.0`; se `p95 > 0.84`, `20.0`.
   * `indice_risco_ambiental = round(min(100.0, 0.45 * comp_agua + 0.55 * taxa_carie_pct), 2)`.
   * Prioridades: `Crítica` (`>= 65.0` ou `(p95 < 0.55 e taxa_carie_pct >= 70.0)`), `Alta` (`>= 45.0`), `Moderada` (`>= 25.0`), `Monitoramento` (`< 25.0`).
4. **Risco Relativo (`risco_relativo_vs_otimo`):**
   * `round(taxa_carie_pct / max(taxa_otima_ref, 1.0), 2)`, onde `taxa_otima_ref` é a taxa de cárie agregada na faixa `0.55–0.84 mg/L` da `UTA GUSTAVO` (fallback `25.0%`).
5. **Modelo Preditivo (`MAE` e `MAPE`) e Cenário What-If:**
   * Média móvel ponderada de até 3 meses (`[0.50, 0.30, 0.20]`) + coeficiente térmico empírico `beta` limitado a `[-0.015, +0.015]` + ajuste sazonal de verão em `PREVISAO` (`-0.105` para `OLHO DAGUA`, `-0.015` para `SAC`/`UTA GUSTAVO`, amortecido por `0.85^step`), limitado a `[0.05, 1.50]`.
   * Validação *one-step-ahead* na série `REAL` (`idx >= 1`): `erro_absoluto_mae = round(|real - previsto|, 4)` e `erro_percentual_mape = round(100.0 * |real - previsto| / max(real, 0.01), 2)`.
   * What-If: `cenario_baseline_casos = round(pacientes_elegiveis * taxa_carie_estimada_pct / 100.0)`; reduções nominais por prioridade (`Crítica: 38%`, `Alta: 32%`, `Moderada: 22%`, `Monitoramento: 12%`), garantindo redução discreta mínima de 1 caso quando `baseline >= 2` (ou para `0` quando `baseline == 1` em `Crítica`/`Alta`).

---

## 5. Matriz de Consumo nos Painéis Grafana e Queries Athena

| Consumidor | Escopo / Camada | Tabelas Utilizadas (`lumina_logs_db`) |
| :--- | :--- | :--- |
| **Grafana Cliente (`lumina_client`)** | Pergunta 1 (Risco Ambiental × Cárie) | `gold_correlacao_agua_carie` (painéis `1`–`6`) |
| **Grafana Cliente (`lumina_client`)** | Pergunta 2 (Orientação e Previsão de Campanhas) | `gold_previsao_campanhas_preventivas` (painéis `7`–`8`) + `gold_correlacao_agua_carie` (filtro `faixa_etaria`) |
| **Grafana Admin (`lumina_admin`)** | Camada 1 — Descritiva | `gold_fluoreto_mensal_eta` (`1`, `2`), `silver_sisagua_semestral` (`3`), `gold_correlacao_agua_carie` (`4`, `5`) |
| **Grafana Admin (`lumina_admin`)** | Camada 2 — Diagnóstica | `gold_fluoreto_mensal_eta` (`6`), `gold_correlacao_agua_carie` (`7`) |
| **Grafana Admin (`lumina_admin`)** | Camada 3 — Preditiva | `gold_previsao_campanhas_preventivas` (`8`, `9`, `10`) |
| **Grafana Admin (`lumina_admin`)** | Camada 4 — Prescritiva | `gold_correlacao_agua_carie` (`11`), `gold_previsao_campanhas_preventivas` (`12`, `13`) |
| **Athena SQL (`src/athena_gold_queries.sql`)** | Consultas Cliente (`C1`–`C5`), Admin Telemetria (`A1`–`A6`) e Preditiva (`P1`–`P5`) | Todas as 5 tabelas Gold + `silver_sisagua_semestral` + `logs_silver_parquet` |
