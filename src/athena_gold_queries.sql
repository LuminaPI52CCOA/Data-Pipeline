-- ==============================================================================
-- AWS Athena - DDLs da Camada Gold/Silver e Queries dos Paineis Grafana (LUMINA)
-- Database: lumina_logs_db | Workgroup recomendado: lumina_workgroup
-- Nota: Substitua <BUCKET_GOLD> e <BUCKET_SILVER> pelos nomes reais dos buckets
--       (ex: lumina-sptech-gold-<ACCOUNT_ID> e lumina-sptech-silver-<ACCOUNT_ID>)
-- ==============================================================================

-- 1. Banco de Dados Analitico
CREATE DATABASE IF NOT EXISTS lumina_logs_db
COMMENT 'Banco analitico do Projeto LUMINA (SISAGUA Gold e Telemetria Silver/Gold)'
LOCATION 's3://<BUCKET_GOLD>/';

-- ------------------------------------------------------------------------------
-- 2. Tabela Gold 1: Fluoreto Mensal por ETA (Santo Andre)
-- ------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_fluoreto_mensal_eta (
    ano_referencia INT COMMENT 'Ano civil de referencia (ex: 2026)',
    mes_referencia INT COMMENT 'Mes de referencia (1 a 12)',
    periodo_data STRING COMMENT 'Data normalizada YYYY-MM-01 para Time Series',
    municipio STRING COMMENT 'Municipio em caixa alta (SANTO ANDRE)',
    tipo_abastecimento STRING COMMENT 'Modalidade (SAA ou SAC)',
    nome_forma STRING COMMENT 'Nome da forma de abastecimento',
    nome_eta STRING COMMENT 'Nome da ETA/UTA ou unidade responsavel',
    tipo_filtracao STRING COMMENT 'Tecnologia de filtracao empregada',
    ponto_monitoramento STRING COMMENT 'SAIDA DO TRATAMENTO, REDE DE DISTRIBUICAO, etc.',
    concentracao_fluoreto_p95 DOUBLE COMMENT 'Percentil 95 de Fluoreto (mg/L)',
    amostras_analisadas INT COMMENT 'Quantidade de amostras no mes',
    amostras_acima_vmp INT COMMENT 'Amostras acima de 1,5 mg/L',
    temperatura_media_c DOUBLE COMMENT 'Media das temperaturas maximas diarias (C)',
    status_conformidade STRING COMMENT 'Classificacao Portaria GM/MS 888 / CECOL'
)
STORED AS PARQUET
LOCATION 's3://<BUCKET_GOLD>/sisagua/gold_fluoreto_mensal_eta/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- ------------------------------------------------------------------------------
-- 3. Tabela Gold 2: Consolidado de Parametros Fisico-Quimicos da Agua
-- ------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_parametros_agua_resumo (
    ano_referencia INT,
    mes_referencia INT,
    periodo_data STRING,
    tipo_abastecimento STRING,
    nome_forma STRING,
    nome_eta STRING,
    ponto_monitoramento STRING,
    parametro STRING COMMENT 'Fluoreto, Cloro Residual Livre, Turbidez, pH, Cor',
    campo_metrica STRING COMMENT 'Percentil 95 ou Numero de amostras analisadas',
    valor_medido DOUBLE
)
STORED AS PARQUET
LOCATION 's3://<BUCKET_GOLD>/sisagua/gold_parametros_agua_resumo/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- ------------------------------------------------------------------------------
-- 4. Tabela Gold 3: Resumo Horario de Telemetria e Logs (Admin)
-- ------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_telemetria_resumo (
    event_timestamp TIMESTAMP COMMENT 'Timestamp truncado por hora (UTC/BRT)',
    source STRING COMMENT 'Origem: nginx, backend, containers, system_auth',
    service_name STRING COMMENT 'Nome do servico emissor',
    level STRING COMMENT 'Severidade: INFO, WARN, ERROR',
    http_status INT COMMENT 'Codigo de resposta HTTP',
    http_method STRING COMMENT 'Metodo HTTP (GET, POST, PUT, DELETE)',
    http_path STRING COMMENT 'Rota/Endpoint requisitado',
    client_ip STRING COMMENT 'IP de origem da requisicao',
    total_ocorrencias BIGINT COMMENT 'Quantidade agregada de eventos na hora'
)
STORED AS PARQUET
LOCATION 's3://<BUCKET_GOLD>/logs/gold_telemetria_resumo/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- ------------------------------------------------------------------------------
-- 5. Tabela Silver: Logs Detalhados em Parquet (Particionada)
-- ------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.logs_silver_parquet (
    event_timestamp TIMESTAMP,
    level STRING,
    message STRING,
    http_status INT,
    http_method STRING,
    http_path STRING,
    client_ip STRING,
    service_name STRING,
    logger_class STRING
)
PARTITIONED BY (
    source STRING,
    year STRING,
    month STRING,
    day STRING
)
STORED AS PARQUET
LOCATION 's3://<BUCKET_SILVER>/logs/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

MSCK REPAIR TABLE lumina_logs_db.logs_silver_parquet;


-- ==============================================================================
-- QUERIES DO PAINEL DO CLIENTE (Qualidade da Agua e Fluoretacao - Santo Andre)
-- ==============================================================================

-- C1. Serie Temporal de Fluoreto (P95) por ETA em Rede Publica (SAA)
SELECT
    CAST(periodo_data AS TIMESTAMP) AS time,
    nome_eta || ' (' || ponto_monitoramento || ')' AS metric,
    AVG(concentracao_fluoreto_p95) AS fluoreto_mg_l
FROM lumina_logs_db.gold_fluoreto_mensal_eta
WHERE tipo_abastecimento = 'SAA'
GROUP BY periodo_data, nome_eta, ponto_monitoramento
ORDER BY time ASC;

-- C2. KPI Atual: Media de Fluoreto, Total de Amostras e Percentual Ideal (SAA)
SELECT
    ROUND(AVG(concentracao_fluoreto_p95), 2) AS media_fluoreto_p95,
    SUM(COALESCE(amostras_analisadas, 0)) AS total_amostras_analisadas,
    SUM(COALESCE(amostras_acima_vmp, 0)) AS total_amostras_acima_vmp,
    ROUND(
        100.0 * SUM(CASE WHEN status_conformidade = 'Ótimo (Ideal)' THEN 1 ELSE 0 END) / COUNT(*),
        1
    ) AS pct_medicoes_ideais
FROM lumina_logs_db.gold_fluoreto_mensal_eta
WHERE tipo_abastecimento = 'SAA';

-- C3. Distribuicao por Status de Conformidade CECOL (SAA + SAC)
SELECT
    status_conformidade,
    COUNT(*) AS total_registros,
    ROUND(AVG(concentracao_fluoreto_p95), 3) AS media_p95
FROM lumina_logs_db.gold_fluoreto_mensal_eta
GROUP BY status_conformidade
ORDER BY total_registros DESC;

-- C4. Tabela Detalhada de Monitoramento por Unidade/ETA (Mais Recentes)
SELECT
    periodo_data,
    tipo_abastecimento,
    nome_eta,
    ponto_monitoramento,
    concentracao_fluoreto_p95,
    amostras_analisadas,
    temperatura_media_c,
    status_conformidade
FROM lumina_logs_db.gold_fluoreto_mensal_eta
ORDER BY periodo_data DESC, tipo_abastecimento ASC, nome_eta ASC;

-- C5. Evolucao dos Demais Parametros Fisico-Quimicos (Cloro, Turbidez, pH, Cor)
SELECT
    CAST(periodo_data AS TIMESTAMP) AS time,
    parametro,
    ROUND(AVG(valor_medido), 3) AS valor_p95_medio
FROM lumina_logs_db.gold_parametros_agua_resumo
WHERE tipo_abastecimento = 'SAA'
  AND campo_metrica = 'Percentil 95'
GROUP BY periodo_data, parametro
ORDER BY time ASC, parametro ASC;


-- ==============================================================================
-- QUERIES DO PAINEL DO ADMIN (Telemetria, Seguranca e Saude da Plataforma)
-- ==============================================================================

-- A1. Serie Temporal de Requisicoes e Erros por Severidade (Gold Telemetria)
SELECT
    event_timestamp AS time,
    level,
    SUM(total_ocorrencias) AS eventos
FROM lumina_logs_db.gold_telemetria_resumo
GROUP BY event_timestamp, level
ORDER BY time ASC;

-- A2. KPIs Executivos da Plataforma (Total de Eventos, Taxa de Erros 5xx/ERROR)
SELECT
    SUM(total_ocorrencias) AS total_eventos,
    SUM(CASE WHEN level = 'ERROR' THEN total_ocorrencias ELSE 0 END) AS total_erros,
    SUM(CASE WHEN level = 'WARN' THEN total_ocorrencias ELSE 0 END) AS total_alertas,
    ROUND(
        100.0 * SUM(CASE WHEN level = 'ERROR' THEN total_ocorrencias ELSE 0 END) / NULLIF(SUM(total_ocorrencias), 0),
        2
    ) AS taxa_erro_pct
FROM lumina_logs_db.gold_telemetria_resumo;

-- A3. Top Endpoints com Falhas HTTP (4xx / 5xx)
SELECT
    http_status,
    http_method,
    http_path,
    SUM(total_ocorrencias) AS total_ocorrencias,
    COUNT(DISTINCT client_ip) AS ips_distintos
FROM lumina_logs_db.gold_telemetria_resumo
WHERE source = 'nginx'
  AND http_status >= 400
GROUP BY http_status, http_method, http_path
ORDER BY total_ocorrencias DESC
LIMIT 20;

-- A4. Auditoria de Seguranca: IPs com Mais Tentativas Bloqueadas / Erros
SELECT
    client_ip,
    SUM(total_ocorrencias) AS total_falhas,
    MIN(event_timestamp) AS primeira_ocorrencia,
    MAX(event_timestamp) AS ultima_ocorrencia,
    ARRAY_AGG(DISTINCT http_path) AS rotas_acessadas
FROM lumina_logs_db.gold_telemetria_resumo
WHERE http_status IN (401, 403, 404, 500)
   OR (source = 'system_auth' AND level IN ('WARN', 'ERROR'))
GROUP BY client_ip
ORDER BY total_falhas DESC
LIMIT 15;

-- A5. Volumetria por Servico e Severidade
SELECT
    service_name,
    source,
    level,
    SUM(total_ocorrencias) AS total_eventos
FROM lumina_logs_db.gold_telemetria_resumo
GROUP BY service_name, source, level
ORDER BY total_eventos DESC;

-- A6. Ultimas Excecoes Detalhadas no Backend (Drill-down Silver)
SELECT
    event_timestamp,
    service_name,
    logger_class,
    message
FROM lumina_logs_db.logs_silver_parquet
WHERE source = 'backend'
  AND level IN ('ERROR', 'WARN')
ORDER BY event_timestamp DESC
LIMIT 50;
