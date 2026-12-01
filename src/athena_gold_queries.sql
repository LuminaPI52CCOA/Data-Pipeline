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

-- ------------------------------------------------------------------------------
-- 6. Tabela Gold 4: Correlacao Agua x Carie por Bairro, ETA e Faixa Etaria
-- ------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_correlacao_agua_carie (
    ano_referencia INT COMMENT 'Ano civil de referencia (2026)',
    mes_referencia INT COMMENT 'Mes de referencia (1 a 11)',
    periodo_data STRING COMMENT 'Data normalizada YYYY-MM-01',
    bairro STRING COMMENT 'Bairro de residencia do paciente em Santo Andre',
    nome_eta STRING COMMENT 'ETA/UTA ou SAC responsavel pelo abastecimento',
    tipo_abastecimento STRING COMMENT 'SAA (Rede Publica) ou SAC (Solucao Alternativa)',
    faixa_etaria STRING COMMENT 'Infantil (0-12), Adolescente (13-17), Adulto (18-59), Idoso (60+)',
    concentracao_fluoreto_p95 DOUBLE COMMENT 'Percentil 95 de Fluoreto na rede/ponto (mg/L)',
    status_conformidade STRING COMMENT 'Classificacao Portaria GM/MS 888 / CECOL',
    total_pacientes INT COMMENT 'Pacientes monitorados na coorte bairro x faixa etaria',
    pacientes_com_carie INT COMMENT 'Pacientes com historico de carie na anamnese',
    taxa_carie_pct DOUBLE COMMENT 'Taxa percentual de historico de carie (%)',
    consultas_restauracao_canal INT COMMENT 'Consultas de Restauracao em Resina ou Tratamento de Canal no mes',
    indice_risco_ambiental DOUBLE COMMENT 'Score 0-100 combinando deficit de fluoreto (<0,55 mg/L) e taxa de carie',
    risco_relativo_vs_otimo DOUBLE COMMENT 'Razao da taxa de carie frente a faixa otima (0,55-0,84 mg/L)',
    prioridade_campanha STRING COMMENT 'Critica, Alta, Moderada ou Monitoramento',
    acao_preventiva_recomendada STRING COMMENT 'Orientacao pratica para equipe clinica'
)
STORED AS PARQUET
LOCATION 's3://<BUCKET_GOLD>/sisagua/gold_correlacao_agua_carie/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- ------------------------------------------------------------------------------
-- 7. Tabela Gold 5: Previsao de Fluoreto e Campanhas Preventivas (What-If)
-- ------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_previsao_campanhas_preventivas (
    periodo_data STRING COMMENT 'Data normalizada YYYY-MM-01',
    ano_referencia INT COMMENT 'Ano de referencia (2026 ou 2027)',
    mes_referencia INT COMMENT 'Mes de referencia (1 a 12)',
    tipo_registro STRING COMMENT 'REAL (historico 2026) ou PREVISAO (2026-12 a 2027-02)',
    bairro STRING COMMENT 'Bairro em Santo Andre',
    nome_eta STRING COMMENT 'ETA/UTA ou SAC',
    tipo_abastecimento STRING COMMENT 'SAA ou SAC',
    fluoreto_real_mg_l DOUBLE COMMENT 'Concentracao real de fluoreto (NULL em PREVISAO)',
    fluoreto_previsto_mg_l DOUBLE COMMENT 'Concentracao prevista pelo modelo (mg/L)',
    erro_absoluto_mae DOUBLE COMMENT 'Erro absoluto |real - previsto| nos meses reais',
    erro_percentual_mape DOUBLE COMMENT 'Erro percentual absoluto nos meses reais (%)',
    status_previsto STRING COMMENT 'Classificacao sanitaria prevista',
    taxa_carie_estimada_pct DOUBLE COMMENT 'Taxa de carie estimada (%)',
    pacientes_elegiveis INT COMMENT 'Pacientes elegiveis no bairro',
    cenario_baseline_casos INT COMMENT 'Casos esperados sem campanha preventiva',
    cenario_campanha_casos INT COMMENT 'Casos esperados com campanha preventiva direcionada',
    reducao_estimada_pct DOUBLE COMMENT 'Reducao percentual estimada no cenario What-If',
    prioridade_campanha STRING COMMENT 'Critica, Alta, Moderada ou Monitoramento',
    recomendacao_campanha STRING COMMENT 'Acao preventiva recomendada para o periodo'
)
STORED AS PARQUET
LOCATION 's3://<BUCKET_GOLD>/sisagua/gold_previsao_campanhas_preventivas/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- ------------------------------------------------------------------------------
-- 8. Tabela Silver SISAGUA Semestral (Auditoria de Dados Censurados MENOR_LD/LQ)
-- ------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.silver_sisagua_semestral (
    no_regiao STRING,
    sg_uf STRING,
    no_regional STRING,
    no_municipio STRING,
    co_municipio_ibge STRING,
    tp_instituicao STRING,
    sg_instituicao STRING,
    no_instituicao STRING,
    nu_cnpj_instituicao STRING,
    no_escritorio_regional_local STRING,
    nu_cnpj_escritorio_regional_local STRING,
    tp_abastecimento STRING,
    nu_solucao_abastecimento STRING,
    no_solucao_abastecimento STRING,
    no_eta STRING,
    nu_ano STRING,
    nu_semestre STRING,
    tp_trimestre STRING,
    dt_inclusao_registro STRING,
    dt_formulario_cadastro STRING,
    dt_coleta STRING,
    dt_analise STRING,
    pt_monitoramento STRING,
    grupo_parametros STRING,
    paarametro STRING,
    tp_captacao STRING,
    cat_manancial_superficial STRING,
    no_manancial_superficial STRING,
    cat_pt_captacao_subterranea STRING,
    no_pt_captacao_subterranea STRING,
    amostra STRING,
    unidade STRING,
    vmp STRING,
    ld STRING,
    lq STRING,
    resultado STRING
)
STORED AS PARQUET
LOCATION 's3://<BUCKET_SILVER>/sisagua/tratado/controle_semestral/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);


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


-- ==============================================================================
-- QUERIES ANALITICAS / PREDITIVAS / PRESCRITIVAS (Agua x Carie & What-If)
-- ==============================================================================

-- P1. Correlacao Ambiental por ETA (Taxa de Carie vs Fluoreto Medio na Rede)
WITH coorte AS (
    SELECT
        bairro,
        nome_eta,
        faixa_etaria,
        MAX(total_pacientes) AS total_pacientes,
        MAX(pacientes_com_carie) AS pacientes_com_carie,
        AVG(concentracao_fluoreto_p95) AS fluoreto_medio
    FROM lumina_logs_db.gold_correlacao_agua_carie
    GROUP BY bairro, nome_eta, faixa_etaria
)
SELECT
    nome_eta,
    SUM(total_pacientes) AS total_pacientes,
    SUM(pacientes_com_carie) AS pacientes_com_carie,
    ROUND(100.0 * SUM(pacientes_com_carie) / NULLIF(SUM(total_pacientes), 0), 1) AS taxa_carie_pct,
    ROUND(AVG(fluoreto_medio), 3) AS fluoreto_medio_mg_l
FROM coorte
GROUP BY nome_eta
ORDER BY taxa_carie_pct DESC;

-- P2. Serie Temporal Real + Previsao (Proximos 3 Meses)
SELECT
    CAST(date_parse(periodo_data, '%Y-%m-%d') AS TIMESTAMP) AS time,
    nome_eta || ' (' || tipo_registro || ')' AS serie,
    ROUND(AVG(COALESCE(fluoreto_real_mg_l, fluoreto_previsto_mg_l)), 3) AS fluoreto_mg_l
FROM lumina_logs_db.gold_previsao_campanhas_preventivas
GROUP BY 1, 2
ORDER BY 1 ASC, 2 ASC;

-- P3. Avaliacao Preditiva (MAE e MAPE por Bairro / ETA)
SELECT
    bairro,
    nome_eta,
    tipo_abastecimento,
    ROUND(AVG(erro_absoluto_mae), 4) AS mae_mg_l,
    ROUND(AVG(erro_percentual_mape), 2) AS mape_pct
FROM lumina_logs_db.gold_previsao_campanhas_preventivas
WHERE tipo_registro = 'REAL'
  AND erro_absoluto_mae IS NOT NULL
GROUP BY bairro, nome_eta, tipo_abastecimento
ORDER BY mae_mg_l DESC;

-- P4. Simulacao Prescritiva What-If (Proximos 3 Meses: Sem Campanha vs Com Campanha)
SELECT
    nome_eta,
    prioridade_campanha,
    SUM(cenario_baseline_casos) AS casos_sem_campanha,
    SUM(cenario_campanha_casos) AS casos_com_campanha,
    SUM(cenario_baseline_casos - cenario_campanha_casos) AS casos_evitados_estimados
FROM lumina_logs_db.gold_previsao_campanhas_preventivas
WHERE tipo_registro = 'PREVISAO'
GROUP BY nome_eta, prioridade_campanha
ORDER BY casos_evitados_estimados DESC;

-- P5. Qualidade da Base Silver (Taxa de Dados Censurados MENOR_LD / MENOR_LQ)
SELECT
    COUNT(*) AS total_laudos_semestrais,
    COUNT_IF(UPPER(resultado) IN ('MENOR_LD', 'MENOR_LQ')) AS total_censurados,
    COUNT_IF(UPPER(resultado) = 'MENOR_LD') AS total_menor_ld,
    ROUND(100.0 * COUNT_IF(UPPER(resultado) IN ('MENOR_LD', 'MENOR_LQ')) / NULLIF(COUNT(*), 0), 1) AS pct_censurados
FROM lumina_logs_db.silver_sisagua_semestral;
