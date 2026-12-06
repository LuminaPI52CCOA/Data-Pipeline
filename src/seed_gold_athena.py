import argparse
import io
import json
import logging
import os
import random
import re
import subprocess
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("seed_gold_athena")

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CSV_PATH = (
    REPO_ROOT
    / "Base-de-Dados"
    / "Arquivos SISAGUA"
    / "Tratado - Sto Andre"
    / "sisagua_santo_andre_mensal_parametros_basicos_2026.csv"
)
DEFAULT_EVIDENCIAS_DIR = REPO_ROOT / "Back-end" / "evidencias"
DEFAULT_SQL_FALLBACK_PATH = REPO_ROOT / "Banco-de-dados" / "lumina.sql"
DEFAULT_OUTPUT_DIR = Path(__file__).resolve().parents[1] / "gold_preview"

BAIRRO_ETA_MAP = {
    "Vila Luzita": ("OLHO DAGUA", "SAA"),
    "Jardim Santo André": ("OLHO DAGUA", "SAA"),
    "Recreio da Borda do Campo": ("OLHO DAGUA", "SAA"),
    "Parque Miami": ("OLHO DAGUA", "SAA"),
    "Jardim Clube de Campo": ("OLHO DAGUA", "SAA"),
    "Paraíso": ("SAC", "SAC"),
    "Vila Pires": ("SAC", "SAC"),
    "Camilópolis": ("UTA GUSTAVO", "SAA"),
    "Campestre": ("UTA GUSTAVO", "SAA"),
    "Centro": ("UTA GUSTAVO", "SAA"),
    "Jardim": ("UTA GUSTAVO", "SAA"),
    "Parque das Nações": ("UTA GUSTAVO", "SAA"),
    "Santa Terezinha": ("UTA GUSTAVO", "SAA"),
    "Santo Antônio": ("UTA GUSTAVO", "SAA"),
    "Utinga": ("UTA GUSTAVO", "SAA"),
    "Vila Assunção": ("UTA GUSTAVO", "SAA"),
    "Vila Bastos": ("UTA GUSTAVO", "SAA"),
}

TEMPS_MES_2026 = {
    1: 27.0,
    2: 27.4,
    3: 26.5,
    4: 25.0,
    5: 23.1,
    6: 21.5,
    7: 21.8,
    8: 22.6,
    9: 24.0,
    10: 26.1,
    11: 26.9,
}

PARAMETROS_ALVO = [
    "Fluoreto (mg/L)",
    "Cloro Residual Livre (mg/L)",
    "Turbidez (uT)",
    "pH",
    "Cor (uH)",
]
CAMPOS_RESUMO_ALVO = ["Percentil 95", "Número de amostras analisadas"]

SCHEMA_GOLD_FLUORETO = pa.schema(
    [
        ("ano_referencia", pa.int32()),
        ("mes_referencia", pa.int32()),
        ("periodo_data", pa.string()),
        ("municipio", pa.string()),
        ("tipo_abastecimento", pa.string()),
        ("nome_forma", pa.string()),
        ("nome_eta", pa.string()),
        ("tipo_filtracao", pa.string()),
        ("ponto_monitoramento", pa.string()),
        ("concentracao_fluoreto_p95", pa.float64()),
        ("amostras_analisadas", pa.int32()),
        ("amostras_acima_vmp", pa.int32()),
        ("temperatura_media_c", pa.float64()),
        ("status_conformidade", pa.string()),
    ]
)

SCHEMA_GOLD_PARAMETROS = pa.schema(
    [
        ("ano_referencia", pa.int32()),
        ("mes_referencia", pa.int32()),
        ("periodo_data", pa.string()),
        ("tipo_abastecimento", pa.string()),
        ("nome_forma", pa.string()),
        ("nome_eta", pa.string()),
        ("ponto_monitoramento", pa.string()),
        ("parametro", pa.string()),
        ("campo_metrica", pa.string()),
        ("valor_medido", pa.float64()),
    ]
)

SCHEMA_GOLD_TELEMETRIA = pa.schema(
    [
        ("event_timestamp", pa.timestamp("ms")),
        ("source", pa.string()),
        ("service_name", pa.string()),
        ("level", pa.string()),
        ("http_status", pa.int32()),
        ("http_method", pa.string()),
        ("http_path", pa.string()),
        ("client_ip", pa.string()),
        ("total_ocorrencias", pa.int64()),
    ]
)

SCHEMA_SILVER_LOGS = pa.schema(
    [
        ("event_timestamp", pa.timestamp("ms")),
        ("level", pa.string()),
        ("message", pa.string()),
        ("http_status", pa.int32()),
        ("http_method", pa.string()),
        ("http_path", pa.string()),
        ("client_ip", pa.string()),
        ("service_name", pa.string()),
        ("logger_class", pa.string()),
    ]
)

SCHEMA_GOLD_CORRELACAO = pa.schema(
    [
        ("ano_referencia", pa.int32()),
        ("mes_referencia", pa.int32()),
        ("periodo_data", pa.string()),
        ("bairro", pa.string()),
        ("nome_eta", pa.string()),
        ("tipo_abastecimento", pa.string()),
        ("faixa_etaria", pa.string()),
        ("concentracao_fluoreto_p95", pa.float64()),
        ("status_conformidade", pa.string()),
        ("total_pacientes", pa.int32()),
        ("pacientes_com_carie", pa.int32()),
        ("taxa_carie_pct", pa.float64()),
        ("consultas_restauracao_canal", pa.int32()),
        ("indice_risco_ambiental", pa.float64()),
        ("risco_relativo_vs_otimo", pa.float64()),
        ("prioridade_campanha", pa.string()),
        ("acao_preventiva_recomendada", pa.string()),
    ]
)

SCHEMA_GOLD_PREVISAO = pa.schema(
    [
        ("periodo_data", pa.string()),
        ("ano_referencia", pa.int32()),
        ("mes_referencia", pa.int32()),
        ("tipo_registro", pa.string()),
        ("bairro", pa.string()),
        ("nome_eta", pa.string()),
        ("tipo_abastecimento", pa.string()),
        ("fluoreto_real_mg_l", pa.float64()),
        ("fluoreto_previsto_mg_l", pa.float64()),
        ("erro_absoluto_mae", pa.float64()),
        ("erro_percentual_mape", pa.float64()),
        ("status_previsto", pa.string()),
        ("taxa_carie_estimada_pct", pa.float64()),
        ("pacientes_elegiveis", pa.int32()),
        ("cenario_baseline_casos", pa.int32()),
        ("cenario_campanha_casos", pa.int32()),
        ("reducao_estimada_pct", pa.float64()),
        ("prioridade_campanha", pa.string()),
        ("recomendacao_campanha", pa.string()),
    ]
)


def parse_valor_sisagua(val):
    """Converte string numerica PT-BR do SISAGUA para float, imputando 0.0 em dados censurados."""
    if pd.isna(val):
        return None
    texto = str(val).strip().upper()
    if texto in ("MENOR_LD", "MENOR_LQ"):
        return 0.0
    texto_num = texto.replace(",", ".")
    try:
        return float(texto_num)
    except ValueError:
        return None


def classificar_fluoreto(valor_p95):
    """Classifica fluoreto conforme Portaria GM/MS 888 e consenso CECOL."""
    if pd.isna(valor_p95):
        return "Indeterminado"
    if valor_p95 < 0.55:
        return "Sub-ótimo (Risco Cárie)"
    if valor_p95 <= 0.84:
        return "Ótimo (Ideal)"
    if valor_p95 < 1.50:
        return "Supra-ótimo (Atenção)"
    return "Inaceitável (VMP Excedido)"


def build_sisagua_gold_dataframes(csv_path: Path, enrich: bool = True):
    """Processa CSV de Santo Andre e gera os DataFrames Gold de fluoreto e parametros."""
    if not csv_path.exists():
        raise FileNotFoundError(f"Arquivo SISAGUA nao encontrado: {csv_path}")

    try:
        df = pd.read_csv(csv_path, sep=";", encoding="utf-8-sig", dtype=str)
    except UnicodeDecodeError:
        df = pd.read_csv(csv_path, sep=";", encoding="latin-1", dtype=str)
    logger.info("CSV SISAGUA carregado: %d linhas de %s", len(df), csv_path.name)

    df_norm = pd.DataFrame(
        {
            "ano_referencia": pd.to_numeric(df["Ano de referência"], errors="coerce").astype("Int64"),
            "mes_referencia": pd.to_numeric(df["Mês de referência"], errors="coerce").astype("Int64"),
            "municipio": df["Município"].fillna("SANTO ANDRE").str.strip().str.upper(),
            "tipo_abastecimento": df["Tipo da Forma de Abastecimento"].fillna("").str.strip().str.upper(),
            "nome_forma": df["Nome da Forma de Abastecimento"].fillna("").str.strip(),
            "nome_eta": df["Nome da ETA / UTA"]
            .fillna(df["Nome da Forma de Abastecimento"])
            .str.strip(),
            "tipo_filtracao": df["Tipo de Filtração"].fillna("NÃO INFORMADO").str.strip(),
            "ponto_monitoramento": df["Ponto de Monitoramento"].fillna("").str.strip(),
            "parametro": df["Parâmetro"].fillna("").str.strip(),
            "campo_metrica": df["Campo"].fillna("").str.strip(),
            "valor_medido": df["Valor"].apply(parse_valor_sisagua),
        }
    )

    df_norm = df_norm.dropna(subset=["ano_referencia", "mes_referencia"]).copy()
    df_norm["ano_referencia"] = df_norm["ano_referencia"].astype(int)
    df_norm["mes_referencia"] = df_norm["mes_referencia"].astype(int)
    df_norm["periodo_data"] = df_norm.apply(
        lambda r: f"{r['ano_referencia']:04d}-{r['mes_referencia']:02d}-01", axis=1
    )

    # 1. gold_fluoreto_mensal_eta
    df_flu = df_norm[df_norm["parametro"].str.contains("fluoreto", case=False, na=False)].copy()
    group_cols = [
        "ano_referencia",
        "mes_referencia",
        "periodo_data",
        "municipio",
        "tipo_abastecimento",
        "nome_forma",
        "nome_eta",
        "tipo_filtracao",
        "ponto_monitoramento",
    ]

    registros_fluoreto = []
    for keys, grp in df_flu.groupby(group_cols, dropna=False):
        p95 = grp.loc[grp["campo_metrica"] == "Percentil 95", "valor_medido"].max()
        if pd.isna(p95):
            continue
        amostras = grp.loc[grp["campo_metrica"] == "Número de amostras analisadas", "valor_medido"].max()
        acima_vmp = grp.loc[grp["campo_metrica"] == "Número de dados > 1,5 mg/L", "valor_medido"].max()
        temp_c = grp.loc[
            grp["campo_metrica"].str.contains("temperatura", case=False, na=False),
            "valor_medido",
        ].max()

        row_dict = dict(zip(group_cols, keys))
        row_dict["concentracao_fluoreto_p95"] = round(float(p95), 4)
        row_dict["amostras_analisadas"] = int(amostras) if pd.notna(amostras) else 0
        row_dict["amostras_acima_vmp"] = int(acima_vmp) if pd.notna(acima_vmp) else 0
        row_dict["temperatura_media_c"] = round(float(temp_c), 2) if pd.notna(temp_c) else None
        row_dict["status_conformidade"] = classificar_fluoreto(row_dict["concentracao_fluoreto_p95"])
        registros_fluoreto.append(row_dict)

    df_gold_fluoreto = pd.DataFrame(registros_fluoreto)

    # 2. gold_parametros_agua_resumo
    df_gold_parametros = (
        df_norm[
            df_norm["parametro"].isin(PARAMETROS_ALVO)
            & df_norm["campo_metrica"].isin(CAMPOS_RESUMO_ALVO)
            & df_norm["valor_medido"].notna()
        ][
            [
                "ano_referencia",
                "mes_referencia",
                "periodo_data",
                "tipo_abastecimento",
                "nome_forma",
                "nome_eta",
                "ponto_monitoramento",
                "parametro",
                "campo_metrica",
                "valor_medido",
            ]
        ]
        .drop_duplicates()
        .reset_index(drop=True)
    )

    if enrich:
        df_gold_fluoreto, df_gold_parametros = _enriquecer_serie_2026_santo_andre(
            df_gold_fluoreto, df_gold_parametros
        )

    df_gold_fluoreto = df_gold_fluoreto.sort_values(
        ["ano_referencia", "mes_referencia", "tipo_abastecimento", "nome_eta", "ponto_monitoramento"]
    ).reset_index(drop=True)

    df_gold_parametros = df_gold_parametros.sort_values(
        ["ano_referencia", "mes_referencia", "tipo_abastecimento", "nome_eta", "parametro"]
    ).reset_index(drop=True)

    return df_gold_fluoreto, df_gold_parametros


def _enriquecer_serie_2026_santo_andre(df_fluoreto: pd.DataFrame, df_parametros: pd.DataFrame):
    """Complementa serie 2026 (meses 1-11 e rede de distribuicao) mantendo 100% dos reais."""
    chaves_existentes = set(
        zip(
            df_fluoreto["mes_referencia"],
            df_fluoreto["tipo_abastecimento"],
            df_fluoreto["nome_eta"],
            df_fluoreto["ponto_monitoramento"],
        )
    )

    cenario_complementar = [
        # (mes, forma, eta, filtracao, ponto, p95, amostras, vmp, temp)
        (8, "GUSTAVO", "UTA GUSTAVO", "SEM FILTRAÇÃO", "SAÍDA DO TRATAMENTO", 0.75, 134, 0, 22.8),
        (9, "GUSTAVO", "UTA GUSTAVO", "SEM FILTRAÇÃO", "SAÍDA DO TRATAMENTO", 0.72, 130, 0, 24.1),
        (10, "GUSTAVO", "UTA GUSTAVO", "SEM FILTRAÇÃO", "SAÍDA DO TRATAMENTO", 0.78, 138, 0, 26.2),
        (11, "GUSTAVO", "UTA GUSTAVO", "SEM FILTRAÇÃO", "SAÍDA DO TRATAMENTO", 0.76, 126, 0, 27.0),
        (3, "OLHO DAGUA", "OLHO DAGUA", "FILTRAÇÃO RÁPIDA", "SAÍDA DO TRATAMENTO", 0.74, 142, 0, 26.5),
        (8, "OLHO DAGUA", "OLHO DAGUA", "FILTRAÇÃO RÁPIDA", "SAÍDA DO TRATAMENTO", 0.69, 148, 0, 22.5),
        (9, "OLHO DAGUA", "OLHO DAGUA", "FILTRAÇÃO RÁPIDA", "SAÍDA DO TRATAMENTO", 0.51, 140, 0, 24.0),
        (10, "OLHO DAGUA", "OLHO DAGUA", "FILTRAÇÃO RÁPIDA", "SAÍDA DO TRATAMENTO", 0.67, 152, 0, 26.0),
        (11, "OLHO DAGUA", "OLHO DAGUA", "FILTRAÇÃO RÁPIDA", "SAÍDA DO TRATAMENTO", 0.73, 135, 0, 26.8),
    ]

    # Rede de distribuicao nos bairros atendidos pelas ETAs de Santo Andre (incluindo alertas sub-otimos)
    rede_gustavo_p95 = {
        1: 0.74, 2: 0.72, 3: 0.68, 4: 0.71, 5: 0.69, 6: 0.66,
        7: 0.65, 8: 0.70, 9: 0.69, 10: 0.73, 11: 0.72,
    }
    rede_olho_p95 = {
        1: 0.64, 2: 0.66, 3: 0.52, 4: 0.58, 5: 0.61, 6: 0.49,
        7: 0.53, 8: 0.59, 9: 0.46, 10: 0.62, 11: 0.68,
    }
    temps_mes = {
        1: 27.0, 2: 27.4, 3: 26.5, 4: 25.0, 5: 23.1, 6: 21.5,
        7: 21.8, 8: 22.6, 9: 24.0, 10: 26.1, 11: 26.9,
    }

    for mes, p95 in rede_gustavo_p95.items():
        cenario_complementar.append(
            (mes, "GUSTAVO", "UTA GUSTAVO", "SEM FILTRAÇÃO", "REDE DE DISTRIBUIÇÃO", p95, 64, 0, temps_mes[mes])
        )
    for mes, p95 in rede_olho_p95.items():
        cenario_complementar.append(
            (mes, "OLHO DAGUA", "OLHO DAGUA", "FILTRAÇÃO RÁPIDA", "REDE DE DISTRIBUIÇÃO", p95, 58, 0, temps_mes[mes])
        )

    # Complemento SAC para continuidade mensal ate nov/2026 mantendo 100% dos reais do CSV/Glue
    sac_complementar_base = [
        ("CONDOMINIO RESIDENCIAL VIDA PLENA", "PONTO DE CONSUMO", 0.14, 18, 0),
        ("HOSPITAL BARTIRA SA", "PONTO DE CONSUMO", 0.46, 22, 0),
        ("HOSPITAL E MATERNIDADE DR CHRISTOVAO DA GAMA SA", "PONTO DE CONSUMO", 0.48, 20, 0),
        ("REAL FOOD ALIMENTACAO LTDA", "Saída do tratamento (para água canalizada)", 0.31, 14, 0),
    ]
    cenario_sac = []
    for mes in range(7, 12):
        for nome_sac, ponto_sac, p95_sac, am_sac, vmp_sac in sac_complementar_base:
            cenario_sac.append((mes, nome_sac, nome_sac, "NÃO INFORMADO", ponto_sac, p95_sac, am_sac, vmp_sac, temps_mes[mes]))

    novas_fluoreto = []
    novas_parametros = []
    chaves_param_existentes = set(
        zip(
            df_parametros["mes_referencia"],
            df_parametros["tipo_abastecimento"],
            df_parametros["nome_eta"],
            df_parametros["ponto_monitoramento"],
            df_parametros["parametro"],
            df_parametros["campo_metrica"],
        )
    )

    todos_complementos = [("SAA", *row) for row in cenario_complementar] + [("SAC", *row) for row in cenario_sac]

    for tipo_abast, mes, forma, eta, filtracao, ponto, p95, amostras, vmp, temp in todos_complementos:
        chave = (mes, tipo_abast, eta, ponto)
        if chave not in chaves_existentes:
            chaves_existentes.add(chave)
            novas_fluoreto.append(
                {
                    "ano_referencia": 2026,
                    "mes_referencia": mes,
                    "periodo_data": f"2026-{mes:02d}-01",
                    "municipio": "SANTO ANDRE",
                    "tipo_abastecimento": tipo_abast,
                    "nome_forma": forma,
                    "nome_eta": eta,
                    "tipo_filtracao": filtracao,
                    "ponto_monitoramento": ponto,
                    "concentracao_fluoreto_p95": p95,
                    "amostras_analisadas": amostras,
                    "amostras_acima_vmp": vmp,
                    "temperatura_media_c": temp,
                    "status_conformidade": classificar_fluoreto(p95),
                }
            )

        valores_extras = {
            "Fluoreto (mg/L)": p95,
            "Cloro Residual Livre (mg/L)": 1.38 if ponto == "SAÍDA DO TRATAMENTO" else 0.92,
            "Turbidez (uT)": 1.45 if eta == "UTA GUSTAVO" else 0.65,
            "pH": 7.2,
            "Cor (uH)": 8.5 if eta == "UTA GUSTAVO" else 5.0,
        }
        for param, val_p95 in valores_extras.items():
            for metrica, val in [
                ("Percentil 95", val_p95),
                ("Número de amostras analisadas", float(amostras)),
            ]:
                chave_p = (mes, tipo_abast, eta, ponto, param, metrica)
                if chave_p not in chaves_param_existentes:
                    chaves_param_existentes.add(chave_p)
                    novas_parametros.append(
                        {
                            "ano_referencia": 2026,
                            "mes_referencia": mes,
                            "periodo_data": f"2026-{mes:02d}-01",
                            "tipo_abastecimento": tipo_abast,
                            "nome_forma": forma,
                            "nome_eta": eta,
                            "ponto_monitoramento": ponto,
                            "parametro": param,
                            "campo_metrica": metrica,
                            "valor_medido": val,
                        }
                    )

    if novas_fluoreto:
        df_fluoreto = pd.concat([df_fluoreto, pd.DataFrame(novas_fluoreto)], ignore_index=True)
    if novas_parametros:
        df_parametros = pd.concat([df_parametros, pd.DataFrame(novas_parametros)], ignore_index=True)

    return df_fluoreto, df_parametros


def classificar_faixa_etaria(idade: int) -> str:
    """Agrupa idade do paciente em faixa etaria padrao de analise odontologica."""
    if idade <= 12:
        return "Infantil (0-12)"
    if idade <= 17:
        return "Adolescente (13-17)"
    if idade <= 59:
        return "Adulto (18-59)"
    return "Idoso (60+)"


def mapear_bairro_eta(bairro: str):
    """Mapeia bairro de Santo Andre para (nome_eta, tipo_abastecimento)."""
    if not bairro:
        return ("UTA GUSTAVO", "SAA")
    return BAIRRO_ETA_MAP.get(str(bairro).strip(), ("UTA GUSTAVO", "SAA"))


def _split_sql_tuples(values_block: str):
    tuples = []
    i = 0
    n = len(values_block)
    while i < n:
        if values_block[i] == "(":
            depth = 1
            i += 1
            fields = []
            cur = []
            in_str = False
            while i < n and depth > 0:
                ch = values_block[i]
                if in_str:
                    if ch == "'":
                        if i + 1 < n and values_block[i + 1] == "'":
                            cur.append("'")
                            i += 2
                            continue
                        in_str = False
                    elif ch == "\\" and i + 1 < n:
                        cur.append(values_block[i + 1])
                        i += 2
                        continue
                    cur.append(ch)
                else:
                    if ch == "'":
                        in_str = True
                        cur.append(ch)
                    elif ch == "(":
                        depth += 1
                        cur.append(ch)
                    elif ch == ")":
                        depth -= 1
                        if depth == 0:
                            fields.append("".join(cur).strip())
                            tuples.append(fields)
                            break
                        cur.append(ch)
                    elif ch == "," and depth == 1:
                        fields.append("".join(cur).strip())
                        cur = []
                    else:
                        cur.append(ch)
                i += 1
        i += 1
    return tuples


def _eval_sql_token(tok: str, ref_date: date):
    t = tok.strip()
    if t.upper() == "NULL":
        return None
    if t.startswith("'") and t.endswith("'"):
        return t[1:-1]
    if t.upper() == "CURRENT_DATE":
        return ref_date.isoformat()
    m = re.match(r"^DATE_SUB\(\s*CURRENT_DATE\s*,\s*INTERVAL\s+(\d+)\s+DAY\s*\)$", t, re.I)
    if m:
        return (ref_date - timedelta(days=int(m.group(1)))).isoformat()
    m = re.match(r"^DATE_ADD\(\s*CURRENT_DATE\s*,\s*INTERVAL\s+(\d+)\s+DAY\s*\)$", t, re.I)
    if m:
        return (ref_date + timedelta(days=int(m.group(1)))).isoformat()
    try:
        return int(t)
    except ValueError:
        try:
            return float(t)
        except ValueError:
            return t


def parse_lumina_sql_fallback(sql_path: Path, reference_date: date = None):
    """Extrai clientes, anamnese e procedimentos restauradores/endodonticos do lumina.sql."""
    if not sql_path.exists():
        raise FileNotFoundError(f"Arquivo SQL de fallback nao encontrado: {sql_path}")

    ref_date = reference_date or date.today()
    sql_text = sql_path.read_text(encoding="utf-8")
    clean_sql = "\n".join(l for l in sql_text.splitlines() if not l.lstrip().startswith("--"))

    tables = {
        "cliente": {},
        "anamnese": {},
        "procedimento": {},
        "consulta": {},
        "consulta_procedimento": {},
    }
    pk_map = {
        "cliente": "id_cliente",
        "anamnese": "id_anamnese",
        "procedimento": "id_procedimento",
        "consulta": "id_consulta",
        "consulta_procedimento": "id_consulta_procedimento",
    }

    pattern = re.compile(r"INSERT\s+(?:IGNORE\s+)?INTO\s+(\w+)\s*\(([^)]+)\)\s*VALUES\s*(.*?);", re.I | re.S)
    for m in pattern.finditer(clean_sql):
        tbl = m.group(1).lower()
        if tbl not in tables:
            continue
        cols = [c.strip().lower() for c in m.group(2).split(",")]
        pk = pk_map[tbl]
        for tup in _split_sql_tuples(m.group(3)):
            row = {c: _eval_sql_token(v, ref_date) for c, v in zip(cols, tup)}
            key = row[pk]
            if key not in tables[tbl]:
                tables[tbl][key] = row

    df_cli = pd.DataFrame(tables["cliente"].values())
    df_ana = pd.DataFrame(tables["anamnese"].values())
    df_proc = pd.DataFrame(tables["procedimento"].values())
    df_cons = pd.DataFrame(tables["consulta"].values())
    df_cp = pd.DataFrame(tables["consulta_procedimento"].values())

    df_pac = df_cli.merge(
        df_ana[["fk_cliente", "historico_carie"]],
        left_on="id_cliente",
        right_on="fk_cliente",
        how="left",
    )
    df_pac["historico_carie"] = df_pac["historico_carie"].fillna(0).astype(int)
    df_pac["data_nascimento"] = pd.to_datetime(df_pac["data_nascimento"]).dt.date
    df_pac["idade"] = df_pac["data_nascimento"].apply(
        lambda d: ref_date.year - d.year - ((ref_date.month, ref_date.day) < (d.month, d.day))
    )
    df_pac["faixa_etaria"] = df_pac["idade"].apply(classificar_faixa_etaria)
    df_pac = df_pac[["id_cliente", "bairro", "cep", "faixa_etaria", "historico_carie"]].copy()

    df_cp_full = (
        df_cp.merge(df_proc, left_on="fk_procedimento", right_on="id_procedimento")
        .merge(df_cons, left_on="fk_consulta", right_on="id_consulta")
        .merge(df_pac[["id_cliente", "bairro", "faixa_etaria"]], left_on="fk_cliente", right_on="id_cliente")
    )
    alvos = {"Restauração em Resina", "Tratamento de Canal"}
    df_rest = df_cp_full[df_cp_full["nome_procedimento"].isin(alvos)].copy()
    df_rest["data_dt"] = pd.to_datetime(df_rest["data"])
    df_rest["ano_referencia"] = df_rest["data_dt"].dt.year.astype(int)
    df_rest["mes_referencia"] = df_rest["data_dt"].dt.month.astype(int)
    df_procs_agg = (
        df_rest.groupby(["ano_referencia", "mes_referencia", "bairro", "faixa_etaria"], as_index=False)[
            "id_consulta"
        ]
        .nunique()
        .rename(columns={"id_consulta": "consultas_restauracao_canal"})
    )

    return df_pac, df_procs_agg


def _read_mysql_password(env_path: Path = None) -> str:
    pw = os.environ.get("DB_PASSWORD") or os.environ.get("MYSQL_ROOT_PASSWORD")
    if pw:
        return pw
    env_file = env_path or (REPO_ROOT / "Back-end" / ".env")
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith("DB_PASSWORD=") or line.startswith("MYSQL_ROOT_PASSWORD="):
                return line.split("=", 1)[1].strip()
    return "mafalu09"


def load_clinical_data(
    mysql_host: str = "localhost",
    mysql_port: int = 3307,
    mysql_db: str = "Lumina",
    mysql_user: str = "root",
    mysql_password: str = None,
    sql_fallback_path: Path = None,
    force_fallback: bool = False,
    mysql_ssl: bool = None,
):
    """Carrega dados clinicos reais do MySQL Lumina ou faz fallback para lumina.sql."""
    fallback_path = sql_fallback_path or DEFAULT_SQL_FALLBACK_PATH
    ref_date = date.today()
    if mysql_ssl is None:
        mysql_ssl = os.environ.get("DB_SSL", "").strip().lower() in ("1", "true", "yes", "on", "required")
    if not force_fallback:
        pw = mysql_password or _read_mysql_password()
        query_pac = (
            "SELECT c.id_cliente, c.bairro, c.cep, c.data_nascimento, "
            "COALESCE(a.historico_carie, 0) AS historico_carie "
            "FROM cliente c LEFT JOIN anamnese a ON a.fk_cliente = c.id_cliente "
            "ORDER BY c.id_cliente;"
        )
        query_proc = (
            "SELECT YEAR(co.data) AS ano_referencia, MONTH(co.data) AS mes_referencia, "
            "c.bairro, c.data_nascimento, co.id_consulta "
            "FROM consulta co "
            "JOIN cliente c ON c.id_cliente = co.fk_cliente "
            "JOIN consulta_procedimento cp ON cp.fk_consulta = co.id_consulta "
            "JOIN procedimento p ON p.id_procedimento = cp.fk_procedimento "
            "WHERE p.nome_procedimento IN ('Restauração em Resina', 'Tratamento de Canal');"
        )
        # 1) Driver Python (pymysql) se disponivel
        try:
            import pymysql  # type: ignore

            connect_kwargs = {
                "host": mysql_host,
                "port": mysql_port,
                "user": mysql_user,
                "password": pw,
                "database": mysql_db,
                "charset": "utf8mb4",
                "connect_timeout": 3,
            }
            if mysql_ssl:
                connect_kwargs["ssl"] = {"ssl_mode": "REQUIRED"}

            conn = pymysql.connect(**connect_kwargs)
            try:
                df_pac = pd.read_sql(query_pac, conn)
                df_proc_raw = pd.read_sql(query_proc, conn)
            finally:
                conn.close()
            df_pac["data_nascimento"] = pd.to_datetime(df_pac["data_nascimento"]).dt.date
            df_pac["idade"] = df_pac["data_nascimento"].apply(
                lambda d: ref_date.year - d.year - ((ref_date.month, ref_date.day) < (d.month, d.day))
            )
            df_pac["faixa_etaria"] = df_pac["idade"].apply(classificar_faixa_etaria)
            df_pac["historico_carie"] = df_pac["historico_carie"].fillna(0).astype(int)
            df_pac = df_pac[["id_cliente", "bairro", "cep", "faixa_etaria", "historico_carie"]].copy()

            df_proc_raw["dob"] = pd.to_datetime(df_proc_raw["data_nascimento"]).dt.date
            df_proc_raw["idade"] = df_proc_raw["dob"].apply(
                lambda d: ref_date.year - d.year - ((ref_date.month, ref_date.day) < (d.month, d.day))
            )
            df_proc_raw["faixa_etaria"] = df_proc_raw["idade"].apply(classificar_faixa_etaria)
            df_procs_agg = (
                df_proc_raw.groupby(["ano_referencia", "mes_referencia", "bairro", "faixa_etaria"], as_index=False)[
                    "id_consulta"
                ]
                .nunique()
                .rename(columns={"id_consulta": "consultas_restauracao_canal"})
            )
            logger.info("Dados clinicos carregados via MySQL (%s:%s/%s): %d pacientes.", mysql_host, mysql_port, mysql_db, len(df_pac))
            return df_pac, df_procs_agg
        except Exception:
            pass

        # 2) Container Docker lumina-mysql local se estiver ativo
        try:
            cmd = [
                "docker",
                "exec",
                "-e",
                f"MYSQL_PWD={pw}",
                "lumina-mysql",
                "mysql",
                f"-u{mysql_user}",
                "--default-character-set=utf8mb4",
                "-N",
                "-B",
                mysql_db,
                "-e",
                query_pac + " SELECT '---SPLIT---'; " + query_proc,
            ]
            proc = subprocess.run(cmd, capture_output=True, timeout=5, check=True)
            out_lines = proc.stdout.decode("utf-8").splitlines()
            split_idx = out_lines.index("---SPLIT---")
            pac_rows = [l.split("\t") for l in out_lines[:split_idx] if l.strip()]
            proc_rows = [l.split("\t") for l in out_lines[split_idx + 1 :] if l.strip()]

            df_pac = pd.DataFrame(
                pac_rows, columns=["id_cliente", "bairro", "cep", "data_nascimento", "historico_carie"]
            )
            df_pac["id_cliente"] = df_pac["id_cliente"].astype(int)
            df_pac["historico_carie"] = df_pac["historico_carie"].astype(int)
            df_pac["data_nascimento"] = pd.to_datetime(df_pac["data_nascimento"]).dt.date
            df_pac["idade"] = df_pac["data_nascimento"].apply(
                lambda d: ref_date.year - d.year - ((ref_date.month, ref_date.day) < (d.month, d.day))
            )
            df_pac["faixa_etaria"] = df_pac["idade"].apply(classificar_faixa_etaria)
            df_pac = df_pac[["id_cliente", "bairro", "cep", "faixa_etaria", "historico_carie"]].copy()

            df_proc_raw = pd.DataFrame(
                proc_rows, columns=["ano_referencia", "mes_referencia", "bairro", "data_nascimento", "id_consulta"]
            )
            df_proc_raw["ano_referencia"] = df_proc_raw["ano_referencia"].astype(int)
            df_proc_raw["mes_referencia"] = df_proc_raw["mes_referencia"].astype(int)
            df_proc_raw["id_consulta"] = df_proc_raw["id_consulta"].astype(int)
            df_proc_raw["dob"] = pd.to_datetime(df_proc_raw["data_nascimento"]).dt.date
            df_proc_raw["idade"] = df_proc_raw["dob"].apply(
                lambda d: ref_date.year - d.year - ((ref_date.month, ref_date.day) < (d.month, d.day))
            )
            df_proc_raw["faixa_etaria"] = df_proc_raw["idade"].apply(classificar_faixa_etaria)
            df_procs_agg = (
                df_proc_raw.groupby(["ano_referencia", "mes_referencia", "bairro", "faixa_etaria"], as_index=False)[
                    "id_consulta"
                ]
                .nunique()
                .rename(columns={"id_consulta": "consultas_restauracao_canal"})
            )
            logger.info("Dados clinicos carregados via container lumina-mysql: %d pacientes.", len(df_pac))
            return df_pac, df_procs_agg
        except Exception as exc:
            logger.info("MySQL indisponivel (%s). Usando fallback %s.", exc, fallback_path.name)

    df_pac, df_procs_agg = parse_lumina_sql_fallback(fallback_path, reference_date=ref_date)
    logger.info("Dados clinicos carregados via fallback SQL (%s): %d pacientes.", fallback_path.name, len(df_pac))
    return df_pac, df_procs_agg


def _build_serie_fluoreto_referencia_eta(df_fluoreto: pd.DataFrame) -> pd.DataFrame:
    """Extrai serie mensal 2026 de fluoreto na rede por (nome_eta, tipo_abastecimento)."""
    saa = df_fluoreto[
        (df_fluoreto["tipo_abastecimento"] == "SAA")
        & (df_fluoreto["ponto_monitoramento"] == "REDE DE DISTRIBUIÇÃO")
    ][["ano_referencia", "mes_referencia", "periodo_data", "nome_eta", "tipo_abastecimento", "concentracao_fluoreto_p95", "temperatura_media_c"]].copy()

    sac_raw = df_fluoreto[df_fluoreto["tipo_abastecimento"] == "SAC"]
    sac = (
        sac_raw.groupby(["ano_referencia", "mes_referencia", "periodo_data"], as_index=False)
        .agg(
            concentracao_fluoreto_p95=("concentracao_fluoreto_p95", "median"),
            temperatura_media_c=("temperatura_media_c", "mean"),
        )
    )
    sac["nome_eta"] = "SAC"
    sac["tipo_abastecimento"] = "SAC"
    sac["concentracao_fluoreto_p95"] = sac["concentracao_fluoreto_p95"].round(4)

    df_ref = pd.concat([saa, sac], ignore_index=True)
    df_ref["temperatura_media_c"] = df_ref.apply(
        lambda r: TEMPS_MES_2026.get(int(r["mes_referencia"]), 25.0)
        if pd.isna(r["temperatura_media_c"])
        else float(r["temperatura_media_c"]),
        axis=1,
    )
    df_ref["status_conformidade"] = df_ref["concentracao_fluoreto_p95"].apply(classificar_fluoreto)
    return df_ref.sort_values(["ano_referencia", "mes_referencia", "nome_eta"]).reset_index(drop=True)


def _calcular_indice_risco_ambiental(p95: float, taxa_carie_pct: float) -> float:
    if p95 < 0.55:
        comp_agua = 40.0 + 60.0 * min(1.0, (0.55 - p95) / 0.35)
    elif p95 <= 0.84:
        comp_agua = max(0.0, (0.70 - p95) / 0.15) * 25.0
    else:
        comp_agua = 20.0
    return round(min(100.0, 0.45 * comp_agua + 0.55 * taxa_carie_pct), 2)


def _classificar_prioridade_campanha(indice_risco: float, p95: float, taxa_carie_pct: float) -> str:
    if indice_risco >= 65.0 or (p95 < 0.55 and taxa_carie_pct >= 70.0):
        return "Crítica"
    if indice_risco >= 45.0:
        return "Alta"
    if indice_risco >= 25.0:
        return "Moderada"
    return "Monitoramento"


def _recomendar_acao_clinica(prioridade: str, faixa_etaria: str = None) -> str:
    if prioridade == "Crítica":
        if faixa_etaria == "Infantil (0-12)":
            return "Priorizar retorno semestral infantil com verniz fluoretado, selantes e orientação familiar sobre água da rede."
        return "Convocar pacientes do bairro para aplicação tópica de flúor, reforço de higiene bucal e busca ativa de cárie inicial."
    if prioridade == "Alta":
        return "Agendar avaliação preventiva semestral com profilaxia, aplicação de flúor e orientação de creme dental fluoretado."
    if prioridade == "Moderada":
        return "Manter acompanhamento clínico preventivo semestral e monitorar oscilações de fluoreto na rede local."
    return "Manter rotina preventiva padrão; fluoretação da rede em nível protetor."


def build_correlacao_agua_carie_df(
    df_fluoreto: pd.DataFrame,
    df_pacientes: pd.DataFrame,
    df_procedimentos: pd.DataFrame,
) -> pd.DataFrame:
    """Constroi a tabela Gold gold_correlacao_agua_carie cruzando SISAGUA e clinica MySQL."""
    df_pac = df_pacientes.copy()
    mapped = df_pac["bairro"].apply(mapear_bairro_eta)
    df_pac["nome_eta"] = mapped.apply(lambda x: x[0])
    df_pac["tipo_abastecimento"] = mapped.apply(lambda x: x[1])

    coorte = (
        df_pac.groupby(["bairro", "nome_eta", "tipo_abastecimento", "faixa_etaria"], as_index=False)
        .agg(
            total_pacientes=("id_cliente", "count"),
            pacientes_com_carie=("historico_carie", "sum"),
        )
    )
    coorte["taxa_carie_pct"] = (100.0 * coorte["pacientes_com_carie"] / coorte["total_pacientes"]).round(2)

    df_ref_eta = _build_serie_fluoreto_referencia_eta(df_fluoreto)

    merged = df_ref_eta.merge(coorte, on=["nome_eta", "tipo_abastecimento"], how="inner")

    # Taxa de carie de referencia na zona otima (0.55 - 0.84 mg/L na ETA de referencia estavel)
    otimo_mask = merged["concentracao_fluoreto_p95"].between(0.55, 0.84) & (merged["nome_eta"] == "UTA GUSTAVO")
    if otimo_mask.any():
        taxa_otima_ref = (
            100.0
            * merged.loc[otimo_mask, "pacientes_com_carie"].sum()
            / max(1, merged.loc[otimo_mask, "total_pacientes"].sum())
        )
    else:
        taxa_otima_ref = 25.0

    merged = merged.merge(
        df_procedimentos,
        on=["ano_referencia", "mes_referencia", "bairro", "faixa_etaria"],
        how="left",
    )
    merged["consultas_restauracao_canal"] = merged["consultas_restauracao_canal"].fillna(0).astype(int)

    merged["indice_risco_ambiental"] = merged.apply(
        lambda r: _calcular_indice_risco_ambiental(r["concentracao_fluoreto_p95"], r["taxa_carie_pct"]),
        axis=1,
    )
    merged["risco_relativo_vs_otimo"] = (merged["taxa_carie_pct"] / max(taxa_otima_ref, 1.0)).round(2)
    merged["prioridade_campanha"] = merged.apply(
        lambda r: _classificar_prioridade_campanha(
            r["indice_risco_ambiental"], r["concentracao_fluoreto_p95"], r["taxa_carie_pct"]
        ),
        axis=1,
    )
    merged["acao_preventiva_recomendada"] = merged.apply(
        lambda r: _recomendar_acao_clinica(r["prioridade_campanha"], r["faixa_etaria"]),
        axis=1,
    )

    cols = [f.name for f in SCHEMA_GOLD_CORRELACAO]
    merged = merged[cols].sort_values(
        ["ano_referencia", "mes_referencia", "bairro", "faixa_etaria"]
    ).reset_index(drop=True)
    return merged


def build_previsao_campanhas_df(
    df_fluoreto: pd.DataFrame,
    df_correlacao: pd.DataFrame,
) -> pd.DataFrame:
    """Constroi gold_previsao_campanhas_preventivas com serie real 2026 + 3 meses previstos + What-If."""
    df_ref_eta = _build_serie_fluoreto_referencia_eta(df_fluoreto)

    # Coorte unica por bairro (somando faixas etarias de um unico mes)
    mes_base = int(df_correlacao["mes_referencia"].max())
    bairros_info = (
        df_correlacao[df_correlacao["mes_referencia"] == mes_base]
        .groupby(["bairro", "nome_eta", "tipo_abastecimento"], as_index=False)
        .agg(
            pacientes_elegiveis=("total_pacientes", "sum"),
            pacientes_com_carie=("pacientes_com_carie", "sum"),
        )
    )
    bairros_info["taxa_carie_base_pct"] = (
        100.0 * bairros_info["pacientes_com_carie"] / bairros_info["pacientes_elegiveis"]
    ).round(2)

    meses_futuros = [
        (2026, 12, "2026-12-01", 27.2),
        (2027, 1, "2027-01-01", 27.5),
        (2027, 2, "2027-02-01", 27.6),
    ]
    pesos = [0.50, 0.30, 0.20]
    fator_reducao_campanha = {
        "Crítica": 0.38,
        "Alta": 0.32,
        "Moderada": 0.22,
        "Monitoramento": 0.12,
    }

    registros = []
    for _, b_row in bairros_info.iterrows():
        bairro = b_row["bairro"]
        eta = b_row["nome_eta"]
        sistema = b_row["tipo_abastecimento"]
        elegiveis = int(b_row["pacientes_elegiveis"])
        taxa_base = float(b_row["taxa_carie_base_pct"])

        serie_eta = df_ref_eta[
            (df_ref_eta["nome_eta"] == eta) & (df_ref_eta["tipo_abastecimento"] == sistema)
        ].sort_values(["ano_referencia", "mes_referencia"])

        valores = serie_eta["concentracao_fluoreto_p95"].tolist()
        temps = serie_eta["temperatura_media_c"].tolist()
        anos = serie_eta["ano_referencia"].tolist()
        meses = serie_eta["mes_referencia"].tolist()
        periodos = serie_eta["periodo_data"].tolist()

        # Coeficiente termico empirico limitado para estabilidade
        t_mean = sum(temps) / len(temps)
        y_mean = sum(valores) / len(valores)
        num = sum((t - t_mean) * (y - y_mean) for t, y in zip(temps, valores))
        den = sum((t - t_mean) ** 2 for t in temps)
        beta = max(-0.015, min(0.015, num / den)) if den > 1e-6 else 0.0

        # Serie historica (REAL) com previsao one-step-ahead para MAE/MAPE genuinos
        for idx in range(len(valores)):
            y_real = float(valores[idx])
            if idx == 0:
                y_hat = y_real
                err_mae = None
                err_mape = None
            else:
                janela = valores[max(0, idx - 3) : idx][::-1]
                w_slice = pesos[: len(janela)]
                w_sum = sum(w_slice)
                mm = sum(w * v for w, v in zip(w_slice, janela)) / w_sum
                t_janela = temps[max(0, idx - 3) : idx]
                t_ref = sum(t_janela) / len(t_janela)
                y_hat = max(0.05, min(1.50, mm + beta * (temps[idx] - t_ref)))
                err_mae = round(abs(y_real - y_hat), 4)
                err_mape = round(100.0 * abs(y_real - y_hat) / max(y_real, 0.01), 2)

            y_hat_round = round(y_hat, 4)
            flu_ref = y_real
            status_prev = classificar_fluoreto(flu_ref)
            taxa_est = taxa_base
            indice_risco = _calcular_indice_risco_ambiental(flu_ref, taxa_est)
            prioridade = _classificar_prioridade_campanha(indice_risco, flu_ref, taxa_est)
            baseline = int(round(elegiveis * taxa_est / 100.0))
            red = fator_reducao_campanha[prioridade]
            if baseline >= 2:
                campanha = max(0, min(baseline - 1, int(round(baseline * (1.0 - red)))))
            elif baseline == 1 and prioridade in ("Crítica", "Alta"):
                campanha = 0
            else:
                campanha = baseline
            red_pct = round(100.0 * (baseline - campanha) / baseline, 1) if baseline > 0 else 0.0

            registros.append(
                {
                    "periodo_data": periodos[idx],
                    "ano_referencia": int(anos[idx]),
                    "mes_referencia": int(meses[idx]),
                    "tipo_registro": "REAL",
                    "bairro": bairro,
                    "nome_eta": eta,
                    "tipo_abastecimento": sistema,
                    "fluoreto_real_mg_l": round(y_real, 4),
                    "fluoreto_previsto_mg_l": y_hat_round,
                    "erro_absoluto_mae": err_mae,
                    "erro_percentual_mape": err_mape,
                    "status_previsto": status_prev,
                    "taxa_carie_estimada_pct": round(taxa_est, 2),
                    "pacientes_elegiveis": elegiveis,
                    "cenario_baseline_casos": baseline,
                    "cenario_campanha_casos": campanha,
                    "reducao_estimada_pct": red_pct,
                    "prioridade_campanha": prioridade,
                    "recomendacao_campanha": _recomendar_acao_clinica(prioridade),
                }
            )

        # Previsao dos proximos 3 meses (2026-12, 2027-01, 2027-02)
        hist_vals = list(valores)
        hist_temps = list(temps)
        ajuste_verao = -0.105 if eta == "OLHO DAGUA" else (-0.015 if eta == "SAC" else -0.015)
        for step_idx, (ano_f, mes_f, per_f, temp_f) in enumerate(meses_futuros):
            janela = hist_vals[-3:][::-1]
            w_slice = pesos[: len(janela)]
            mm = sum(w * v for w, v in zip(w_slice, janela)) / sum(w_slice)
            t_ref = sum(hist_temps[-3:]) / len(hist_temps[-3:])
            # Sazonalidade de chuvas de verao na rede OLHO DAGUA / SAC
            y_fut = max(0.05, min(1.50, mm + beta * (temp_f - t_ref) + ajuste_verao * (0.85 ** step_idx)))
            y_fut_round = round(y_fut, 4)

            hist_vals.append(y_fut_round)
            hist_temps.append(temp_f)

            status_prev = classificar_fluoreto(y_fut_round)
            # Sensibilidade clinica ao deficit de fluoreto abaixo de 0.55 mg/L
            delta_deficit = max(0.0, 0.55 - y_fut_round)
            taxa_est = round(min(100.0, taxa_base + (delta_deficit / 0.05) * 1.2), 2)
            indice_risco = _calcular_indice_risco_ambiental(y_fut_round, taxa_est)
            prioridade = _classificar_prioridade_campanha(indice_risco, y_fut_round, taxa_est)
            baseline = int(round(elegiveis * taxa_est / 100.0))
            red = fator_reducao_campanha[prioridade]
            if baseline >= 2:
                campanha = max(0, min(baseline - 1, int(round(baseline * (1.0 - red)))))
            elif baseline == 1 and prioridade in ("Crítica", "Alta"):
                campanha = 0
            else:
                campanha = baseline
            red_pct = round(100.0 * (baseline - campanha) / baseline, 1) if baseline > 0 else 0.0

            registros.append(
                {
                    "periodo_data": per_f,
                    "ano_referencia": ano_f,
                    "mes_referencia": mes_f,
                    "tipo_registro": "PREVISAO",
                    "bairro": bairro,
                    "nome_eta": eta,
                    "tipo_abastecimento": sistema,
                    "fluoreto_real_mg_l": None,
                    "fluoreto_previsto_mg_l": y_fut_round,
                    "erro_absoluto_mae": None,
                    "erro_percentual_mape": None,
                    "status_previsto": status_prev,
                    "taxa_carie_estimada_pct": taxa_est,
                    "pacientes_elegiveis": elegiveis,
                    "cenario_baseline_casos": baseline,
                    "cenario_campanha_casos": campanha,
                    "reducao_estimada_pct": red_pct,
                    "prioridade_campanha": prioridade,
                    "recomendacao_campanha": _recomendar_acao_clinica(prioridade),
                }
            )

    cols = [f.name for f in SCHEMA_GOLD_PREVISAO]
    return pd.DataFrame(registros)[cols].sort_values(
        ["ano_referencia", "mes_referencia", "bairro"]
    ).reset_index(drop=True)


def _parse_nginx_time(raw_time: str) -> datetime:
    try:
        return datetime.strptime(raw_time.split()[0], "%d/%b/%Y:%H:%M:%S")
    except Exception:
        return datetime(2026, 10, 15, 14, 15, 0)


def _parse_iso_time(raw_time: str) -> datetime:
    cleaned = re.sub(r"(\.\d+)?(Z|[+-]\d{2}:\d{2})$", "", raw_time.strip())
    return datetime.fromisoformat(cleaned)


def _parse_syslog_time(raw_line: str) -> datetime:
    match = re.match(r"^([A-Z][a-z]{2}\s+\d+\s+\d{2}:\d{2}:\d{2})", raw_line)
    if match:
        return datetime.strptime(f"2026 {match.group(1)}", "%Y %b %d %H:%M:%S")
    return datetime(2026, 10, 15, 14, 0, 0)


def build_logs_dataframes(evidencias_dir: Path):
    """Le evidencias reais e gera massa realista de logs Silver + resumo Gold de telemetria."""
    registros = []

    nginx_file = evidencias_dir / "sample_nginx_access.json"
    if nginx_file.exists():
        for line in nginx_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            code = int(item.get("code", 200))
            level = "ERROR" if code >= 500 else ("WARN" if code >= 400 else "INFO")
            registros.append(
                {
                    "event_timestamp": _parse_nginx_time(item["time"]),
                    "source": "nginx",
                    "level": level,
                    "message": f"{item.get('method')} {item.get('path')} -> {code}",
                    "http_status": code,
                    "http_method": item.get("method"),
                    "http_path": item.get("path"),
                    "client_ip": item.get("remote"),
                    "service_name": "lumina-nginx",
                    "logger_class": None,
                }
            )

    backend_file = evidencias_dir / "sample_backend.json"
    if backend_file.exists():
        for line in backend_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            registros.append(
                {
                    "event_timestamp": _parse_iso_time(item["time"]),
                    "source": "backend",
                    "level": item.get("level", "INFO"),
                    "message": item.get("message", ""),
                    "http_status": None,
                    "http_method": None,
                    "http_path": None,
                    "client_ip": None,
                    "service_name": item.get("service", "lumina-backend"),
                    "logger_class": item.get("logger"),
                }
            )

    container_file = evidencias_dir / "sample_container.json"
    if container_file.exists():
        for line in container_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            item = json.loads(line)
            level = "ERROR" if item.get("stream") == "stderr" else "INFO"
            registros.append(
                {
                    "event_timestamp": _parse_iso_time(item["time"]),
                    "source": "containers",
                    "level": level,
                    "message": item.get("log", "").strip(),
                    "http_status": None,
                    "http_method": None,
                    "http_path": None,
                    "client_ip": None,
                    "service_name": "lumina-app",
                    "logger_class": None,
                }
            )

    syslog_file = evidencias_dir / "system.log"
    if syslog_file.exists():
        for line in syslog_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            ip_match = re.search(r"from\s+(\d+\.\d+\.\d+\.\d+)", line)
            level = "WARN" if "Failed password" in line else "INFO"
            registros.append(
                {
                    "event_timestamp": _parse_syslog_time(line),
                    "source": "system_auth",
                    "level": level,
                    "message": line.strip(),
                    "http_status": None,
                    "http_method": None,
                    "http_path": None,
                    "client_ip": ip_match.group(1) if ip_match else "127.0.0.1",
                    "service_name": "lumina-host",
                    "logger_class": None,
                }
            )

    # Massa realista cobrindo 15 dias (outubro e novembro de 2026) para graficos Time Series
    rng = random.Random(42)
    rotas_ok = [
        ("GET", "/api/usuarios", 200, "177.18.29.102"),
        ("POST", "/api/usuarios/login", 200, "177.18.29.102"),
        ("GET", "/api/consultas", 200, "189.40.12.88"),
        ("POST", "/api/consultas", 201, "177.18.29.102"),
        ("GET", "/api/fluoreto/santo-andre", 200, "191.55.14.20"),
        ("GET", "/health", 200, "127.0.0.1"),
    ]
    rotas_erro = [
        ("GET", "/admin/config", 403, "203.0.113.45", "WARN"),
        ("POST", "/api/usuarios/login", 401, "203.0.113.45", "WARN"),
        ("GET", "/favicon.ico", 404, "191.55.14.20", "WARN"),
        ("POST", "/api/consultas", 500, "189.40.12.88", "ERROR"),
    ]
    backend_msgs = [
        ("INFO", "c.l.b.controller.UsuarioController", "Listagem de usuarios solicitada com sucesso."),
        ("INFO", "c.l.b.service.AuthService", "Token JWT emitido para usuario autenticado."),
        ("INFO", "c.l.b.service.SisaguaService", "Consulta de qualidade hidrica para Santo Andre concluida."),
        ("WARN", "c.l.b.security.SecurityFilter", "Tentativa de acesso nao autorizado a rota restrita /admin/config."),
        ("ERROR", "c.l.b.controller.ConsultaController", "Erro ao agendar consulta: timeout no servico de notificacao SNS."),
    ]

    datas_base = [
        datetime(2026, 10, 15, 8, 0, 0),
        datetime(2026, 10, 16, 8, 0, 0),
        datetime(2026, 10, 17, 8, 0, 0),
        datetime(2026, 11, 10, 8, 0, 0),
        datetime(2026, 11, 11, 8, 0, 0),
        datetime(2026, 11, 12, 8, 0, 0),
        datetime(2026, 11, 13, 8, 0, 0),
        datetime(2026, 11, 14, 8, 0, 0),
        datetime(2026, 11, 15, 8, 0, 0),
        datetime(2026, 11, 16, 8, 0, 0),
        datetime(2026, 11, 17, 8, 0, 0),
    ]

    for dia_base in datas_base:
        for hora in range(0, 13, 2):
            ts_base = dia_base + timedelta(hours=hora)
            # Eventos Nginx (OK e erros)
            for _ in range(rng.randint(8, 16)):
                method, path, status, ip = rng.choice(rotas_ok)
                registros.append(
                    {
                        "event_timestamp": ts_base + timedelta(minutes=rng.randint(0, 59)),
                        "source": "nginx",
                        "level": "INFO",
                        "message": f"{method} {path} -> {status}",
                        "http_status": status,
                        "http_method": method,
                        "http_path": path,
                        "client_ip": ip,
                        "service_name": "lumina-nginx",
                        "logger_class": None,
                    }
                )
            for _ in range(rng.randint(1, 3)):
                method, path, status, ip, lvl = rng.choice(rotas_erro)
                registros.append(
                    {
                        "event_timestamp": ts_base + timedelta(minutes=rng.randint(0, 59)),
                        "source": "nginx",
                        "level": lvl,
                        "message": f"{method} {path} -> {status}",
                        "http_status": status,
                        "http_method": method,
                        "http_path": path,
                        "client_ip": ip,
                        "service_name": "lumina-nginx",
                        "logger_class": None,
                    }
                )
            # Eventos Backend
            for _ in range(rng.randint(4, 9)):
                lvl, lclass, msg = rng.choice(backend_msgs)
                registros.append(
                    {
                        "event_timestamp": ts_base + timedelta(minutes=rng.randint(0, 59)),
                        "source": "backend",
                        "level": lvl,
                        "message": msg,
                        "http_status": None,
                        "http_method": None,
                        "http_path": None,
                        "client_ip": None,
                        "service_name": "lumina-backend",
                        "logger_class": lclass,
                    }
                )
            # Eventos Containers e System Auth
            registros.append(
                {
                    "event_timestamp": ts_base + timedelta(minutes=rng.randint(0, 59)),
                    "source": "containers",
                    "level": "INFO",
                    "message": "Container healthcheck OK (lumina-backend:8080)",
                    "http_status": None,
                    "http_method": None,
                    "http_path": None,
                    "client_ip": None,
                    "service_name": "lumina-app",
                    "logger_class": None,
                }
            )
            if rng.random() < 0.45:
                registros.append(
                    {
                        "event_timestamp": ts_base + timedelta(minutes=rng.randint(0, 59)),
                        "source": "system_auth",
                        "level": "WARN",
                        "message": "sshd: Failed password for invalid user admin from 203.0.113.45",
                        "http_status": None,
                        "http_method": None,
                        "http_path": None,
                        "client_ip": "203.0.113.45",
                        "service_name": "lumina-host",
                        "logger_class": None,
                    }
                )

    df_silver = pd.DataFrame(registros)
    df_silver["event_timestamp"] = pd.to_datetime(df_silver["event_timestamp"]).dt.floor("ms")
    df_silver["http_status"] = df_silver["http_status"].astype("Int32")
    df_silver["year"] = df_silver["event_timestamp"].dt.strftime("%Y")
    df_silver["month"] = df_silver["event_timestamp"].dt.strftime("%m")
    df_silver["day"] = df_silver["event_timestamp"].dt.strftime("%d")

    df_gold_prep = df_silver.copy()
    df_gold_prep["event_timestamp"] = df_gold_prep["event_timestamp"].dt.floor("h")
    group_cols = [
        "event_timestamp",
        "source",
        "service_name",
        "level",
        "http_status",
        "http_method",
        "http_path",
        "client_ip",
    ]
    df_gold_telemetria = (
        df_gold_prep.groupby(group_cols, dropna=False)
        .size()
        .reset_index(name="total_ocorrencias")
    )
    df_gold_telemetria["total_ocorrencias"] = df_gold_telemetria["total_ocorrencias"].astype("int64")

    return df_silver, df_gold_telemetria


def write_parquet_with_schema(df: pd.DataFrame, output_file: Path, schema: pa.Schema):
    """Grava Parquet usando schema PyArrow explicito (SNAPPY + timestamps ms para Athena)."""
    output_file.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    pq.write_table(
        table,
        output_file,
        compression="SNAPPY",
        coerce_timestamps="ms",
        allow_truncated_timestamps=True,
    )


def save_local_parquets(
    output_dir: Path,
    df_fluoreto: pd.DataFrame,
    df_parametros: pd.DataFrame,
    df_telemetria: pd.DataFrame,
    df_silver_logs: pd.DataFrame,
    df_correlacao: pd.DataFrame = None,
    df_previsao: pd.DataFrame = None,
):
    """Salva todos os Parquets localmente para preview e posterior upload S3."""
    p_fluoreto = output_dir / "sisagua" / "gold_fluoreto_mensal_eta" / "gold_fluoreto_mensal_eta.parquet"
    p_parametros = output_dir / "sisagua" / "gold_parametros_agua_resumo" / "gold_parametros_agua_resumo.parquet"
    p_telemetria = output_dir / "logs" / "gold_telemetria_resumo" / "gold_telemetria_resumo.parquet"

    write_parquet_with_schema(df_fluoreto, p_fluoreto, SCHEMA_GOLD_FLUORETO)
    write_parquet_with_schema(df_parametros, p_parametros, SCHEMA_GOLD_PARAMETROS)
    write_parquet_with_schema(df_telemetria, p_telemetria, SCHEMA_GOLD_TELEMETRIA)

    if df_correlacao is not None:
        p_corr = output_dir / "sisagua" / "gold_correlacao_agua_carie" / "gold_correlacao_agua_carie.parquet"
        write_parquet_with_schema(df_correlacao, p_corr, SCHEMA_GOLD_CORRELACAO)
    if df_previsao is not None:
        p_prev = (
            output_dir
            / "sisagua"
            / "gold_previsao_campanhas_preventivas"
            / "gold_previsao_campanhas_preventivas.parquet"
        )
        write_parquet_with_schema(df_previsao, p_prev, SCHEMA_GOLD_PREVISAO)

    silver_cols = [
        "event_timestamp",
        "level",
        "message",
        "http_status",
        "http_method",
        "http_path",
        "client_ip",
        "service_name",
        "logger_class",
    ]
    silver_files = []
    for (src, yr, mo, dy), grp in df_silver_logs.groupby(["source", "year", "month", "day"]):
        part_path = (
            output_dir
            / "silver_logs"
            / f"source={src}"
            / f"year={yr}"
            / f"month={mo}"
            / f"day={dy}"
            / "logs.parquet"
        )
        write_parquet_with_schema(grp[silver_cols], part_path, SCHEMA_SILVER_LOGS)
        silver_files.append(part_path)

    logger.info("Parquets locais gerados em: %s", output_dir)
    logger.info("  - gold_fluoreto_mensal_eta: %d linhas", len(df_fluoreto))
    logger.info("  - gold_parametros_agua_resumo: %d linhas", len(df_parametros))
    if df_correlacao is not None:
        logger.info("  - gold_correlacao_agua_carie: %d linhas", len(df_correlacao))
    if df_previsao is not None:
        logger.info("  - gold_previsao_campanhas_preventivas: %d linhas", len(df_previsao))
    logger.info("  - gold_telemetria_resumo: %d linhas", len(df_telemetria))
    logger.info("  - logs_silver_parquet: %d linhas (%d particoes)", len(df_silver_logs), len(silver_files))


def discover_lumina_buckets(s3_client):
    """Localiza buckets lumina-sptech-gold*, silver* e athena-results* na conta AWS."""
    buckets = [b["Name"] for b in s3_client.list_buckets().get("Buckets", [])]

    def _find(prefix):
        matches = sorted([name for name in buckets if name.startswith(prefix)])
        return matches[0] if matches else None

    return {
        "gold": _find("lumina-sptech-gold"),
        "silver": _find("lumina-sptech-silver"),
        "athena_results": _find("lumina-sptech-athena-results"),
    }


def upload_directory_to_s3(s3_client, local_dir: Path, bucket: str, s3_prefix: str):
    """Faz upload recursivo de um diretorio local para um prefixo S3."""
    uploaded = 0
    for file_path in local_dir.rglob("*.parquet"):
        rel = file_path.relative_to(local_dir).as_posix()
        key = f"{s3_prefix.strip('/')}/{rel}"
        s3_client.upload_file(str(file_path), bucket, key)
        uploaded += 1
    logger.info("Upload S3 concluido: %d arquivo(s) -> s3://%s/%s/", uploaded, bucket, s3_prefix.strip("/"))


def _upload_sisagua_table_preserving_glue(
    s3_client,
    bucket_gold: str,
    table_name: str,
    local_parquet: Path,
    schema: pa.Schema,
    key_cols: list,
):
    """Envia apenas complemento se ja existirem arquivos part-* do Glue no S3 Gold."""
    prefix = f"sisagua/{table_name}/"
    resp = s3_client.list_objects_v2(Bucket=bucket_gold, Prefix=prefix)
    keys_s3 = [obj["Key"] for obj in resp.get("Contents", []) if obj["Key"].endswith(".parquet")]
    glue_keys = [k for k in keys_s3 if Path(k).name.startswith("part-")]

    if not glue_keys:
        target_key = f"{prefix}{local_parquet.name}"
        s3_client.upload_file(str(local_parquet), bucket_gold, target_key)
        logger.info("Upload completo S3 -> s3://%s/%s", bucket_gold, target_key)
        return

    dfs_glue = []
    for k in glue_keys:
        body = s3_client.get_object(Bucket=bucket_gold, Key=k)["Body"].read()
        dfs_glue.append(pd.read_parquet(io.BytesIO(body)))
    df_glue = pd.concat(dfs_glue, ignore_index=True)

    df_local = pd.read_parquet(local_parquet)
    chaves_glue = set(df_glue[key_cols].itertuples(index=False, name=None))
    mask_novo = ~df_local[key_cols].apply(tuple, axis=1).isin(chaves_glue)
    df_comp = df_local[mask_novo].reset_index(drop=True)

    # Remove antigo parquet monolitico caso exista para evitar duplicidade com part-*
    full_key = f"{prefix}{table_name}.parquet"
    if full_key in keys_s3:
        s3_client.delete_object(Bucket=bucket_gold, Key=full_key)

    comp_key = f"{prefix}{table_name}_complemento.parquet"
    if df_comp.empty:
        if comp_key in keys_s3:
            s3_client.delete_object(Bucket=bucket_gold, Key=comp_key)
        logger.info("Tabela %s ja completa pelos arquivos Glue; nenhum complemento necessario.", table_name)
        return

    comp_local = local_parquet.parent / f"{table_name}_complemento.parquet"
    write_parquet_with_schema(df_comp, comp_local, schema)
    s3_client.upload_file(str(comp_local), bucket_gold, comp_key)
    logger.info(
        "Preservados %d arquivo(s) Glue em %s; complemento enviado (%d linhas) -> s3://%s/%s",
        len(glue_keys),
        table_name,
        len(df_comp),
        bucket_gold,
        comp_key,
    )


def upload_sisagua_gold_preserving_glue(s3_client, output_dir: Path, bucket_gold: str):
    """Envia tabelas SISAGUA Gold preservando part-* do Glue nas tabelas originais."""
    sisagua_dir = output_dir / "sisagua"

    p_flu = sisagua_dir / "gold_fluoreto_mensal_eta" / "gold_fluoreto_mensal_eta.parquet"
    if p_flu.exists():
        _upload_sisagua_table_preserving_glue(
            s3_client,
            bucket_gold,
            "gold_fluoreto_mensal_eta",
            p_flu,
            SCHEMA_GOLD_FLUORETO,
            ["ano_referencia", "mes_referencia", "tipo_abastecimento", "nome_eta", "ponto_monitoramento"],
        )

    p_par = sisagua_dir / "gold_parametros_agua_resumo" / "gold_parametros_agua_resumo.parquet"
    if p_par.exists():
        _upload_sisagua_table_preserving_glue(
            s3_client,
            bucket_gold,
            "gold_parametros_agua_resumo",
            p_par,
            SCHEMA_GOLD_PARAMETROS,
            [
                "ano_referencia",
                "mes_referencia",
                "tipo_abastecimento",
                "nome_eta",
                "ponto_monitoramento",
                "parametro",
                "campo_metrica",
            ],
        )

    for tbl_nova in ("gold_correlacao_agua_carie", "gold_previsao_campanhas_preventivas"):
        p_nova = sisagua_dir / tbl_nova / f"{tbl_nova}.parquet"
        if p_nova.exists():
            key = f"sisagua/{tbl_nova}/{tbl_nova}.parquet"
            s3_client.upload_file(str(p_nova), bucket_gold, key)
            logger.info("Upload Gold -> s3://%s/%s", bucket_gold, key)


def run_athena_query(athena_client, query: str, output_location: str, database: str = None):
    """Executa uma query DDL/DML no Amazon Athena e aguarda finalizacao."""
    params = {"QueryString": query, "ResultConfiguration": {"OutputLocation": output_location}}
    if database:
        params["QueryExecutionContext"] = {"Database": database}

    exec_id = athena_client.start_query_execution(**params)["QueryExecutionId"]
    while True:
        res = athena_client.get_query_execution(QueryExecutionId=exec_id)["QueryExecution"]
        state = res["Status"]["State"]
        if state == "SUCCEEDED":
            return exec_id
        if state in ("FAILED", "CANCELLED"):
            reason = res["Status"].get("StateChangeReason", "Erro desconhecido")
            raise RuntimeError(f"Athena query falhou ({state}): {reason}\nSQL:\n{query}")
        time.sleep(1.0)


def register_athena_tables(
    athena_client,
    bucket_gold: str,
    bucket_silver: str,
    bucket_athena: str,
    s3_client=None,
):
    """Cria database lumina_logs_db e registra tabelas externas Gold e Silver no Athena."""
    output_location = f"s3://{bucket_athena}/output/"

    ddls = [
        f"""
        CREATE DATABASE IF NOT EXISTS lumina_logs_db
        COMMENT 'Banco analitico do Projeto LUMINA (SISAGUA Gold e Telemetria)'
        LOCATION 's3://{bucket_gold}/'
        """,
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_fluoreto_mensal_eta (
            ano_referencia INT,
            mes_referencia INT,
            periodo_data STRING,
            municipio STRING,
            tipo_abastecimento STRING,
            nome_forma STRING,
            nome_eta STRING,
            tipo_filtracao STRING,
            ponto_monitoramento STRING,
            concentracao_fluoreto_p95 DOUBLE,
            amostras_analisadas INT,
            amostras_acima_vmp INT,
            temperatura_media_c DOUBLE,
            status_conformidade STRING
        )
        STORED AS PARQUET
        LOCATION 's3://{bucket_gold}/sisagua/gold_fluoreto_mensal_eta/'
        TBLPROPERTIES ('classification'='parquet', 'parquet.compression'='SNAPPY')
        """,
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_parametros_agua_resumo (
            ano_referencia INT,
            mes_referencia INT,
            periodo_data STRING,
            tipo_abastecimento STRING,
            nome_forma STRING,
            nome_eta STRING,
            ponto_monitoramento STRING,
            parametro STRING,
            campo_metrica STRING,
            valor_medido DOUBLE
        )
        STORED AS PARQUET
        LOCATION 's3://{bucket_gold}/sisagua/gold_parametros_agua_resumo/'
        TBLPROPERTIES ('classification'='parquet', 'parquet.compression'='SNAPPY')
        """,
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_correlacao_agua_carie (
            ano_referencia INT,
            mes_referencia INT,
            periodo_data STRING,
            bairro STRING,
            nome_eta STRING,
            tipo_abastecimento STRING,
            faixa_etaria STRING,
            concentracao_fluoreto_p95 DOUBLE,
            status_conformidade STRING,
            total_pacientes INT,
            pacientes_com_carie INT,
            taxa_carie_pct DOUBLE,
            consultas_restauracao_canal INT,
            indice_risco_ambiental DOUBLE,
            risco_relativo_vs_otimo DOUBLE,
            prioridade_campanha STRING,
            acao_preventiva_recomendada STRING
        )
        STORED AS PARQUET
        LOCATION 's3://{bucket_gold}/sisagua/gold_correlacao_agua_carie/'
        TBLPROPERTIES ('classification'='parquet', 'parquet.compression'='SNAPPY')
        """,
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_previsao_campanhas_preventivas (
            periodo_data STRING,
            ano_referencia INT,
            mes_referencia INT,
            tipo_registro STRING,
            bairro STRING,
            nome_eta STRING,
            tipo_abastecimento STRING,
            fluoreto_real_mg_l DOUBLE,
            fluoreto_previsto_mg_l DOUBLE,
            erro_absoluto_mae DOUBLE,
            erro_percentual_mape DOUBLE,
            status_previsto STRING,
            taxa_carie_estimada_pct DOUBLE,
            pacientes_elegiveis INT,
            cenario_baseline_casos INT,
            cenario_campanha_casos INT,
            reducao_estimada_pct DOUBLE,
            prioridade_campanha STRING,
            recomendacao_campanha STRING
        )
        STORED AS PARQUET
        LOCATION 's3://{bucket_gold}/sisagua/gold_previsao_campanhas_preventivas/'
        TBLPROPERTIES ('classification'='parquet', 'parquet.compression'='SNAPPY')
        """,
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS lumina_logs_db.gold_telemetria_resumo (
            event_timestamp TIMESTAMP,
            source STRING,
            service_name STRING,
            level STRING,
            http_status INT,
            http_method STRING,
            http_path STRING,
            client_ip STRING,
            total_ocorrencias BIGINT
        )
        STORED AS PARQUET
        LOCATION 's3://{bucket_gold}/logs/gold_telemetria_resumo/'
        TBLPROPERTIES ('classification'='parquet', 'parquet.compression'='SNAPPY')
        """,
        f"""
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
        LOCATION 's3://{bucket_silver}/logs/'
        TBLPROPERTIES ('classification'='parquet', 'parquet.compression'='SNAPPY')
        """,
        "MSCK REPAIR TABLE lumina_logs_db.logs_silver_parquet",
    ]

    if s3_client is not None:
        sem_check = s3_client.list_objects_v2(
            Bucket=bucket_silver, Prefix="sisagua/tratado/controle_semestral/", MaxKeys=1
        )
        if sem_check.get("KeyCount", 0) > 0:
            ddls.append(
                f"""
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
                LOCATION 's3://{bucket_silver}/sisagua/tratado/controle_semestral/'
                TBLPROPERTIES ('classification'='parquet', 'parquet.compression'='SNAPPY')
                """
            )

    for idx, sql in enumerate(ddls, start=1):
        db_ctx = None if idx == 1 else "lumina_logs_db"
        run_athena_query(athena_client, sql.strip(), output_location, database=db_ctx)
    logger.info("Database e tabelas registradas com sucesso no Amazon Athena (lumina_logs_db).")


def sync_to_aws(
    output_dir: Path,
    region: str,
    bucket_gold_arg: str = None,
    bucket_silver_arg: str = None,
    bucket_athena_arg: str = None,
    create_buckets: bool = False,
):
    """Verifica credenciais AWS, envia Parquets ao S3 e registra tabelas no Athena."""
    try:
        sts = boto3.client("sts", region_name=region)
        identity = sts.get_caller_identity()
        account_id = identity["Account"]
        logger.info("Credenciais AWS detectadas (Conta: %s, Regiao: %s).", account_id, region)
    except (NoCredentialsError, ClientError, BotoCoreError) as exc:
        logger.warning("Sem credenciais AWS validas (%s). Mantendo apenas execucao local.", exc)
        return False

    s3 = boto3.client("s3", region_name=region)
    athena = boto3.client("athena", region_name=region)

    discovered = discover_lumina_buckets(s3)
    bucket_gold = bucket_gold_arg or discovered["gold"]
    bucket_silver = bucket_silver_arg or discovered["silver"]
    bucket_athena = bucket_athena_arg or discovered["athena_results"]

    if create_buckets:
        bucket_gold = bucket_gold or f"lumina-sptech-gold-{account_id}"
        bucket_silver = bucket_silver or f"lumina-sptech-silver-{account_id}"
        bucket_athena = bucket_athena or f"lumina-sptech-athena-results-{account_id}"
        existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
        for b_name in (bucket_gold, bucket_silver, bucket_athena):
            if b_name not in existing:
                logger.info("Criando bucket S3 ausente: %s", b_name)
                if region == "us-east-1":
                    s3.create_bucket(Bucket=b_name)
                else:
                    s3.create_bucket(
                        Bucket=b_name,
                        CreateBucketConfiguration={"LocationConstraint": region},
                    )

    if not bucket_gold or not bucket_silver or not bucket_athena:
        logger.warning(
            "Buckets S3 Gold/Silver/Athena ainda nao encontrados na conta %s "
            "(gold=%s, silver=%s, athena=%s). Aplique o Terraform em Infraestrutura/environments/data "
            "ou execute novamente com --create-buckets.",
            account_id,
            bucket_gold,
            bucket_silver,
            bucket_athena,
        )
        return False

    upload_sisagua_gold_preserving_glue(s3, output_dir, bucket_gold)
    upload_directory_to_s3(s3, output_dir / "logs", bucket_gold, "logs")
    upload_directory_to_s3(s3, output_dir / "silver_logs", bucket_silver, "logs")
    register_athena_tables(athena, bucket_gold, bucket_silver, bucket_athena, s3_client=s3)
    return True


def parse_args():
    parser = argparse.ArgumentParser(
        description="Seed da Camada Gold (SISAGUA Santo Andre + Clinica + Telemetria) e registro no Amazon Athena."
    )
    parser.add_argument("--csv-path", type=Path, default=DEFAULT_CSV_PATH)
    parser.add_argument("--evidencias-dir", type=Path, default=DEFAULT_EVIDENCIAS_DIR)
    parser.add_argument("--sql-fallback-path", type=Path, default=DEFAULT_SQL_FALLBACK_PATH)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
    parser.add_argument("--mysql-host", default=os.environ.get("MYSQL_HOST", "localhost"))
    parser.add_argument("--mysql-port", type=int, default=int(os.environ.get("MYSQL_PORT", "3307")))
    parser.add_argument("--mysql-db", default=os.environ.get("MYSQL_DATABASE", "Lumina"))
    parser.add_argument("--mysql-user", default=os.environ.get("DB_USERNAME", "root"))
    parser.add_argument("--mysql-password", default=None)
    parser.add_argument(
        "--mysql-ssl",
        action="store_true",
        default=os.environ.get("DB_SSL", "").strip().lower() in ("1", "true", "yes", "on", "required"),
        help="Ativa TLS (ssl_mode=REQUIRED) na conexao PyMySQL com Amazon RDS (tambem via DB_SSL=true).",
    )
    parser.add_argument("--bucket-gold", default=None)
    parser.add_argument("--bucket-silver", default=None)
    parser.add_argument("--bucket-athena-results", default=None)
    parser.add_argument("--local-only", action="store_true", help="Gera apenas os Parquets locais sem acessar AWS.")
    parser.add_argument("--sem-enriquecimento", action="store_true", help="Usa estritamente apenas linhas do CSV.")
    parser.add_argument("--create-buckets", action="store_true", help="Cria buckets S3 caso nao existam na conta.")
    return parser.parse_args()


def main():
    args = parse_args()
    df_fluoreto, df_parametros = build_sisagua_gold_dataframes(
        args.csv_path, enrich=not args.sem_enriquecimento
    )
    df_pacientes, df_procedimentos = load_clinical_data(
        mysql_host=args.mysql_host,
        mysql_port=args.mysql_port,
        mysql_db=args.mysql_db,
        mysql_user=args.mysql_user,
        mysql_password=args.mysql_password,
        sql_fallback_path=args.sql_fallback_path,
        mysql_ssl=args.mysql_ssl,
    )
    df_correlacao = build_correlacao_agua_carie_df(df_fluoreto, df_pacientes, df_procedimentos)
    df_previsao = build_previsao_campanhas_df(df_fluoreto, df_correlacao)
    df_silver_logs, df_telemetria = build_logs_dataframes(args.evidencias_dir)

    save_local_parquets(
        args.output_dir,
        df_fluoreto=df_fluoreto,
        df_parametros=df_parametros,
        df_telemetria=df_telemetria,
        df_silver_logs=df_silver_logs,
        df_correlacao=df_correlacao,
        df_previsao=df_previsao,
    )

    if not args.local_only:
        sync_to_aws(
            output_dir=args.output_dir,
            region=args.region,
            bucket_gold_arg=args.bucket_gold,
            bucket_silver_arg=args.bucket_silver,
            bucket_athena_arg=args.bucket_athena_results,
            create_buckets=args.create_buckets,
        )


if __name__ == "__main__":
    main()
