import argparse
import json
import logging
import os
import random
import re
import time
from datetime import datetime, timedelta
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
DEFAULT_OUTPUT_DIR = Path(__file__).resolve().parents[1] / "gold_preview"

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

    df = pd.read_csv(csv_path, sep=";", encoding="utf-8-sig", dtype=str)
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

    for mes, forma, eta, filtracao, ponto, p95, amostras, vmp, temp in cenario_complementar:
        chave = (mes, "SAA", eta, ponto)
        if chave not in chaves_existentes:
            chaves_existentes.add(chave)
            novas_fluoreto.append(
                {
                    "ano_referencia": 2026,
                    "mes_referencia": mes,
                    "periodo_data": f"2026-{mes:02d}-01",
                    "municipio": "SANTO ANDRE",
                    "tipo_abastecimento": "SAA",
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
                chave_p = (mes, "SAA", eta, ponto, param, metrica)
                if chave_p not in chaves_param_existentes:
                    chaves_param_existentes.add(chave_p)
                    novas_parametros.append(
                        {
                            "ano_referencia": 2026,
                            "mes_referencia": mes,
                            "periodo_data": f"2026-{mes:02d}-01",
                            "tipo_abastecimento": "SAA",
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
):
    """Salva todos os Parquets localmente para preview e posterior upload S3."""
    p_fluoreto = output_dir / "sisagua" / "gold_fluoreto_mensal_eta" / "gold_fluoreto_mensal_eta.parquet"
    p_parametros = output_dir / "sisagua" / "gold_parametros_agua_resumo" / "gold_parametros_agua_resumo.parquet"
    p_telemetria = output_dir / "logs" / "gold_telemetria_resumo" / "gold_telemetria_resumo.parquet"

    write_parquet_with_schema(df_fluoreto, p_fluoreto, SCHEMA_GOLD_FLUORETO)
    write_parquet_with_schema(df_parametros, p_parametros, SCHEMA_GOLD_PARAMETROS)
    write_parquet_with_schema(df_telemetria, p_telemetria, SCHEMA_GOLD_TELEMETRIA)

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


def register_athena_tables(athena_client, bucket_gold: str, bucket_silver: str, bucket_athena: str):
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

    upload_directory_to_s3(s3, output_dir / "sisagua", bucket_gold, "sisagua")
    upload_directory_to_s3(s3, output_dir / "logs", bucket_gold, "logs")
    upload_directory_to_s3(s3, output_dir / "silver_logs", bucket_silver, "logs")
    register_athena_tables(athena, bucket_gold, bucket_silver, bucket_athena)
    return True


def parse_args():
    parser = argparse.ArgumentParser(
        description="Seed da Camada Gold (SISAGUA Santo Andre + Telemetria) e registro no Amazon Athena."
    )
    parser.add_argument("--csv-path", type=Path, default=DEFAULT_CSV_PATH)
    parser.add_argument("--evidencias-dir", type=Path, default=DEFAULT_EVIDENCIAS_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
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
    df_silver_logs, df_telemetria = build_logs_dataframes(args.evidencias_dir)

    save_local_parquets(
        args.output_dir,
        df_fluoreto=df_fluoreto,
        df_parametros=df_parametros,
        df_telemetria=df_telemetria,
        df_silver_logs=df_silver_logs,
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
