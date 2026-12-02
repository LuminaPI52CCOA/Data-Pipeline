import json
import logging
import os
import boto3
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

logger = logging.getLogger()
logger.setLevel(logging.INFO)

AWS_REGION = os.environ.get("AWS_REGION", os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))
s3_client = boto3.client("s3", region_name=AWS_REGION)
glue_client = boto3.client("glue", region_name=AWS_REGION)

DATA_DIR = Path(__file__).resolve().parent / "data"
RAW_REFERENCE_PREFIX = os.environ.get("RAW_REFERENCE_PREFIX", "sisagua/raw_reference").strip("/")

# URLs de dados abertos do SISAGUA (sobrescreviveis via variaveis de ambiente)
URL_SEMESTRAL = os.environ.get(
    "URL_SEMESTRAL",
    "https://dados.gov.br/dataset/.../controle_semestral_2026.csv",
)
URL_MENSAL = os.environ.get(
    "URL_MENSAL",
    "https://dados.gov.br/dataset/.../controle_mensal_parametros_basicos_2026.csv",
)

LOCAL_SEMESTRAL_FILE = "sisagua_semestral_santo_andre_2026.csv"
LOCAL_MENSAL_FILE = "sisagua_santo_andre_mensal_parametros_basicos_2026.csv"


def _ensure_latin1(raw_bytes):
    """Garante codificacao latin-1 com separador ';' esperada pelo AWS Glue."""
    try:
        text = raw_bytes.decode("utf-8-sig")
        return text.encode("latin-1", errors="replace")
    except UnicodeDecodeError:
        return raw_bytes


def _is_valid_sisagua_csv(raw_bytes, min_columns):
    """Valida se o conteudo possui cabecalho CSV delimitado por ';' com colunas esperadas."""
    first_line = raw_bytes.splitlines()[0] if raw_bytes else b""
    return len(first_line.split(b";")) >= min_columns


def _infer_local_filename(key, local_filename=None):
    if local_filename:
        return local_filename
    if "semestral" in key.lower():
        return LOCAL_SEMESTRAL_FILE
    return LOCAL_MENSAL_FILE


def _load_csv_bytes(url, bucket, key, local_filename=None):
    filename = _infer_local_filename(key, local_filename)
    min_cols = 36 if filename == LOCAL_SEMESTRAL_FILE else 22

    # 1. Tenta baixar da fonte oficial quando houver URL real configurada
    if url and "..." not in url and url.startswith(("http://", "https://")):
        try:
            logger.info(f"Baixando dados de: {url}")
            req = urllib.request.Request(url, headers={"User-Agent": "Lumina-Pipeline/1.0"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                remote_bytes = _ensure_latin1(resp.read())
            if _is_valid_sisagua_csv(remote_bytes, min_cols):
                return remote_bytes, f"url:{url}"
            logger.warning(f"Conteudo remoto invalido em {url}; usando fallback.")
        except Exception as exc:
            logger.warning(f"Falha ao baixar {url} ({exc}); usando fallback.")
    else:
        logger.info(f"Baixando dados de: {url} (usando dataset oficial embutido/referencia)")

    # 2. Fallback local empacotado junto ao zip da Lambda (22/36 colunas reais de Santo Andre)
    local_path = DATA_DIR / filename
    if local_path.exists():
        raw_bytes = _ensure_latin1(local_path.read_bytes())
        if not _is_valid_sisagua_csv(raw_bytes, min_cols):
            raise ValueError(f"Arquivo local invalido ({filename}): schema abaixo de {min_cols} colunas.")
        return raw_bytes, f"local:{filename}"

    # 3. Fallback S3 prefixo de referencia (sisagua/raw_reference/)
    ref_key = f"{RAW_REFERENCE_PREFIX}/{filename}"
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=ref_key)
        s3_bytes = _ensure_latin1(obj["Body"].read())
        if _is_valid_sisagua_csv(s3_bytes, min_cols):
            return s3_bytes, f"s3://{bucket}/{ref_key}"
    except Exception as exc:
        logger.error(f"Erro ao ler referencia S3 s3://{bucket}/{ref_key}: {exc}")

    raise FileNotFoundError(f"Nenhuma fonte valida encontrada para {filename} ({url}).")


def download_and_upload_to_s3(url, bucket, key, local_filename=None):
    try:
        csv_bytes, source_desc = _load_csv_bytes(url, bucket, key, local_filename=local_filename)
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=csv_bytes,
            ContentType="text/csv; charset=iso-8859-1",
        )
        logger.info(
            f"Arquivo salvo no S3: s3://{bucket}/{key} "
            f"(origem={source_desc}, bytes={len(csv_bytes)})"
        )
    except Exception as e:
        logger.error(f"Erro ao processar {url}: {e}")
        raise e


def handler(event, context):
    logger.info("Iniciando extracao do SISAGUA...")
    bucket_bronze = os.environ.get("BUCKET_BRONZE")

    if not bucket_bronze:
        raise ValueError("Variavel de ambiente BUCKET_BRONZE nao configurada.")

    try:
        sp_zone = ZoneInfo("America/Sao_Paulo")
        mes_atual = datetime.now(sp_zone).strftime("%Y-%m")
    except Exception:
        mes_atual = datetime.now().strftime("%Y-%m")

    # 1. Extrai Controle Semestral
    key_semestral = f"sisagua/controle_semestral/{mes_atual}/controle_semestral.csv"
    download_and_upload_to_s3(
        URL_SEMESTRAL, bucket_bronze, key_semestral, local_filename=LOCAL_SEMESTRAL_FILE
    )

    # 2. Extrai Controle Mensal (Parametros Basicos - 22 colunas)
    key_mensal = f"sisagua/controle_mensal/{mes_atual}/controle_mensal.csv"
    download_and_upload_to_s3(
        URL_MENSAL, bucket_bronze, key_mensal, local_filename=LOCAL_MENSAL_FILE
    )

    # 3. Dispara Glue Job (Bronze -> Silver/Gold) se configurado
    glue_job_name = os.environ.get("GLUE_JOB_NAME")
    job_run_id = None
    if glue_job_name:
        try:
            logger.info(f"Disparando Glue Job de transformacao: {glue_job_name}...")
            response = glue_client.start_job_run(JobName=glue_job_name)
            job_run_id = response.get("JobRunId")
            logger.info(f"Glue Job disparado com sucesso. JobRunId: {job_run_id}")
        except Exception as e:
            logger.error(f"Aviso: Nao foi possivel iniciar o Glue Job {glue_job_name}. Detalhes: {e}")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "status": "success",
            "message": "Extracao finalizada e salva no Bronze.",
            "glue_job_name": glue_job_name,
            "glue_job_run_id": job_run_id,
        }),
    }
