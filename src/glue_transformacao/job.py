import re
import sys
import unicodedata
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import (
    coalesce,
    col,
    format_string,
    lit,
    lower,
    max as spark_max,
    regexp_replace,
    trim,
    upper,
    when,
)
from pyspark.sql.types import DoubleType, IntegerType

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_BRONZE", "BUCKET_SILVER"])

bucket_bronze = args["BUCKET_BRONZE"].rstrip("/")
bucket_silver = args["BUCKET_SILVER"].rstrip("/")

if any(arg.startswith("--BUCKET_GOLD") for arg in sys.argv):
    bucket_gold = getResolvedOptions(sys.argv, ["BUCKET_GOLD"])["BUCKET_GOLD"].rstrip("/")
else:
    bucket_gold = bucket_silver.replace("-silver", "-gold")
    if bucket_gold == bucket_silver:
        bucket_gold = f"{bucket_silver}-gold"

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

print(
    f"Iniciando Transformacao Glue: Bronze ({bucket_bronze}) -> "
    f"Silver ({bucket_silver}) -> Gold ({bucket_gold})"
)


def parse_sisagua_double(column_expr):
    """Converte string numerica PT-BR do SISAGUA para Double, tratando dados censurados."""
    valor_limpo = upper(trim(column_expr))
    valor_ponto = regexp_replace(trim(column_expr), ",", ".")
    return (
        when(valor_limpo.isin("MENOR_LD", "MENOR_LQ"), lit(0.0))
        .when(valor_ponto.rlike(r"^-?\d+(\.\d+)?$"), valor_ponto.cast(DoubleType()))
        .otherwise(lit(None).cast(DoubleType()))
    )


def classificar_fluoreto(col_p95):
    """Aplica regra da Portaria GM/MS 888 e consenso CECOL para fluoreto (mg/L)."""
    return (
        when(col_p95 < 0.55, lit("Sub-ótimo (Risco Cárie)"))
        .when((col_p95 >= 0.55) & (col_p95 <= 0.84), lit("Ótimo (Ideal)"))
        .when((col_p95 > 0.84) & (col_p95 < 1.50), lit("Supra-ótimo (Atenção)"))
        .when(col_p95 >= 1.50, lit("Inaceitável (VMP Excedido)"))
        .otherwise(lit("Indeterminado"))
    )


def sanitize_columns_for_parquet(df):
    """Normaliza nomes de colunas para evitar caracteres invalidos no formato Parquet."""
    novos_nomes = []
    usados = set()
    for idx, nome in enumerate(df.columns):
        sem_acento = (
            unicodedata.normalize("NFKD", nome)
            .encode("ascii", "ignore")
            .decode("ascii")
        )
        limpo = re.sub(r"[^a-zA-Z0-9]+", "_", sem_acento).strip("_").lower()
        if not limpo:
            limpo = f"col_{idx}"
        candidato = limpo
        sufixo = 1
        while candidato in usados:
            candidato = f"{limpo}_{sufixo}"
            sufixo += 1
        usados.add(candidato)
        novos_nomes.append(candidato)
    return df.toDF(*novos_nomes)


# 1. Processamento: Controle Semestral
print("Processando Controle Semestral...")
try:
    df_semestral = (
        spark.read.option("header", "true")
        .option("delimiter", ";")
        .option("encoding", "latin1")
        .csv(f"{bucket_bronze}/sisagua/controle_semestral/*/*.csv")
    )
    df_semestral = sanitize_columns_for_parquet(df_semestral)

    col_municipio_sem = df_semestral.columns[3]
    df_semestral_filtrado = df_semestral.filter(
        lower(col(col_municipio_sem)).contains("santo andre")
    )
    df_semestral_filtrado.write.mode("overwrite").parquet(
        f"{bucket_silver}/sisagua/tratado/controle_semestral/"
    )
    print("Controle Semestral processado e salvo como Parquet na Silver.")
except Exception as e:
    print(f"Erro ao processar Controle Semestral: {str(e)}")
    raise

# 2. Processamento: Controle Mensal (Silver + Gold)
print("Processando Controle Mensal...")
try:
    df_mensal = (
        spark.read.option("header", "true")
        .option("delimiter", ";")
        .option("encoding", "latin1")
        .csv(f"{bucket_bronze}/sisagua/controle_mensal/*/*.csv")
    )
    df_mensal = sanitize_columns_for_parquet(df_mensal)

    cols = df_mensal.columns
    if len(cols) < 22:
        raise ValueError(
            f"CSV controle_mensal possui apenas {len(cols)} colunas; esperado >= 22."
        )
    col_municipio_men = cols[4]

    df_mensal_filtrado = df_mensal.filter(
        lower(col(col_municipio_men)).contains("santo andre")
    )
    df_mensal_filtrado.write.mode("overwrite").parquet(
        f"{bucket_silver}/sisagua/tratado/controle_mensal/"
    )

    # 3. Extracao Especifica Silver: Fluoreto
    col_parametro = cols[19]
    df_fluoreto_silver = df_mensal_filtrado.filter(
        lower(col(col_parametro)).contains("flu")
    )
    df_fluoreto_silver.write.mode("overwrite").parquet(
        f"{bucket_silver}/sisagua/tratado/fluoreto/"
    )
    print("Controle Mensal e Fluoreto salvos como Parquet na Silver.")

    # 4. Normalizacao para Camada Gold (22 colunas do CSV SISAGUA)
    df_base_gold = df_mensal_filtrado.select(
        col(cols[16]).cast(IntegerType()).alias("ano_referencia"),
        col(cols[17]).cast(IntegerType()).alias("mes_referencia"),
        upper(trim(col(cols[4]))).alias("municipio"),
        upper(trim(col(cols[11]))).alias("tipo_abastecimento"),
        trim(col(cols[13])).alias("nome_forma"),
        when(
            trim(col(cols[14])).isNotNull() & (trim(col(cols[14])) != ""),
            trim(col(cols[14])),
        )
        .otherwise(trim(col(cols[13])))
        .alias("nome_eta"),
        when(
            trim(col(cols[15])).isNotNull() & (trim(col(cols[15])) != ""),
            trim(col(cols[15])),
        )
        .otherwise(lit("NÃO INFORMADO"))
        .alias("tipo_filtracao"),
        trim(col(cols[18])).alias("ponto_monitoramento"),
        trim(col(cols[19])).alias("parametro"),
        trim(col(cols[20])).alias("campo_metrica"),
        parse_sisagua_double(col(cols[21])).alias("valor_medido"),
    ).withColumn(
        "periodo_data",
        format_string("%04d-%02d-01", col("ano_referencia"), col("mes_referencia")),
    )

    # 4.1 Gold: gold_fluoreto_mensal_eta
    df_fluoreto_gold = (
        df_base_gold.filter(lower(col("parametro")).contains("fluoreto"))
        .groupBy(
            "ano_referencia",
            "mes_referencia",
            "periodo_data",
            "municipio",
            "tipo_abastecimento",
            "nome_forma",
            "nome_eta",
            "tipo_filtracao",
            "ponto_monitoramento",
        )
        .agg(
            spark_max(
                when(col("campo_metrica") == "Percentil 95", col("valor_medido"))
            ).alias("concentracao_fluoreto_p95"),
            coalesce(
                spark_max(
                    when(
                        col("campo_metrica") == "Número de amostras analisadas",
                        col("valor_medido"),
                    )
                ).cast(IntegerType()),
                lit(0),
            ).alias("amostras_analisadas"),
            coalesce(
                spark_max(
                    when(
                        col("campo_metrica") == "Número de dados > 1,5 mg/L",
                        col("valor_medido"),
                    )
                ).cast(IntegerType()),
                lit(0),
            ).alias("amostras_acima_vmp"),
            spark_max(
                when(
                    lower(col("campo_metrica")).contains("temperatura"),
                    col("valor_medido"),
                )
            ).alias("temperatura_media_c"),
        )
        .filter(col("concentracao_fluoreto_p95").isNotNull())
        .withColumn(
            "status_conformidade",
            classificar_fluoreto(col("concentracao_fluoreto_p95")),
        )
    )

    gold_fluoreto_path = f"{bucket_gold}/sisagua/gold_fluoreto_mensal_eta/"
    df_fluoreto_gold.write.mode("overwrite").parquet(gold_fluoreto_path)
    print(f"Tabela Gold gravada: {gold_fluoreto_path}")

    # 4.2 Gold: gold_parametros_agua_resumo
    parametros_alvo = [
        "Fluoreto (mg/L)",
        "Cloro Residual Livre (mg/L)",
        "Turbidez (uT)",
        "pH",
        "Cor (uH)",
    ]
    campos_alvo = ["Percentil 95", "Número de amostras analisadas"]

    df_parametros_gold = (
        df_base_gold.filter(
            col("parametro").isin(parametros_alvo)
            & col("campo_metrica").isin(campos_alvo)
            & col("valor_medido").isNotNull()
        )
        .select(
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
        )
    )

    gold_parametros_path = f"{bucket_gold}/sisagua/gold_parametros_agua_resumo/"
    df_parametros_gold.write.mode("overwrite").parquet(gold_parametros_path)
    print(f"Tabela Gold gravada: {gold_parametros_path}")

except Exception as e:
    print(f"Erro ao processar Controle Mensal: {str(e)}")
    raise

job.commit()
