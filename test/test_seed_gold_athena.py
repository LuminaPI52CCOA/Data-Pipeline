import os
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

import seed_gold_athena


class TestSeedGoldAthena(unittest.TestCase):
    def test_parse_valor_sisagua_converte_virgula_e_censurados(self):
        self.assertAlmostEqual(seed_gold_athena.parse_valor_sisagua("0,8"), 0.8)
        self.assertAlmostEqual(seed_gold_athena.parse_valor_sisagua("1,665"), 1.665)
        self.assertEqual(seed_gold_athena.parse_valor_sisagua("MENOR_LD"), 0.0)
        self.assertEqual(seed_gold_athena.parse_valor_sisagua("menor_lq"), 0.0)
        self.assertIsNone(seed_gold_athena.parse_valor_sisagua(None))
        self.assertIsNone(seed_gold_athena.parse_valor_sisagua("INVALIDO"))

    def test_classificar_fluoreto_regras_cecol(self):
        self.assertEqual(seed_gold_athena.classificar_fluoreto(0.40), "Sub-ótimo (Risco Cárie)")
        self.assertEqual(seed_gold_athena.classificar_fluoreto(0.55), "Ótimo (Ideal)")
        self.assertEqual(seed_gold_athena.classificar_fluoreto(0.84), "Ótimo (Ideal)")
        self.assertEqual(seed_gold_athena.classificar_fluoreto(0.85), "Supra-ótimo (Atenção)")
        self.assertEqual(seed_gold_athena.classificar_fluoreto(1.49), "Supra-ótimo (Atenção)")
        self.assertEqual(seed_gold_athena.classificar_fluoreto(1.50), "Inaceitável (VMP Excedido)")

    def test_build_sisagua_gold_dataframes_com_csv_real(self):
        if not seed_gold_athena.DEFAULT_CSV_PATH.exists():
            self.skipTest("CSV de Santo Andre nao disponivel neste ambiente.")

        df_fluoreto, df_parametros = seed_gold_athena.build_sisagua_gold_dataframes(
            seed_gold_athena.DEFAULT_CSV_PATH, enrich=False
        )
        self.assertEqual(len(df_fluoreto), 70)
        self.assertGreater(len(df_parametros), 1000)
        self.assertSetEqual(
            set(df_fluoreto.columns),
            {
                "ano_referencia",
                "mes_referencia",
                "periodo_data",
                "municipio",
                "tipo_abastecimento",
                "nome_forma",
                "nome_eta",
                "tipo_filtracao",
                "ponto_monitoramento",
                "concentracao_fluoreto_p95",
                "amostras_analisadas",
                "amostras_acima_vmp",
                "temperatura_media_c",
                "status_conformidade",
            },
        )
        self.assertTrue((df_fluoreto["municipio"] == "SANTO ANDRE").all())

    def test_save_local_parquets_gera_arquivos_validos(self):
        if not seed_gold_athena.DEFAULT_CSV_PATH.exists():
            self.skipTest("CSV de Santo Andre nao disponivel neste ambiente.")

        df_fluoreto, df_parametros = seed_gold_athena.build_sisagua_gold_dataframes(
            seed_gold_athena.DEFAULT_CSV_PATH, enrich=True
        )
        df_silver, df_telemetria = seed_gold_athena.build_logs_dataframes(
            seed_gold_athena.DEFAULT_EVIDENCIAS_DIR
        )
        df_pac, df_proc = seed_gold_athena.load_clinical_data(force_fallback=True)
        df_correlacao = seed_gold_athena.build_correlacao_agua_carie_df(df_fluoreto, df_pac, df_proc)
        df_previsao = seed_gold_athena.build_previsao_campanhas_df(df_fluoreto, df_correlacao)

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir)
            seed_gold_athena.save_local_parquets(
                out,
                df_fluoreto=df_fluoreto,
                df_parametros=df_parametros,
                df_telemetria=df_telemetria,
                df_silver_logs=df_silver,
                df_correlacao=df_correlacao,
                df_previsao=df_previsao,
            )

            p_flu = out / "sisagua" / "gold_fluoreto_mensal_eta" / "gold_fluoreto_mensal_eta.parquet"
            p_par = out / "sisagua" / "gold_parametros_agua_resumo" / "gold_parametros_agua_resumo.parquet"
            p_tel = out / "logs" / "gold_telemetria_resumo" / "gold_telemetria_resumo.parquet"
            p_cor = out / "sisagua" / "gold_correlacao_agua_carie" / "gold_correlacao_agua_carie.parquet"
            p_prv = (
                out
                / "sisagua"
                / "gold_previsao_campanhas_preventivas"
                / "gold_previsao_campanhas_preventivas.parquet"
            )

            self.assertTrue(p_flu.exists())
            self.assertTrue(p_par.exists())
            self.assertTrue(p_tel.exists())
            self.assertTrue(p_cor.exists())
            self.assertTrue(p_prv.exists())
            self.assertEqual(pq.read_table(p_flu).num_rows, len(df_fluoreto))
            self.assertEqual(pq.read_table(p_tel).num_rows, len(df_telemetria))
            self.assertEqual(pq.read_table(p_cor).num_rows, len(df_correlacao))
            self.assertEqual(pq.read_table(p_prv).num_rows, len(df_previsao))

    def test_parse_lumina_sql_fallback_consistente(self):
        if not seed_gold_athena.DEFAULT_SQL_FALLBACK_PATH.exists():
            self.skipTest("lumina.sql nao disponivel neste ambiente.")

        df_pac, df_proc = seed_gold_athena.parse_lumina_sql_fallback(
            seed_gold_athena.DEFAULT_SQL_FALLBACK_PATH, reference_date=date(2026, 12, 1)
        )
        self.assertEqual(len(df_pac), 66)
        self.assertEqual(int(df_pac["historico_carie"].sum()), 33)
        self.assertGreater(int(df_proc["consultas_restauracao_canal"].sum()), 25)

        etas = df_pac["bairro"].apply(lambda b: seed_gold_athena.mapear_bairro_eta(b)[0])
        df_pac["nome_eta"] = etas
        taxas = df_pac.groupby("nome_eta")["historico_carie"].mean() * 100.0
        self.assertAlmostEqual(taxas["OLHO DAGUA"], 80.7692, places=2)
        self.assertAlmostEqual(taxas["SAC"], 50.0, places=2)
        self.assertAlmostEqual(taxas["UTA GUSTAVO"], 25.0, places=2)

    def test_build_correlacao_e_previsao_agua_carie(self):
        if not seed_gold_athena.DEFAULT_CSV_PATH.exists():
            self.skipTest("CSV de Santo Andre nao disponivel neste ambiente.")

        df_fluoreto, _ = seed_gold_athena.build_sisagua_gold_dataframes(
            seed_gold_athena.DEFAULT_CSV_PATH, enrich=True
        )
        df_pac, df_proc = seed_gold_athena.load_clinical_data(force_fallback=True)
        df_corr = seed_gold_athena.build_correlacao_agua_carie_df(df_fluoreto, df_pac, df_proc)

        self.assertSetEqual(
            set(df_corr.columns),
            set(seed_gold_athena.SCHEMA_GOLD_CORRELACAO.names),
        )
        # Grao unico
        grain_cols = [
            "ano_referencia",
            "mes_referencia",
            "periodo_data",
            "bairro",
            "nome_eta",
            "tipo_abastecimento",
            "faixa_etaria",
        ]
        self.assertEqual(len(df_corr), len(df_corr.drop_duplicates(subset=grain_cols)))
        self.assertTrue((df_corr["indice_risco_ambiental"].between(0.0, 100.0)).all())

        mes11 = df_corr[df_corr["mes_referencia"] == 11]
        self.assertEqual(int(mes11["total_pacientes"].sum()), 66)
        self.assertEqual(int(mes11["pacientes_com_carie"].sum()), 33)

        df_prev = seed_gold_athena.build_previsao_campanhas_df(df_fluoreto, df_corr)
        self.assertSetEqual(
            set(df_prev.columns),
            set(seed_gold_athena.SCHEMA_GOLD_PREVISAO.names),
        )
        self.assertSetEqual(set(df_prev["tipo_registro"].unique()), {"REAL", "PREVISAO"})
        prev_fut = df_prev[df_prev["tipo_registro"] == "PREVISAO"]
        self.assertSetEqual(
            set(prev_fut["periodo_data"].unique()),
            {"2026-12-01", "2027-01-01", "2027-02-01"},
        )
        self.assertTrue(prev_fut["fluoreto_real_mg_l"].isna().all())
        self.assertTrue(prev_fut["fluoreto_previsto_mg_l"].notna().all())
        self.assertTrue((prev_fut["cenario_campanha_casos"] <= prev_fut["cenario_baseline_casos"]).all())
        # Em OLHO DAGUA no verao, previsao deve acionar alerta sub-otimo (< 0.55 mg/L)
        olho_fut = prev_fut[prev_fut["nome_eta"] == "OLHO DAGUA"]
        self.assertTrue((olho_fut["fluoreto_previsto_mg_l"] < 0.55).any())

    def test_upload_preserving_glue_nao_apaga_part_files(self):
        if not seed_gold_athena.DEFAULT_CSV_PATH.exists():
            self.skipTest("CSV de Santo Andre nao disponivel neste ambiente.")

        with tempfile.TemporaryDirectory() as tmpdir:
            p_local = Path(tmpdir) / "gold_fluoreto_mensal_eta.parquet"
            df_flu, _ = seed_gold_athena.build_sisagua_gold_dataframes(
                seed_gold_athena.DEFAULT_CSV_PATH, enrich=True
            )
            seed_gold_athena.write_parquet_with_schema(df_flu, p_local, seed_gold_athena.SCHEMA_GOLD_FLUORETO)

            # Simula S3 com part-00000 do Glue contendo apenas os registros sem enriquecimento
            df_glue_only, _ = seed_gold_athena.build_sisagua_gold_dataframes(
                seed_gold_athena.DEFAULT_CSV_PATH, enrich=False
            )
            p_glue = Path(tmpdir) / "glue.parquet"
            seed_gold_athena.write_parquet_with_schema(
                df_glue_only, p_glue, seed_gold_athena.SCHEMA_GOLD_FLUORETO
            )

            mock_s3 = MagicMock()
            mock_s3.list_objects_v2.return_value = {
                "Contents": [{"Key": "sisagua/gold_fluoreto_mensal_eta/part-00000-glue.snappy.parquet"}]
            }
            mock_body = MagicMock()
            mock_body.read.return_value = p_glue.read_bytes()
            mock_s3.get_object.return_value = {"Body": mock_body}

            seed_gold_athena._upload_sisagua_table_preserving_glue(
                mock_s3,
                "lumina-sptech-gold-test",
                "gold_fluoreto_mensal_eta",
                p_local,
                seed_gold_athena.SCHEMA_GOLD_FLUORETO,
                ["ano_referencia", "mes_referencia", "tipo_abastecimento", "nome_eta", "ponto_monitoramento"],
            )

            mock_s3.delete_object.assert_not_called()
            mock_s3.upload_file.assert_called_once()
            _, bucket_arg, key_arg = mock_s3.upload_file.call_args[0]
            self.assertEqual(bucket_arg, "lumina-sptech-gold-test")
            self.assertEqual(key_arg, "sisagua/gold_fluoreto_mensal_eta/gold_fluoreto_mensal_eta_complemento.parquet")

    def test_load_clinical_data_habilita_tls_com_db_ssl_true(self):
        import pandas as pd
        from unittest.mock import patch

        fake_conn = MagicMock()
        fake_pymysql = MagicMock()
        fake_pymysql.connect.return_value = fake_conn

        df_pac_mock = pd.DataFrame(
            [{"id_cliente": 1, "bairro": "Centro", "cep": "09010000", "data_nascimento": "1990-05-15", "historico_carie": 0}]
        )
        df_proc_mock = pd.DataFrame(
            [{"ano_referencia": 2026, "mes_referencia": 11, "bairro": "Centro", "data_nascimento": "1990-05-15", "id_consulta": 10}]
        )

        with patch.dict(os.environ, {"DB_SSL": "true"}, clear=False), patch.dict(
            sys.modules, {"pymysql": fake_pymysql}
        ), patch("pandas.read_sql", side_effect=[df_pac_mock, df_proc_mock]):
            df_pac, df_proc = seed_gold_athena.load_clinical_data(
                mysql_host="127.0.0.1",
                mysql_port=3307,
                mysql_user="lumina_user",
                mysql_password="secret",
            )

        self.assertEqual(len(df_pac), 1)
        self.assertEqual(len(df_proc), 1)
        _, kwargs = fake_pymysql.connect.call_args
        self.assertEqual(kwargs.get("ssl"), {"ssl_mode": "REQUIRED"})


if __name__ == "__main__":
    unittest.main()
