import os
import sys
import tempfile
import unittest
from pathlib import Path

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

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir)
            seed_gold_athena.save_local_parquets(
                out,
                df_fluoreto=df_fluoreto,
                df_parametros=df_parametros,
                df_telemetria=df_telemetria,
                df_silver_logs=df_silver,
            )

            p_flu = out / "sisagua" / "gold_fluoreto_mensal_eta" / "gold_fluoreto_mensal_eta.parquet"
            p_par = out / "sisagua" / "gold_parametros_agua_resumo" / "gold_parametros_agua_resumo.parquet"
            p_tel = out / "logs" / "gold_telemetria_resumo" / "gold_telemetria_resumo.parquet"

            self.assertTrue(p_flu.exists())
            self.assertTrue(p_par.exists())
            self.assertTrue(p_tel.exists())
            self.assertEqual(pq.read_table(p_flu).num_rows, len(df_fluoreto))
            self.assertEqual(pq.read_table(p_tel).num_rows, len(df_telemetria))


if __name__ == "__main__":
    unittest.main()
