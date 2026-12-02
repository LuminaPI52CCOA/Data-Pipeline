import unittest
from unittest.mock import patch, MagicMock
import os
import sys

# Garante regiao padrao nos ambientes de CI/CD para evitar NoRegionError
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("AWS_REGION", "us-east-1")

# Adiciona o diretorio src/lambda_extracao ao path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../src/lambda_extracao')))

import index

class TestLambdaExtracao(unittest.TestCase):

    def test_handler_sem_bucket_bronze_deve_lancar_erro(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError) as context:
                index.handler({}, {})
            self.assertIn("BUCKET_BRONZE nao configurada", str(context.exception))

    @patch('index.s3_client')
    def test_handler_com_bucket_executa_com_sucesso(self, mock_s3):
        with patch.dict(os.environ, {"BUCKET_BRONZE": "lumina-bronze-test"}):
            response = index.handler({}, {})
            self.assertEqual(response["statusCode"], 200)
            self.assertIn("Extracao finalizada", response["body"])
            # Garante que 2 arquivos foram gravados no S3 (semestral e mensal)
            self.assertEqual(mock_s3.put_object.call_count, 2)

    @patch('index.glue_client')
    @patch('index.s3_client')
    def test_handler_com_glue_job_dispara_start_job_run(self, mock_s3, mock_glue):
        mock_glue.start_job_run.return_value = {"JobRunId": "jr_test_12345"}
        with patch.dict(os.environ, {
            "BUCKET_BRONZE": "lumina-bronze-test",
            "GLUE_JOB_NAME": "lumina-bronze-to-silver-test"
        }):
            response = index.handler({}, {})
            self.assertEqual(response["statusCode"], 200)
            mock_glue.start_job_run.assert_called_once_with(JobName="lumina-bronze-to-silver-test")
            self.assertIn("jr_test_12345", response["body"])

    @patch('index.s3_client')
    def test_download_and_upload_to_s3_chama_put_object(self, mock_s3):
        index.download_and_upload_to_s3("https://dados.gov.br/dataset/.../controle_mensal.csv", "meu-bucket", "caminho/arquivo.csv")
        mock_s3.put_object.assert_called_once()
        _, kwargs = mock_s3.put_object.call_args
        self.assertEqual(kwargs["Bucket"], "meu-bucket")
        self.assertEqual(kwargs["Key"], "caminho/arquivo.csv")

    @patch('index.s3_client')
    def test_handler_grava_csv_real_22_colunas_em_latin1(self, mock_s3):
        with patch.dict(os.environ, {"BUCKET_BRONZE": "lumina-bronze-test"}):
            response = index.handler({}, {})
            self.assertEqual(response["statusCode"], 200)

        chamadas = {call.kwargs["Key"]: call.kwargs["Body"] for call in mock_s3.put_object.call_args_list}
        chave_semestral = [k for k in chamadas if "controle_semestral" in k][0]
        chave_mensal = [k for k in chamadas if "controle_mensal" in k][0]

        texto_sem = chamadas[chave_semestral].decode("latin-1")
        header_sem = texto_sem.splitlines()[0].split(";")
        self.assertEqual(len(header_sem), 36)
        self.assertEqual(header_sem[3], "NO_MUNICIPIO")

        texto_men = chamadas[chave_mensal].decode("latin-1")
        linhas_men = texto_men.splitlines()
        header_men = linhas_men[0].split(";")
        self.assertEqual(len(header_men), 22)
        self.assertEqual(header_men[4], "Município")
        self.assertEqual(header_men[19], "Parâmetro")
        self.assertIn("SANTO ANDRE", linhas_men[1])
        self.assertIn("Fluoreto (mg/L)", texto_men)

    @patch('index.urllib.request.urlopen')
    @patch('index.s3_client')
    def test_download_remoto_utf8_converte_para_latin1(self, mock_s3, mock_urlopen):
        colunas = ";".join([f"col_{i}" for i in range(21)] + ["Município"])
        csv_utf8 = f"{colunas}\n" + ";".join(["1"] * 21 + ["SANTO ANDRE"]) + "\n"
        mock_resp = MagicMock()
        mock_resp.read.return_value = csv_utf8.encode("utf-8")
        mock_resp.__enter__.return_value = mock_resp
        mock_urlopen.return_value = mock_resp

        index.download_and_upload_to_s3(
            "https://dados.gov.br/sisagua/mensal.csv",
            "lumina-bronze-test",
            "sisagua/controle_mensal/2026-12/controle_mensal.csv",
        )
        _, kwargs = mock_s3.put_object.call_args
        self.assertEqual(kwargs["Body"].decode("latin-1"), csv_utf8)

if __name__ == '__main__':
    unittest.main()

