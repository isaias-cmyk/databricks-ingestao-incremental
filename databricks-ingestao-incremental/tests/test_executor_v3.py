"""Executor V3: mock preflight only; never start Spark or execute writes."""
import unittest
from copy import deepcopy
from types import SimpleNamespace
from medallion_lab.executor_v3 import executar_pipeline_v3

ID = "CARGA_TESTE_V3"
BASE = {
    "id_carga": ID,
    "dry_run": True,
    "identidade_controle_ok": True,
    "estado": "CONCLUIDO",
    "decisao": "BLOQUEAR_REPROCESSAMENTO",
    "linhas_bronze": 3,
    "linhas_distintas": 3,
    "sem_origem": 0,
    "registros_lidos": 3,
    "registros_inseridos": 3,
    "registros_validos": 2,
    "registros_rejeitados": 1,
}


class ExecutorV3Tests(unittest.TestCase):
    def run_case(self, edits=None, config=None, load_id=ID, output=None):
        value = deepcopy(BASE)
        if edits:
            value.update(edits)
        if output is not None:
            value = output
        calls = []

        def preflight(_spark, actual_id, cfg):
            calls.append((actual_id, cfg.dry_run))
            return deepcopy(value)

        report = executar_pipeline_v3(
            None, load_id,
            config_preflight=config if config is not None else SimpleNamespace(dry_run=True),
            fn_preflight=preflight,
        )
        self.assertEqual(report["modo"], "DRY_RUN")
        self.assertIn("fim_utc", report)
        self.assertIn("duracao_segundos", report)
        return report, calls

    def assert_block(self, edits, decision):
        report, calls = self.run_case(edits)
        self.assertEqual(report["decisao_final"], decision)
        self.assertEqual(report["status_executor"], "BLOQUEADO")
        self.assertEqual(len(calls), 1)
        self.assertEqual(report["erros"], [])

    def test_01_concluido_sem_reprocessamento(self):
        report, calls = self.run_case()
        self.assertEqual(report["decisao_final"], "CONCLUIDO_SEM_REPROCESSAR")
        self.assertEqual(report["status_executor"], "CONCLUIDO_SEM_ESCRITA")
        self.assertEqual(len(calls), 1)

    def test_02_bronze_interrompida_aguarda_revisao(self):
        report, _ = self.run_case({"estado": "BRONZE_CARREGADA", "decisao": "EXIGIR_RECUPERACAO_SUPERVISIONADA", "registros_validos": 0, "registros_rejeitados": 0})
        self.assertEqual(report["status_executor"], "AGUARDANDO_REVISAO")
        self.assertEqual(report["decisao_final"], "AGUARDANDO_RECUPERACAO_SUPERVISIONADA")

    def test_03_silver_interrompida_aguarda_revisao(self):
        report, _ = self.run_case({"estado": "SILVER_PROCESSADA", "decisao": "EXIGIR_RECUPERACAO_SUPERVISIONADA"})
        self.assertEqual(report["status_executor"], "AGUARDANDO_REVISAO")

    def test_04_decisao_incompativel_bloqueia(self):
        self.assert_block({"decisao": "EXIGIR_RECUPERACAO_SUPERVISIONADA"}, "BLOQUEADO_REVISAO_NECESSARIA")

    def test_05_identidade_divergente_bloqueia(self):
        self.assert_block({"id_carga": "OUTRA"}, "BLOQUEADO_IDENTIDADE_INVALIDA")

    def test_06_rastreabilidade_divergente_bloqueia(self):
        self.assert_block({"linhas_distintas": 2}, "BLOQUEADO_CONTADORES_INCONSISTENTES")

    def test_07_contadores_divergentes_bloqueia(self):
        self.assert_block({"registros_validos": 3}, "BLOQUEADO_CONTADORES_INCONSISTENTES")

    def test_08_contador_string_bloqueia(self):
        self.assert_block({"registros_lidos": "3"}, "BLOQUEADO_CONTADORES_INVALIDOS")

    def test_09_contador_booleano_bloqueia(self):
        self.assert_block({"registros_lidos": True}, "BLOQUEADO_CONTADORES_INVALIDOS")

    def test_10_resposta_incompleta_bloqueia(self):
        report, _ = self.run_case(output={"id_carga": ID, "dry_run": True, "identidade_controle_ok": True})
        self.assertEqual(report["decisao_final"], "BLOQUEADO_CONTADORES_INVALIDOS")

    def test_11_preflight_nao_dry_run_bloqueia(self):
        self.assert_block({"dry_run": False}, "BLOQUEADO_PREFLIGHT_INVALIDO")

    def test_12_config_nao_dry_run_sem_chamar_preflight(self):
        report, calls = self.run_case(config=SimpleNamespace(dry_run=False))
        self.assertEqual(report["decisao_final"], "BLOQUEADO_MODO_NAO_SEGURO")
        self.assertEqual(calls, [])

    def test_13_erro_do_preflight_falha_fechada(self):
        def fail(*_args):
            raise RuntimeError("FALHA_SIMULADA")
        report = executar_pipeline_v3(None, ID, SimpleNamespace(dry_run=True), fn_preflight=fail)
        self.assertEqual(report["status_executor"], "ERRO")
        self.assertEqual(report["decisao_final"], "BLOQUEADO_FALHA_EXECUTOR_V3")
        self.assertEqual(report["erros"][0]["mensagem"], "FALHA_SIMULADA")

    def test_14_id_vazio_bloqueia_antes_do_preflight(self):
        report, calls = self.run_case(load_id="  ")
        self.assertEqual(report["decisao_final"], "BLOQUEADO_IDENTIDADE_INVALIDA")
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
