import unittest
from medallion_lab import executar_pipeline_v2, PreflightConfig, ReconcileConfig
from test_decision_engine import P, R


class ExecutorTests(unittest.TestCase):
    def run_executor(self, p=None, r=None, pc=None, rc=None):
        return executar_pipeline_v2(
            None, "CARGA_LAB_20261120_001", pc, rc,
            fn_preflight=lambda *args: (P if p is None else p),
            fn_reconcile=lambda *args: (R if r is None else r))

    def test_completed(self):
        result = self.run_executor()
        self.assertEqual(result["status_executor"], "CONCLUIDO_SEM_ESCRITA")
        self.assertEqual(result["decisao_final"], "CONCLUIDO_NAO_REPROCESSAR")
        self.assertEqual(result["erros"], [])
        self.assertIn("fim_utc", result)

    def test_reject_write_config(self):
        result = self.run_executor(pc=PreflightConfig(dry_run=False))
        self.assertEqual(result["status_executor"], "ERRO")
        self.assertEqual(result["decisao_final"], "BLOQUEAR_FALHA_EXECUTOR")

    def test_reject_prefight_error(self):
        result = self.run_executor(p={"decisao": "BLOQUEAR_IDENTIDADE"})
        self.assertEqual(result["status_executor"], "BLOQUEADO")

    def test_reject_reconcile_divergence(self):
        other = dict(R, status="BLOQUEAR_INVESTIGAR_DIVERGENCIAS")
        result = self.run_executor(r=other)
        self.assertEqual(result["status_executor"], "BLOQUEADO")

    def test_preflight_exception(self):
        def raise_error(*args): raise RuntimeError("simulado")
        result = executar_pipeline_v2(None, "TEST", fn_preflight=raise_error)
        self.assertEqual(result["status_executor"], "ERRO")
        self.assertIn("simulado", result["erros"][0]["mensagem"])

if __name__ == "__main__": unittest.main()
