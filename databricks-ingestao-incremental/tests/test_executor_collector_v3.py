"""Integrated Executor V3 tests: injected read-only preflight and collector.

No Spark session, Delta mutations, filesystem writes or Git operations.
The real Spark contract is validated separately in the user's Databricks lab.
"""

import unittest
from copy import deepcopy
from types import SimpleNamespace

from medallion_lab.executor_v3 import executar_pipeline_v3


ID = "CARGA_TESTE_V3"
PRE = {
    "id_carga": ID, "dry_run": True, "identidade_controle_ok": True,
    "estado": "CONCLUIDO", "decisao": "BLOQUEAR_REPROCESSAMENTO",
    "linhas_bronze": 3, "linhas_distintas": 3, "sem_origem": 0,
    "registros_lidos": 3, "registros_inseridos": 3,
    "registros_validos": 2, "registros_rejeitados": 1,
}
EVIDENCE = {
    "id_carga": ID, "modo": "DRY_RUN", "dry_run": True,
    "escritas_delta": 0,
    "resultado": "EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES",
    "ligacao_transacional_gold_comprovada": False,
    "hash_bytes_csv_recalculado": False,
    "erros": [],
    "contagens": {"bronze": 3, "linhagem": 3, "silver": 2,
                  "gold": 2, "auditoria": 1},
    "ocorrencias": [
        {"id_ocorrencia": "occ-1", "destino_previsto": "GOLD",
         "classificacao": "OCORRENCIA_COMPLETA", "problemas": []},
        {"id_ocorrencia": "occ-2", "destino_previsto": "GOLD",
         "classificacao": "OCORRENCIA_COMPLETA", "problemas": []},
        {"id_ocorrencia": "occ-3", "destino_previsto": "AUDITORIA",
         "classificacao": "OCORRENCIA_COMPLETA", "problemas": []},
    ],
}


class ExecutorCollectorV3Tests(unittest.TestCase):
    def run_case(self, pre_changes=None, ev_changes=None, collector_config=None,
                 preflight_config=None, collector_output=None, collector_fn=None):
        calls = []
        pre = deepcopy(PRE)
        pre.update(pre_changes or {})
        evidence = deepcopy(EVIDENCE)
        evidence.update(ev_changes or {})
        if collector_output is not None:
            evidence = collector_output

        def fake_preflight(_spark, load_id, config):
            calls.append(("preflight", load_id, config.dry_run))
            return deepcopy(pre)

        def fake_collector(_spark, load_id, config):
            calls.append(("collector", load_id, config.dry_run))
            return deepcopy(evidence)

        result = executar_pipeline_v3(
            None, ID,
            config_preflight=preflight_config or SimpleNamespace(dry_run=True),
            fn_preflight=fake_preflight,
            config_collector=collector_config,
            fn_collector=collector_fn if collector_fn is not None else fake_collector,
        )
        self.assertEqual(result["modo"], "DRY_RUN")
        self.assertEqual(result["escritas_delta"], 0)
        self.assertIs(result["ligacao_transacional_gold_comprovada"], False)
        self.assertIs(result["hash_bytes_csv_recalculado"], False)
        self.assertIn("fim_utc", result)
        return result, calls

    def check_block(self, expected, **kwargs):
        result, calls = self.run_case(**kwargs)
        self.assertEqual(result["status_executor"], "BLOQUEADO")
        self.assertEqual(result["decisao_final"], expected)
        self.assertFalse(result["evidencias_verificadas"])
        return calls

    def test_01_integrated_complete(self):
        result, calls = self.run_case()
        self.assertEqual(result["status_executor"], "CONCLUIDO_SEM_ESCRITA")
        self.assertEqual(result["decisao_final"], "CONCLUIDO_SEM_REPROCESSAR")
        self.assertTrue(result["evidencias_verificadas"])
        self.assertEqual([c[0] for c in calls], ["preflight", "collector"])

    def test_02_evidence_blocked(self):
        self.check_block("BLOQUEADO_EVIDENCIAS_DIVERGENTES",
                         ev_changes={"resultado": "BLOQUEADO"})

    def test_03_evidence_error(self):
        self.check_block("BLOQUEADO_EVIDENCIAS_DIVERGENTES",
                         ev_changes={"erros": [{"mensagem": "falha"}]})

    def test_04_different_id(self):
        self.check_block("BLOQUEADO_EVIDENCIAS_INVALIDAS",
                         ev_changes={"id_carga": "OUTRA"})

    def test_05_unsafe_evidence_mode(self):
        self.check_block("BLOQUEADO_EVIDENCIAS_INVALIDAS",
                         ev_changes={"dry_run": False})

    def test_06_wrong_gold_count(self):
        changed = deepcopy(EVIDENCE["contagens"])
        changed["gold"] = 3
        self.check_block("BLOQUEADO_CONTAGENS_EVIDENCIAS",
                         ev_changes={"contagens": changed})

    def test_07_wrong_audit_count(self):
        changed = deepcopy(EVIDENCE["contagens"])
        changed["auditoria"] = 2
        self.check_block("BLOQUEADO_CONTAGENS_EVIDENCIAS",
                         ev_changes={"contagens": changed})

    def test_08_missing_occurrence(self):
        self.check_block("BLOQUEADO_CONTAGENS_EVIDENCIAS",
                         ev_changes={"ocorrencias": EVIDENCE["ocorrencias"][:2]})

    def test_09_duplicate_occurrence_id(self):
        items = deepcopy(EVIDENCE["ocorrencias"])
        items[2]["id_ocorrencia"] = items[1]["id_ocorrencia"]
        self.check_block("BLOQUEADO_IDENTIDADE_EVIDENCIAS",
                         ev_changes={"ocorrencias": items})

    def test_10_incomplete_occurrence(self):
        items = deepcopy(EVIDENCE["ocorrencias"])
        items[0]["classificacao"] = "GOLD_PENDENTE"
        self.check_block("BLOQUEADO_EVIDENCIAS_DIVERGENTES",
                         ev_changes={"ocorrencias": items})

    def test_11_occurrence_with_issue(self):
        items = deepcopy(EVIDENCE["ocorrencias"])
        items[0]["problemas"] = ["TOTAL_VENDA_INCONSISTENTE"]
        self.check_block("BLOQUEADO_EVIDENCIAS_DIVERGENTES",
                         ev_changes={"ocorrencias": items})

    def test_12_wrong_destination_distribution(self):
        items = deepcopy(EVIDENCE["ocorrencias"])
        items[0]["destino_previsto"] = "AUDITORIA"
        self.check_block("BLOQUEADO_CONTAGENS_EVIDENCIAS",
                         ev_changes={"ocorrencias": items})

    def test_13_nonzero_reported_writes(self):
        self.check_block("BLOQUEADO_EVIDENCIAS_INVALIDAS",
                         ev_changes={"escritas_delta": 1})

    def test_14_gold_ownership_false_claim(self):
        self.check_block("BLOQUEADO_CONTRATO_EVIDENCIAS",
                         ev_changes={"ligacao_transacional_gold_comprovada": True})

    def test_15_bytes_csv_claim(self):
        self.check_block("BLOQUEADO_CONTRATO_EVIDENCIAS",
                         ev_changes={"hash_bytes_csv_recalculado": True})

    def test_16_preflight_block_skips_collector(self):
        calls = self.check_block("BLOQUEADO_IDENTIDADE_INVALIDA",
                                 pre_changes={"identidade_controle_ok": False})
        self.assertEqual([c[0] for c in calls], ["preflight"])

    def test_17_unsafe_collector_config_before_reads(self):
        cfg = SimpleNamespace(dry_run=False)
        result, calls = self.run_case(collector_config=cfg)
        self.assertEqual(result["decisao_final"], "BLOQUEADO_MODO_NAO_SEGURO")
        self.assertEqual(calls, [])

    def test_18_collector_exception_fails_closed(self):
        def fail(*args):
            raise RuntimeError("FALHA_SIMULADA_COLETOR")
        result, calls = self.run_case(collector_fn=fail)
        self.assertEqual(result["status_executor"], "ERRO")
        self.assertEqual(result["decisao_final"], "BLOQUEADO_FALHA_EXECUTOR_V3")
        self.assertEqual([c[0] for c in calls], ["preflight"])
        self.assertEqual(result["erros"][0]["mensagem"], "FALHA_SIMULADA_COLETOR")

    def test_19_evidence_nondict_blocks(self):
        self.check_block("BLOQUEADO_EVIDENCIAS_INVALIDAS", collector_output=[])

    def test_20_incompatible_preflight_counts(self):
        changed = deepcopy(EVIDENCE["contagens"])
        changed["bronze"] = 4
        self.check_block("BLOQUEADO_CONTAGENS_EVIDENCIAS",
                         ev_changes={"contagens": changed})

    def test_21_boolean_write_counter_blocks(self):
        self.check_block("BLOQUEADO_EVIDENCIAS_INVALIDAS",
                         ev_changes={"escritas_delta": False})

    def test_22_legacy_mock_path_explicitly_unverified(self):
        def preflight(_spark, _load_id, _cfg):
            return deepcopy(PRE)
        result = executar_pipeline_v3(
            None, ID, config_preflight=SimpleNamespace(dry_run=True),
            fn_preflight=preflight,
        )
        self.assertEqual(result["status_executor"], "CONCLUIDO_SEM_ESCRITA")
        self.assertFalse(result["evidencias_verificadas"])
        self.assertEqual(result["etapas"]["evidence_collector"]["resultado"],
                         "NAO_EXECUTADO_DEPENDENCIA_SIMULADA")


if __name__ == "__main__":
    unittest.main()
