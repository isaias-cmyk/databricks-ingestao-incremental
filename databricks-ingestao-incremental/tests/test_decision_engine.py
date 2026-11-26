import unittest
from copy import deepcopy
from medallion_lab.decision_engine import avaliar_execucao_v2


P = {"id_carga": "CARGA_LAB_20261120_001", "estado": "CONCLUIDO", "linhas_bronze": 3,
     "linhas_distintas": 3, "registros_lidos": 3, "registros_validos": 2,
     "registros_rejeitados": 1, "registros_inseridos": 3,
     "decisao": "BLOQUEAR_REPROCESSAMENTO", "dry_run": True}
R = {"id_carga": P["id_carga"], "total_bronze": 3, "total_silver": 2,
     "total_auditoria": 1, "total_gold": 2, "registros_reconciliados": 3,
     "registros_com_divergencia": 0, "status": "RECONCILIACAO_APROVADA",
     "dry_run": True,
     "detalhes": [{"id_venda": "9101", "status": "RECONCILIADO", "motivos": [], "destino": "SILVER_GOLD"},
                  {"id_venda": "9102", "status": "RECONCILIADO", "motivos": [], "destino": "SILVER_GOLD"},
                  {"id_venda": "9103", "status": "RECONCILIADO", "motivos": [], "destino": "AUDITORIA"}]}


class DecisionTests(unittest.TestCase):
    def check_case(self, change, expected):
        p, r = deepcopy(P), deepcopy(R)
        change(p, r)
        self.assertEqual(avaliar_execucao_v2(p, r), expected)

    def test_01_completed(self): self.check_case(lambda p, r: None, "CONCLUIDO_NAO_REPROCESSAR")
    def test_02_identity(self): self.check_case(lambda p, r: r.update(id_carga="OTHER"), "BLOQUEAR_IDENTIDADE_DIVERGENTE")
    def test_03_missing_row(self): self.check_case(lambda p, r: r["detalhes"].pop(), "BLOQUEAR_CONTAGEM_DIVERGENTE")
    def test_04_duplicate(self): self.check_case(lambda p, r: r["detalhes"][1].update(id_venda="9101"), "BLOQUEAR_IDS_DUPLICADOS_OU_NULOS")
    def test_05_divergence(self): self.check_case(lambda p, r: r["detalhes"][0].update(motivos=["TOTAL_DIVERGENTE"]), "BLOQUEAR_DIVERGENCIAS")
    def test_06_wrong_counter(self): self.check_case(lambda p, r: p.update(registros_validos=99), "BLOQUEAR_CONTADORES_INCONSISTENTES")
    def test_07_unknown_state(self): self.check_case(lambda p, r: p.update(estado="UNKNOWN"), "BLOQUEAR_ESTADO_INCONSISTENTE")
    def test_08_dry_run(self): self.check_case(lambda p, r: r.update(dry_run=False), "BLOQUEAR_MODO_NAO_SEGURO")
    def test_09_review(self): self.check_case(lambda p, r: p.update(estado="SILVER_PROCESSADA", decisao="EXIGIR_RECONCILIACAO"), "EXIGIR_RECUPERACAO_SUPERVISIONADA")
    def test_10_missing_evidence(self): self.check_case(lambda p, r: r.pop("detalhes"), "BLOQUEAR_EVIDENCIAS_INCOMPLETAS")
    def test_11_invalid_preflight(self): self.assertEqual(avaliar_execucao_v2(None, R), "BLOQUEAR_ENTRADA_INVALIDA")
    def test_12_null_counter(self): self.check_case(lambda p, r: p.update(registros_validos=None), "BLOQUEAR_CONTADORES_INCONSISTENTES")
    def test_13_negative_counter(self): self.check_case(lambda p, r: p.update(registros_validos=-1), "BLOQUEAR_CONTADORES_INCONSISTENTES")
    def test_14_string_counter(self): self.check_case(lambda p, r: p.update(registros_validos="2"), "BLOQUEAR_CONTADORES_INCONSISTENTES")
    def test_15_conflicting_status(self): self.check_case(lambda p, r: p.update(decisao="EXIGIR_RECONCILIACAO"), "BLOQUEAR_ESTADO_INCONSISTENTE")
    def test_16_boolean_counter(self): self.check_case(lambda p, r: p.update(registros_validos=True), "BLOQUEAR_CONTADORES_INCONSISTENTES")
    def test_17_non_dict_row(self): self.check_case(lambda p, r: r["detalhes"].__setitem__(0, None), "BLOQUEAR_EVIDENCIAS_INCOMPLETAS")

if __name__ == "__main__": unittest.main()
