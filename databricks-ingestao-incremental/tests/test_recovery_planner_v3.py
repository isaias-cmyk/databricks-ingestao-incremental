"""Unit tests for the pure Recovery V3 planner; no Spark or writes."""
import unittest
from dataclasses import replace
from medallion_lab.recovery_planner_v3 import EstadoCargaV3, planejar_recuperacao_v3


def state(**changes):
    base = EstadoCargaV3(
        estado="CONCLUIDO", lidos=3, inseridos=3, validos=2,
        rejeitados=1, linhas_bronze=3, linhas_distintas=3,
        sem_origem=0, data_fim_preenchida=True, possui_erro=False,
    )
    return replace(base, **changes)


class RecoveryPlannerV3Tests(unittest.TestCase):
    def test_01_concluido_bloqueia_reprocessamento(self):
        self.assertEqual(planejar_recuperacao_v3(state()), "BLOQUEAR_REPROCESSAMENTO")

    def test_02_concluido_sem_data_fim_bloqueia(self):
        self.assertEqual(planejar_recuperacao_v3(state(data_fim_preenchida=False)), "BLOQUEAR_ESTADO_INCONSISTENTE")

    def test_03_preparado_limpo_exige_origem(self):
        c = state(estado="PREPARADO", lidos=0, inseridos=0, validos=0,
                  rejeitados=0, linhas_bronze=0, linhas_distintas=0,
                  data_fim_preenchida=False)
        self.assertEqual(planejar_recuperacao_v3(c), "EXIGIR_VALIDACAO_ORIGEM")

    def test_04_preparado_com_dados_bloqueia(self):
        self.assertEqual(planejar_recuperacao_v3(state(estado="PREPARADO", data_fim_preenchida=False)), "BLOQUEAR_ESTADO_INCONSISTENTE")

    def test_05_bronze_interrompida_exige_supervisao(self):
        c = state(estado="BRONZE_CARREGADA", validos=0, rejeitados=0, data_fim_preenchida=False)
        self.assertEqual(planejar_recuperacao_v3(c), "EXIGIR_RECUPERACAO_SUPERVISIONADA")

    def test_06_silver_interrompida_exige_supervisao(self):
        c = state(estado="SILVER_PROCESSADA", data_fim_preenchida=False)
        self.assertEqual(planejar_recuperacao_v3(c), "EXIGIR_RECUPERACAO_SUPERVISIONADA")

    def test_07_erro_exige_investigacao(self):
        self.assertEqual(planejar_recuperacao_v3(state(estado="ERRO")), "BLOQUEAR_INVESTIGAR_FALHA")

    def test_08_flag_erro_bloqueia(self):
        self.assertEqual(planejar_recuperacao_v3(state(possui_erro=True)), "BLOQUEAR_ESTADO_INCONSISTENTE")

    def test_09_contador_negativo_bloqueia(self):
        self.assertEqual(planejar_recuperacao_v3(state(lidos=-1)), "BLOQUEAR_CONTADORES")

    def test_10_booleano_nao_e_contador_valido(self):
        self.assertEqual(planejar_recuperacao_v3(state(validos=True)), "BLOQUEAR_CONTADORES")

    def test_11_rastreabilidade_com_linha_duplicada(self):
        self.assertEqual(planejar_recuperacao_v3(state(linhas_distintas=2)), "BLOQUEAR_RASTREABILIDADE")

    def test_12_concluido_com_soma_divergente_bloqueia(self):
        self.assertEqual(planejar_recuperacao_v3(state(rejeitados=0)), "BLOQUEAR_ESTADO_INCONSISTENTE")


if __name__ == "__main__":
    unittest.main()
