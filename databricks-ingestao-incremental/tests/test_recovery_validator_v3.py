"""Unit tests for the pure occurrence classifier; no Spark or writes."""
import unittest
from medallion_lab.recovery_validator_v3 import classificar_ocorrencia_v3 as classify


class RecoveryValidatorV3Tests(unittest.TestCase):
    def test_01_valido_sem_destino_aguarda_silver(self):
        self.assertEqual(classify("VALIDO", 0, 0, 0, 0), "SILVER_PENDENTE")

    def test_02_valido_na_silver_aguarda_gold(self):
        self.assertEqual(classify("VALIDO", 1, 0, 0, 0), "GOLD_PENDENTE")

    def test_03_valido_na_gold_aguarda_linhagem(self):
        self.assertEqual(classify("VALIDO", 1, 1, 0, 0), "LINHAGEM_PENDENTE")

    def test_04_valido_completo(self):
        self.assertEqual(classify("VALIDO", 1, 1, 0, 1), "OCORRENCIA_COMPLETA")

    def test_05_rejeitado_aguarda_auditoria(self):
        self.assertEqual(classify("REJEITADO", 0, 0, 0, 0), "AUDITORIA_PENDENTE")

    def test_06_rejeitado_na_auditoria_aguarda_linhagem(self):
        self.assertEqual(classify("REJEITADO", 0, 0, 1, 0), "LINHAGEM_PENDENTE")

    def test_07_rejeitado_completo(self):
        self.assertEqual(classify("REJEITADO", 0, 0, 1, 1), "OCORRENCIA_COMPLETA")

    def test_08_valido_gold_sem_silver_bloqueia(self):
        self.assertEqual(classify("VALIDO", 0, 1, 0, 0), "BLOQUEAR_DIVERGENCIA")

    def test_09_valido_na_auditoria_bloqueia(self):
        self.assertEqual(classify("VALIDO", 1, 1, 1, 0), "BLOQUEAR_DIVERGENCIA")

    def test_10_rejeitado_na_gold_bloqueia(self):
        self.assertEqual(classify("REJEITADO", 0, 1, 1, 0), "BLOQUEAR_DIVERGENCIA")

    def test_11_duplicidade_bloqueia(self):
        self.assertEqual(classify("VALIDO", 2, 1, 0, 0), "BLOQUEAR_DIVERGENCIA")

    def test_12_entrada_invalida_ou_divergente_bloqueia(self):
        for args in [("X", 1, 1, 0, 1), ("VALIDO", True, 1, 0, 0),
                     ("REJEITADO", 0, 0, -1, 0)]:
            with self.subTest(args=args):
                self.assertEqual(classify(*args), "BLOQUEAR_DIVERGENCIA")
        self.assertEqual(classify("VALIDO", 1, 1, 0, 1, divergencia=True), "BLOQUEAR_DIVERGENCIA")


if __name__ == "__main__":
    unittest.main()
