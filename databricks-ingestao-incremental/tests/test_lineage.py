import unittest
from medallion_lab.lineage import gerar_id_ocorrencia


class LineageTests(unittest.TestCase):
    def test_deterministic(self):
        a = gerar_id_ocorrencia("lab_medalhao_csv/vendas", "6c58214aa168029283657afd034efc7767f2045226dc6c4a00a9ed975d989139", 1)
        self.assertEqual(a, "bb4a8829e95df96417c237819d9cf77e720993f1696018271bfdd6902219e5f6")
        self.assertEqual(a, gerar_id_ocorrencia("lab_medalhao_csv/vendas", "6c58214aa168029283657afd034efc7767f2045226dc6c4a00a9ed975d989139", 1))
    def test_line_change(self):
        self.assertNotEqual(gerar_id_ocorrencia("src", "a"*64, 1), gerar_id_ocorrencia("src", "a"*64, 2))
    def test_hash_change(self):
        self.assertNotEqual(gerar_id_ocorrencia("src", "a"*64, 1), gerar_id_ocorrencia("src", "b"*64, 1))
    def test_reject_invalid_hash(self):
        with self.assertRaises(ValueError): gerar_id_ocorrencia("src", "not-a-hash", 1)
    def test_reject_zero_line(self):
        with self.assertRaises(ValueError): gerar_id_ocorrencia("src", "a"*64, 0)
    def test_reject_missing_source(self):
        with self.assertRaises(ValueError): gerar_id_ocorrencia("", "a"*64, 1)
    def test_case_normalization(self):
        self.assertEqual(gerar_id_ocorrencia("src", "A"*64, 1), gerar_id_ocorrencia("src", "a"*64, 1))

if __name__ == "__main__": unittest.main()
