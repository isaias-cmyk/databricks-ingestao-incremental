"""Unit tests for the V3 read-only evidence collector (no Spark/Delta/Git)."""
import copy
import unittest
from dataclasses import replace

from medallion_lab.evidence_collector_v3 import (
    EvidenceCollectorConfigV3,
    coletar_evidencias_v3,
)
from medallion_lab.lineage import gerar_id_ocorrencia

LOAD = "CARGA_LAB_RECOVERY_V3_001"
HASH = "2c07e96be05d03e5281675051bb90e42490f4ada3583444339d8adb51f06818d"
FONTE = "lab_medalhao_csv/vendas"
FILE = "vendas_recovery_v3_001.csv"


def fixture():
    bronze = [
        dict(id_carga=LOAD, id_venda="9301", cod_produto="P01", qtd_vendida="3",
             arquivo_origem=FILE, linha_origem=1),
        dict(id_carga=LOAD, id_venda="9302", cod_produto="P03", qtd_vendida="1",
             arquivo_origem=FILE, linha_origem=2),
        dict(id_carga=LOAD, id_venda="9303", cod_produto="P99", qtd_vendida="2",
             arquivo_origem=FILE, linha_origem=3),
    ]
    trace = []
    for b in bronze:
        good = b["id_venda"] != "9303"
        trace.append(dict(
            id_ocorrencia=gerar_id_ocorrencia(FONTE, HASH, b["linha_origem"]),
            id_carga=LOAD, id_venda=b["id_venda"], fonte=FONTE,
            arquivo_origem=FILE, hash_arquivo=HASH,
            linha_origem=b["linha_origem"],
            destino_previsto="GOLD" if good else "AUDITORIA",
            status_linhagem="VALIDADO" if good else "REJEITADO",
            motivo_rejeicao=None if good else "PRODUTO SEM CADASTRO",
        ))
    return {
        "controle": [dict(id_carga=LOAD, nome_arquivo=FILE,
                          caminho_arquivo="/Volumes/workspace/bronze/lab_medalhao_csv/incremental/" + FILE,
                          hash_sha256=HASH)],
        "bronze": bronze,
        "linhagem": trace,
        "silver": [
            dict(id_venda=9301, cod_produto="P01", qtd_vendida=3, preco_venda="89.90",
                 valor_total="269.70", arquivo_origem=FILE),
            dict(id_venda=9302, cod_produto="P03", qtd_vendida=1, preco_venda="1450.00",
                 valor_total="1450.00", arquivo_origem=FILE),
        ],
        "gold": [
            dict(id_venda=9301, cod_produto="P01", qtd_vendida=3, preco_venda="89.90", valor_total="269.70"),
            dict(id_venda=9302, cod_produto="P03", qtd_vendida=1, preco_venda="1450.00", valor_total="1450.00"),
        ],
        "auditoria": [dict(id_venda="9303", cod_produto="P99", qtd_vendida="2",
                           motivo_inconsistencia="PRODUTO SEM CADASTRO", arquivo_origem=FILE)],
    }


class FakeReader:
    def __init__(self, data=None):
        self.data = fixture() if data is None else data
        self.calls = []

    def __call__(self, _spark, table, columns, key, values, limit):
        kind = table.split(".")[-1]
        aliases = {"controle_ingestao_arquivos_lab": "controle",
                   "vendas_incremental_lab": "bronze" if key == "id_carga" and "linha_origem" in columns else "silver",
                   "auditoria_qualidade": "auditoria",
                   "fato_vendas_incremental_lab": "gold",
                   "linhagem_ocorrencias_lab": "linhagem"}
        if kind == "vendas_incremental_lab" and "linha_origem" in columns:
            kind = "bronze"
        elif kind == "vendas_incremental_lab":
            kind = "silver"
        else:
            kind = aliases[kind]
        self.calls.append(kind)
        return [copy.deepcopy(row) for row in self.data[kind] if row[key] in values][:limit + 1]


class CollectorV3Tests(unittest.TestCase):
    def run_case(self, data=None, config=None, load=LOAD, reader=None):
        client = reader if reader is not None else FakeReader(data)
        report = coletar_evidencias_v3(
            None, load, config=config, fn_ler=client,
        )
        self.assertEqual(report["modo"], "DRY_RUN")
        self.assertTrue(report["dry_run"])
        self.assertFalse(report["ligacao_transacional_gold_comprovada"])
        self.assertFalse(report["hash_bytes_csv_recalculado"])
        self.assertEqual(report["escritas_delta"], 0)
        return report, client

    def blocked(self, data, expected):
        r, _ = self.run_case(data=data)
        self.assertEqual(r["resultado"], "BLOQUEADO")
        self.assertIn(expected, str(r["erros"]))

    def test_01_completed_baseline(self):
        r, reader = self.run_case()
        self.assertEqual(r["resultado"], "EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES")
        self.assertEqual(r["contagens"], dict(bronze=3, linhagem=3, silver=2, gold=2, auditoria=1))
        self.assertEqual(len(r["ocorrencias"]), 3)
        self.assertTrue(all(x["classificacao"] == "OCORRENCIA_COMPLETA" for x in r["ocorrencias"]))
        self.assertEqual(len(reader.calls), 7)

    def test_02_dry_run_false_rejected_before_reads(self):
        reader = FakeReader()
        r, _ = self.run_case(config=replace(EvidenceCollectorConfigV3(), dry_run=False), reader=reader)
        self.assertEqual(r["resultado"], "BLOQUEADO")
        self.assertIn("ESCRITA_NAO_AUTORIZADA", str(r["erros"]))
        self.assertEqual(reader.calls, [])

    def test_03_invalid_id_before_reads(self):
        reader = FakeReader()
        r, _ = self.run_case(load="  ", reader=reader)
        self.assertEqual(r["resultado"], "BLOQUEADO")
        self.assertEqual(reader.calls, [])

    def test_04_missing_control(self):
        d = fixture(); d["controle"] = []
        self.blocked(d, "CONTROLE_AUSENTE")

    def test_05_duplicate_control(self):
        d = fixture(); d["controle"] *= 2
        self.blocked(d, "CONTROLE_AUSENTE")

    def test_06_invalid_hash(self):
        d = fixture(); d["controle"][0]["hash_sha256"] = "invalid"
        self.blocked(d, "HASH_CONTROLE_INVALIDO")

    def test_07_collision_with_other_load(self):
        d = fixture()
        d["bronze"].append(dict(d["bronze"][0], id_carga="OUTRA_CARGA"))
        self.blocked(d, "COLISAO_OU_AMBIGUIDADE")

    def test_08_bronze_duplicate_id(self):
        d = fixture(); d["bronze"][1]["id_venda"] = "9301"
        self.blocked(d, "ID_VENDA_DUPLICADO")

    def test_09_bronze_duplicate_line(self):
        d = fixture(); d["bronze"][1]["linha_origem"] = 1
        self.blocked(d, "OCORRENCIA_DUPLICADA_BRONZE")

    def test_10_trace_missing(self):
        d = fixture(); d["linhagem"].pop()
        self.blocked(d, "CONTAGEM_LINHAGEM")

    def test_11_trace_tampering(self):
        d = fixture(); d["linhagem"][0]["id_venda"] = "9999"
        self.blocked(d, "LINHAGEM_METADADOS_DIVERGENTES")

    def test_12_trace_duplicate_occurrence(self):
        d = fixture(); d["linhagem"][1]["id_ocorrencia"] = d["linhagem"][0]["id_ocorrencia"]
        self.blocked(d, "LINHAGEM_IDENTIDADE_INEXISTENTE_OU_DUPLICADA")

    def test_13_invalid_destination(self):
        d = fixture(); d["linhagem"][0]["destino_previsto"] = "SILVER_GOLD"
        r, _ = self.run_case(d)
        self.assertEqual(r["resultado"], "BLOQUEAR_OU_EXIGIR_REVISAO")
        self.assertEqual(r["ocorrencias"][0]["classificacao"], "BLOQUEAR_DIVERGENCIA")

    def test_14_gold_duplicate(self):
        d = fixture(); d["gold"].append(dict(d["gold"][0]))
        r, _ = self.run_case(d)
        self.assertEqual(r["resultado"], "BLOQUEAR_OU_EXIGIR_REVISAO")
        self.assertEqual(r["ocorrencias"][0]["classificacao"], "BLOQUEAR_DIVERGENCIA")

    def test_15_gold_wrong_amount(self):
        d = fixture(); d["gold"][0]["valor_total"] = "999.99"
        r, _ = self.run_case(d)
        self.assertEqual(r["resultado"], "BLOQUEAR_OU_EXIGIR_REVISAO")
        self.assertIn("SILVER_GOLD_VALOR_TOTAL_DIVERGENTE", r["ocorrencias"][0]["problemas"])

    def test_16_silver_wrong_quantity(self):
        d = fixture(); d["silver"][0]["qtd_vendida"] = 7
        r, _ = self.run_case(d)
        self.assertEqual(r["resultado"], "BLOQUEAR_OU_EXIGIR_REVISAO")
        self.assertIn("SILVER_QUANTIDADE_DIVERGENTE", r["ocorrencias"][0]["problemas"])

    def test_17_missing_gold_is_blocked_with_lineage_present(self):
        d = fixture(); d["gold"].pop(0)
        r, _ = self.run_case(d)
        self.assertEqual(r["resultado"], "BLOQUEAR_OU_EXIGIR_REVISAO")
        self.assertNotEqual(r["ocorrencias"][0]["classificacao"], "OCORRENCIA_COMPLETA")

    def test_18_wrong_audit_reason(self):
        d = fixture(); d["auditoria"][0]["motivo_inconsistencia"] = "ERRO DESCONHECIDO"
        r, _ = self.run_case(d)
        self.assertEqual(r["resultado"], "BLOQUEAR_OU_EXIGIR_REVISAO")
        self.assertIn("MOTIVO_AUDITORIA_DIVERGENTE", r["ocorrencias"][2]["problemas"])

    def test_19_false_read_limit(self):
        d = fixture(); d["silver"] *= 2
        r, _ = self.run_case(d, config=replace(EvidenceCollectorConfigV3(), max_registros=3))
        self.assertEqual(r["resultado"], "BLOQUEADO")
        self.assertIn("LEITURA_INVALIDA", str(r["erros"]))

    def test_20_invalid_limit(self):
        reader = FakeReader()
        r, _ = self.run_case(reader=reader, config=replace(EvidenceCollectorConfigV3(), max_registros=1001))
        self.assertIn("LIMITE_INVALIDO", str(r["erros"]))
        self.assertEqual(reader.calls, [])

    def test_21_noncanonical_id(self):
        d = fixture(); d["bronze"][0]["id_venda"] = "09301"
        self.blocked(d, "ID_VENDA_NAO_CANONICO")

    def test_22_invalid_reader(self):
        r = coletar_evidencias_v3(None, LOAD, fn_ler=object())
        self.assertEqual(r["resultado"], "BLOQUEADO")
        self.assertIn("LEITOR_INVALIDO", str(r["erros"]))

    def test_23_source_status_conflict(self):
        d = fixture(); d["linhagem"][0]["status_linhagem"] = "REJEITADO"
        r, _ = self.run_case(d)
        self.assertEqual(r["resultado"], "BLOQUEAR_OU_EXIGIR_REVISAO")
        self.assertIn("STATUS_LINHAGEM_DIVERGENTE", r["ocorrencias"][0]["problemas"])

    def test_24_invalid_table_path(self):
        reader = FakeReader()
        cfg = replace(EvidenceCollectorConfigV3(), gold="other; DROP TABLE x")
        r, _ = self.run_case(config=cfg, reader=reader)
        self.assertIn("TABELA_INVALIDA_GOLD", str(r["erros"]))
        self.assertEqual(reader.calls, [])


if __name__ == "__main__":
    unittest.main()
