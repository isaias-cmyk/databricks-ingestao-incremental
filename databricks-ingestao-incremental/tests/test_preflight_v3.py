"""Preflight V3 contract tests with a fake read-only Spark API.

Tests never start a Spark session and do not write to Delta or local files.
"""
import unittest
from unittest.mock import patch
from medallion_lab.config import PreflightConfig
from medallion_lab.preflight_v3 import executar_preflight_v3


class Expr:
    def __init__(self, label):
        self.label = label

    def __eq__(self, other):
        return Expr(("eq", self.label, other))

    def isNull(self):
        return Expr(("isnull", self.label))

    def alias(self, label):
        return Expr(("alias", self.label, label))


class FakeFunctions:
    @staticmethod
    def col(name):
        return Expr(name)

    @staticmethod
    def count(expr):
        return Expr(("count", expr))

    @staticmethod
    def countDistinct(expr):
        return Expr(("countDistinct", expr))

    @staticmethod
    def when(condition, value):
        return Expr(("when", condition, value))


class FakeFrame:
    def __init__(self, spark, name):
        self.spark = spark
        self.name = name

    def filter(self, expression):
        self.spark.log.append(("filter", self.name))
        return self

    def limit(self, n):
        self.spark.log.append(("limit", n))
        return self

    def collect(self):
        self.spark.log.append(("collect", self.name))
        return self.spark.controls

    def agg(self, *expressions):
        self.spark.log.append(("agg", len(expressions)))
        return self

    def first(self):
        self.spark.log.append(("first", self.name))
        return self.spark.bronze


class FakeSpark:
    def __init__(self, controls=None, bronze=None):
        self.controls = [valid_control()] if controls is None else controls
        self.bronze = {"total": 3, "linhas_distintas": 3, "sem_origem": 0} if bronze is None else bronze
        self.log = []

    def table(self, name):
        self.log.append(("table", name))
        return FakeFrame(self, name)


def valid_control(**changes):
    data = {
        "nome_arquivo": "vendas_recovery_v3_001.csv",
        "caminho_arquivo": "/Volumes/workspace/bronze/lab_medalhao_csv/incremental/vendas_recovery_v3_001.csv",
        "hash_sha256": "a" * 64,
        "status_processamento": "CONCLUIDO",
        "registros_lidos": 3,
        "registros_inseridos": 3,
        "registros_validos": 2,
        "registros_rejeitados": 1,
        "data_fim": "2026-11-29T20:28:16Z",
        "mensagem_erro": None,
    }
    data.update(changes)
    return data


class PreflightV3Tests(unittest.TestCase):
    def call(self, spark=None, id_carga="CARGA_TESTE", config=None):
        with patch("medallion_lab.preflight_v3.F", FakeFunctions):
            return executar_preflight_v3(
                spark if spark is not None else FakeSpark(),
                id_carga,
                config if config is not None else PreflightConfig(),
            )

    def test_01_concluida_bloqueia_reprocessamento(self):
        spark = FakeSpark()
        result = self.call(spark)
        self.assertEqual(result["decisao"], "BLOQUEAR_REPROCESSAMENTO")
        self.assertTrue(result["dry_run"])
        self.assertEqual(result["linhas_bronze"], 3)
        self.assertEqual(len([x for x in spark.log if x[0] == "table"]), 2)

    def test_02_bronze_interrompida_exige_supervisao(self):
        control = valid_control(status_processamento="BRONZE_CARREGADA", registros_validos=0,
                                registros_rejeitados=0, data_fim=None)
        result = self.call(FakeSpark(controls=[control]))
        self.assertEqual(result["decisao"], "EXIGIR_RECUPERACAO_SUPERVISIONADA")

    def test_03_controle_ausente_bloqueia(self):
        with self.assertRaisesRegex(RuntimeError, "CONTROLE_AUSENTE_OU_DUPLICADO"):
            self.call(FakeSpark(controls=[]))

    def test_04_controle_duplicado_bloqueia(self):
        with self.assertRaisesRegex(RuntimeError, "CONTROLE_AUSENTE_OU_DUPLICADO"):
            self.call(FakeSpark(controls=[valid_control(), valid_control()]))

    def test_05_identidade_incompleta_bloqueia(self):
        result = self.call(FakeSpark(controls=[valid_control(hash_sha256="")]))
        self.assertEqual(result["decisao"], "BLOQUEAR_IDENTIDADE")
        self.assertEqual(result["dry_run"], True)

    def test_06_modo_nao_seguro_bloqueia_antes_de_ler(self):
        spark = FakeSpark()
        with self.assertRaisesRegex(RuntimeError, "ESCRITA_NAO_AUTORIZADA"):
            self.call(spark, config=PreflightConfig(dry_run=False))
        self.assertEqual(spark.log, [])

    def test_07_carga_invalida_bloqueia_antes_de_ler(self):
        spark = FakeSpark()
        with self.assertRaisesRegex(ValueError, "ID_CARGA_INVALIDO"):
            self.call(spark, id_carga="  ")
        self.assertEqual(spark.log, [])

    def test_08_rastreabilidade_invalida_bloqueia(self):
        spark = FakeSpark(bronze={"total": 3, "linhas_distintas": 2, "sem_origem": 0})
        result = self.call(spark)
        self.assertEqual(result["decisao"], "BLOQUEAR_RASTREABILIDADE")
        self.assertEqual(result["linhas_distintas"], 2)


if __name__ == "__main__":
    unittest.main()
