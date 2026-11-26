"""Deterministic occurrence keys and read-only persisted-lineage checks."""
import hashlib
import json
import re
from collections import Counter
from .config import LineageConfig


def gerar_id_ocorrencia(fonte: str, hash_arquivo: str, linha_origem: int) -> str:
    if not isinstance(fonte, str) or not fonte.strip():
        raise ValueError("IDENTIDADE_FONTE_INCOMPLETA")
    if not isinstance(hash_arquivo, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", hash_arquivo):
        raise ValueError("HASH_ARQUIVO_INVALIDO")
    if type(linha_origem) is not int or linha_origem < 1:
        raise ValueError("LINHA_ORIGEM_INVALIDA")
    identidade = json.dumps([fonte, hash_arquivo.lower(), linha_origem],
                            ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(identidade.encode("utf-8")).hexdigest()


def verificar_linhagem_persistida(spark_session, id_carga: str, config: LineageConfig) -> dict:
    """Validate recorded lineage for a single batch without modifying anything.

    This does NOT prove exact linkage to each Silver/Gold Delta transaction.
    """
    from pyspark.sql import functions as F
    if config.dry_run is not True:
        raise RuntimeError("ESCRITA_NAO_AUTORIZADA")
    if not isinstance(id_carga, str) or not id_carga.strip():
        raise ValueError("ID_CARGA_INVALIDO")
    controles = (spark_session.table(config.controle)
                 .filter(F.col("id_carga") == id_carga).limit(2).collect())
    if len(controles) != 1:
        raise RuntimeError("CONTROLE_AUSENTE_OU_DUPLICADO")
    c = controles[0]
    bronze = (spark_session.table(config.bronze)
              .filter(F.col("id_carga") == id_carga)
              .select("id_venda", "arquivo_origem", "linha_origem").collect())
    linhagem = (spark_session.table(config.linhagem)
                .filter(F.col("id_carga") == id_carga).collect())
    erros = []
    if len(bronze) != len(linhagem):
        erros.append("CONTAGEM_BRONZE_LINHAGEM_DIVERGENTE")
    expected = {}
    for r in bronze:
        try:
            key = gerar_id_ocorrencia(config.fonte, c["hash_sha256"], r["linha_origem"])
            if key in expected:
                erros.append("IDENTIDADE_BRONZE_DUPLICADA")
            expected[key] = {"id_venda": str(r["id_venda"]), "arquivo_origem": r["arquivo_origem"],
                             "linha_origem": r["linha_origem"]}
        except (ValueError, TypeError):
            erros.append("IDENTIDADE_BRONZE_INVALIDA")
    counts = Counter(r["id_ocorrencia"] for r in linhagem)
    if any(n != 1 for n in counts.values()):
        erros.append("ID_OCORRENCIA_DUPLICADO_NA_CARGA")
    for r in linhagem:
        key = r["id_ocorrencia"]
        e = expected.get(key)
        if e is None:
            erros.append("OCORRENCIA_SEM_BRONZE")
            continue
        if (r["id_venda"] != e["id_venda"] or r["arquivo_origem"] != e["arquivo_origem"]
                or r["linha_origem"] != e["linha_origem"]
                or r["hash_arquivo"].lower() != str(c["hash_sha256"]).lower()
                or r["fonte"] != config.fonte):
            erros.append("METADADOS_LINHAGEM_DIVERGENTES")
    if set(expected) != set(counts):
        erros.append("IDENTIDADES_LINHAGEM_DIVERGENTES")
    return {"id_carga": id_carga, "bronze": len(bronze), "linhagem": len(linhagem),
            "identidades_distintas": len(counts), "erros": sorted(set(erros)),
            "resultado": "LINHAGEM_CONFERIDA" if not erros else "BLOQUEAR_LINHAGEM",
            "ligacao_transacional_gold_comprovada": False, "dry_run": True}
