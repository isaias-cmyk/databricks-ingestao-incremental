"""Read-only batch preflight. No DDL or DML."""
from .config import PreflightConfig


def executar_preflight_v2(spark_session, id_carga: str, config: PreflightConfig) -> dict:
    from pyspark.sql import functions as F

    if config.dry_run is not True:
        raise RuntimeError("ESCRITA_NAO_AUTORIZADA")
    if not isinstance(id_carga, str) or not id_carga.strip():
        raise ValueError("ID_CARGA_INVALIDO")

    registros = (spark_session.table(config.controle)
                 .filter(F.col("id_carga") == id_carga).limit(2).collect())
    if len(registros) != 1:
        raise RuntimeError("CONTROLE_AUSENTE_OU_DUPLICADO")
    c = registros[0]

    b = (spark_session.table(config.bronze)
         .filter(F.col("id_carga") == id_carga)
         .agg(F.count("*").alias("linhas"),
              F.countDistinct("linha_origem").alias("distintas"),
              F.count(F.when(F.col("linha_origem").isNull(), 1)).alias("sem_origem"))
         .first())
    linhas, distintas, sem_origem = (int(b[x]) for x in ("linhas", "distintas", "sem_origem"))

    campos = ("registros_lidos", "registros_validos", "registros_rejeitados", "registros_inseridos")
    contadores = {k: int(c[k]) if c[k] is not None else -1 for k in campos}
    lidos, validos, rejeitados, inseridos = (contadores[k] for k in campos)

    identidade_ok = all(isinstance(c[k], str) and bool(c[k].strip())
                       for k in ("nome_arquivo", "caminho_arquivo", "hash_sha256"))
    contadores_ok = (all(v >= 0 for v in contadores.values())
                    and validos + rejeitados == lidos and inseridos == linhas)
    rastreabilidade_ok = linhas == distintas and sem_origem == 0
    estado = c["status_processamento"]

    if not identidade_ok:
        decisao = "BLOQUEAR_IDENTIDADE"
    elif not contadores_ok:
        decisao = "BLOQUEAR_CONTADORES"
    elif not rastreabilidade_ok:
        decisao = "BLOQUEAR_RASTREABILIDADE"
    elif estado == "CONCLUIDO":
        decisao = ("BLOQUEAR_REPROCESSAMENTO"
                   if c["data_fim"] is not None and c["mensagem_erro"] is None
                   else "BLOQUEAR_ESTADO_INCONSISTENTE")
    elif estado == "ERRO":
        decisao = "BLOQUEAR_INVESTIGAR_FALHA"
    elif estado in ("PREPARADO", "BRONZE_CARREGADA", "SILVER_PROCESSADA"):
        decisao = "EXIGIR_RECONCILIACAO"
    else:
        decisao = "BLOQUEAR_ESTADO"

    return {"id_carga": id_carga, "estado": estado, "linhas_bronze": linhas,
            "linhas_distintas": distintas, **contadores, "decisao": decisao, "dry_run": True}
