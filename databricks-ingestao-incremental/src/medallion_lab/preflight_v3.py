"""Preflight V3: inspecao somente leitura de uma carga."""

from pyspark.sql import functions as F

from .config import PreflightConfig
from .recovery_planner_v3 import (
    EstadoCargaV3,
    planejar_recuperacao_v3,
)


def executar_preflight_v3(
    spark_session,
    id_carga: str,
    config: PreflightConfig | None = None,
) -> dict:

    config = config or PreflightConfig()

    if config.dry_run is not True:
        raise RuntimeError("ESCRITA_NAO_AUTORIZADA")

    if not isinstance(id_carga, str) or not id_carga.strip():
        raise ValueError("ID_CARGA_INVALIDO")

    controles = (
        spark_session.table(config.controle)
        .filter(F.col("id_carga") == id_carga)
        .limit(2)
        .collect()
    )

    if len(controles) != 1:
        raise RuntimeError("CONTROLE_AUSENTE_OU_DUPLICADO")

    controle = controles[0]

    identidade_ok = all(
        isinstance(controle[campo], str)
        and bool(controle[campo].strip())
        for campo in (
            "nome_arquivo",
            "caminho_arquivo",
            "hash_sha256",
        )
    )

    if not identidade_ok:
        return {
            "id_carga": id_carga,
            "decisao": "BLOQUEAR_IDENTIDADE",
            "dry_run": True,
        }

    bronze = (
        spark_session.table(config.bronze)
        .filter(F.col("id_carga") == id_carga)
        .agg(
            F.count("*").alias("total"),
            F.countDistinct("linha_origem").alias(
                "linhas_distintas"
            ),
            F.count(
                F.when(
                    F.col("linha_origem").isNull(), 1
                )
            ).alias("sem_origem"),
        )
        .first()
    )

    estado = EstadoCargaV3(
        estado=controle["status_processamento"],
        lidos=controle["registros_lidos"],
        inseridos=controle["registros_inseridos"],
        validos=controle["registros_validos"],
        rejeitados=controle["registros_rejeitados"],
        linhas_bronze=int(bronze["total"]),
        linhas_distintas=int(
            bronze["linhas_distintas"]
        ),
        sem_origem=int(bronze["sem_origem"]),
        data_fim_preenchida=(
            controle["data_fim"] is not None
        ),
        possui_erro=(
            controle["mensagem_erro"] is not None
        ),
    )

    decisao = planejar_recuperacao_v3(estado)

    return {
        "id_carga": id_carga,
        "estado": estado.estado,
        "decisao": decisao,
        "linhas_bronze": estado.linhas_bronze,
        "linhas_distintas": estado.linhas_distintas,
        "sem_origem": estado.sem_origem,
        "registros_lidos": estado.lidos,
        "registros_inseridos": estado.inseridos,
        "registros_validos": estado.validos,
        "registros_rejeitados": estado.rejeitados,
        "identidade_controle_ok": True,
        "dry_run": True,
    }
