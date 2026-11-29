"""Planejamento seguro de recuperacao de cargas.

V3: somente avaliacao de estados.
Nao executa DML, DDL ou operacoes de filesystem.
"""

from dataclasses import dataclass
from typing import Literal


Decisao = Literal[
    "EXIGIR_VALIDACAO_ORIGEM",
    "EXIGIR_RECUPERACAO_SUPERVISIONADA",
    "BLOQUEAR_REPROCESSAMENTO",
    "BLOQUEAR_INVESTIGAR_FALHA",
    "BLOQUEAR_CONTADORES",
    "BLOQUEAR_RASTREABILIDADE",
    "BLOQUEAR_ESTADO_INCONSISTENTE",
    "BLOQUEAR_ESTADO",
]


@dataclass(frozen=True)
class EstadoCargaV3:
    estado: str
    lidos: int
    inseridos: int
    validos: int
    rejeitados: int
    linhas_bronze: int
    linhas_distintas: int
    sem_origem: int
    data_fim_preenchida: bool = False
    possui_erro: bool = False


def planejar_recuperacao_v3(c: EstadoCargaV3) -> Decisao:
    """Retorna apenas uma decisao; nunca executa escrita."""

    valores = (
        c.lidos,
        c.inseridos,
        c.validos,
        c.rejeitados,
        c.linhas_bronze,
        c.linhas_distintas,
        c.sem_origem,
    )

    if any(type(v) is not int or v < 0 for v in valores):
        return "BLOQUEAR_CONTADORES"

    if (
        c.linhas_bronze != c.linhas_distintas
        or c.sem_origem != 0
    ):
        return "BLOQUEAR_RASTREABILIDADE"

    if c.estado == "ERRO":
        return "BLOQUEAR_INVESTIGAR_FALHA"

    if c.possui_erro:
        return "BLOQUEAR_ESTADO_INCONSISTENTE"

    if c.estado == "CONCLUIDO":
        if (
            c.data_fim_preenchida
            and c.lidos > 0
            and c.inseridos == c.linhas_bronze == c.lidos
            and c.validos + c.rejeitados == c.lidos
        ):
            return "BLOQUEAR_REPROCESSAMENTO"

        return "BLOQUEAR_ESTADO_INCONSISTENTE"

    if c.data_fim_preenchida:
        return "BLOQUEAR_ESTADO_INCONSISTENTE"

    if c.estado == "PREPARADO":
        if all(v == 0 for v in valores):
            return "EXIGIR_VALIDACAO_ORIGEM"

        return "BLOQUEAR_ESTADO_INCONSISTENTE"

    if c.estado == "BRONZE_CARREGADA":
        if (
            c.lidos > 0
            and c.inseridos == c.linhas_bronze == c.lidos
            and c.validos + c.rejeitados <= c.lidos
        ):
            return "EXIGIR_RECUPERACAO_SUPERVISIONADA"

        return "BLOQUEAR_CONTADORES"

    if c.estado == "SILVER_PROCESSADA":
        if (
            c.lidos > 0
            and c.inseridos == c.linhas_bronze == c.lidos
            and c.validos + c.rejeitados == c.lidos
        ):
            return "EXIGIR_RECUPERACAO_SUPERVISIONADA"

        return "BLOQUEAR_CONTADORES"

    return "BLOQUEAR_ESTADO"
