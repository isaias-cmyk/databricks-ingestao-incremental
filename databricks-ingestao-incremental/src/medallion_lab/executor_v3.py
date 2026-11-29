"""Orquestrador Recovery V3: somente leitura, DRY_RUN e fail-closed.

Este modulo nao executa ingestao, recuperacao ou escritas Delta.
O preflight injetado deve ser somente leitura; a implementacao padrao e V3.
"""

from datetime import datetime, timezone
from .config import PreflightConfig
from .preflight_v3 import executar_preflight_v3


_CONTADORES = (
    "linhas_bronze",
    "linhas_distintas",
    "sem_origem",
    "registros_lidos",
    "registros_inseridos",
    "registros_validos",
    "registros_rejeitados",
)


def _decidir_resultado_v3(preflight: dict, id_carga: str) -> str:
    """Classifica evidencias sem habilitar uma operacao de escrita."""
    if not isinstance(preflight, dict) or preflight.get("dry_run") is not True:
        return "BLOQUEADO_PREFLIGHT_INVALIDO"
    if (preflight.get("id_carga") != id_carga
            or preflight.get("identidade_controle_ok") is not True):
        return "BLOQUEADO_IDENTIDADE_INVALIDA"
    if any(type(preflight.get(k)) is not int or preflight[k] < 0
           for k in _CONTADORES):
        return "BLOQUEADO_CONTADORES_INVALIDOS"

    linhas = preflight["linhas_bronze"]
    lidos = preflight["registros_lidos"]
    inseridos = preflight["registros_inseridos"]
    validos = preflight["registros_validos"]
    rejeitados = preflight["registros_rejeitados"]

    if (preflight["linhas_distintas"] != linhas
            or preflight["sem_origem"] != 0
            or linhas != inseridos or inseridos != lidos
            or validos + rejeitados > lidos):
        return "BLOQUEADO_CONTADORES_INCONSISTENTES"

    estado = preflight.get("estado")
    decisao = preflight.get("decisao")

    if (estado == "CONCLUIDO"
            and decisao == "BLOQUEAR_REPROCESSAMENTO"
            and lidos > 0 and validos + rejeitados == lidos):
        return "CONCLUIDO_SEM_REPROCESSAR"

    if (estado in ("BRONZE_CARREGADA", "SILVER_PROCESSADA")
            and decisao == "EXIGIR_RECUPERACAO_SUPERVISIONADA"
            and lidos > 0
            and (estado != "SILVER_PROCESSADA"
                 or validos + rejeitados == lidos)):
        return "AGUARDANDO_RECUPERACAO_SUPERVISIONADA"

    return "BLOQUEADO_REVISAO_NECESSARIA"


def executar_pipeline_v3(
    spark_session,
    id_carga: str,
    config_preflight: PreflightConfig | None = None,
    fn_preflight=executar_preflight_v3,
) -> dict:
    """Avalia uma carga sem permitir reprocessamento ou recuperacao automatica.

    A funcao injetada permite testes com um preflight falso, mas qualquer
    dependencia injetada deve respeitar o contrato de somente leitura.
    """
    inicio = datetime.now(timezone.utc)
    relatorio = {
        "id_carga": id_carga if isinstance(id_carga, str) else None,
        "modo": "DRY_RUN",
        "status_executor": "BLOQUEADO",
        "decisao_final": "BLOQUEADO_NAO_AVALIADO",
        "etapas": {},
        "erros": [],
        "inicio_utc": inicio.isoformat(),
    }
    try:
        if not isinstance(id_carga, str) or not id_carga.strip():
            relatorio["decisao_final"] = "BLOQUEADO_IDENTIDADE_INVALIDA"
            return relatorio

        if config_preflight is None:
            config_preflight = PreflightConfig()
        if getattr(config_preflight, "dry_run", None) is not True:
            relatorio["decisao_final"] = "BLOQUEADO_MODO_NAO_SEGURO"
            return relatorio
        if not callable(fn_preflight):
            relatorio["decisao_final"] = "BLOQUEADO_DEPENDENCIA_INVALIDA"
            return relatorio

        pre = fn_preflight(spark_session, id_carga, config_preflight)
        if not isinstance(pre, dict):
            relatorio["decisao_final"] = "BLOQUEADO_PREFLIGHT_INVALIDO"
            return relatorio

        relatorio["etapas"]["preflight"] = {
            "estado": pre.get("estado"),
            "decisao": pre.get("decisao"),
            "linhas_bronze": pre.get("linhas_bronze"),
            "registros_validos": pre.get("registros_validos"),
            "registros_rejeitados": pre.get("registros_rejeitados"),
        }
        decisao = _decidir_resultado_v3(pre, id_carga)
        relatorio["decisao_final"] = decisao

        if decisao == "CONCLUIDO_SEM_REPROCESSAR":
            relatorio["status_executor"] = "CONCLUIDO_SEM_ESCRITA"
        elif decisao == "AGUARDANDO_RECUPERACAO_SUPERVISIONADA":
            relatorio["status_executor"] = "AGUARDANDO_REVISAO"
        return relatorio

    except Exception as exc:
        relatorio["status_executor"] = "ERRO"
        relatorio["decisao_final"] = "BLOQUEADO_FALHA_EXECUTOR_V3"
        relatorio["erros"].append({
            "tipo": type(exc).__name__,
            "mensagem": str(exc),
        })
        return relatorio
    finally:
        fim = datetime.now(timezone.utc)
        relatorio["fim_utc"] = fim.isoformat()
        relatorio["duracao_segundos"] = round(
            (fim - inicio).total_seconds(), 3
        )
