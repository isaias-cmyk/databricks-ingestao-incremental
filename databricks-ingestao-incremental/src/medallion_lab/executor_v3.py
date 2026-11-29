"""Recovery V3 orchestration: fail-closed, read-only preflight and evidence.

The standard Spark path always invokes Evidence Collector V3 after a valid
preflight decision. Injected preflight without injected collector is preserved
ONLY for compatibility with historical mocked unit tests; it marks evidence
as NOT VERIFIED and is not a real integration validation.

No Delta writes, source-file writes, Git operations or automatic recovery.
"""

from datetime import datetime, timezone
from .config import PreflightConfig
from .preflight_v3 import executar_preflight_v3


_CONTADORES = (
    "linhas_bronze", "linhas_distintas", "sem_origem", "registros_lidos",
    "registros_inseridos", "registros_validos", "registros_rejeitados",
)


def _decidir_resultado_v3(preflight: dict, id_carga: str) -> str:
    """Preserve the published V3 decision contract and its conservative checks."""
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


def _validar_evidencias_v3(evidencias, pre, id_carga):
    """Require independently consistent counts and a fully checked occurrence set.

    Even a positive result does not prove transaction-level Gold ownership.
    """
    if not isinstance(evidencias, dict):
        return "BLOQUEADO_EVIDENCIAS_INVALIDAS"
    if (evidencias.get("id_carga") != id_carga
            or evidencias.get("dry_run") is not True
            or evidencias.get("modo") != "DRY_RUN"
            or type(evidencias.get("escritas_delta")) is not int
            or evidencias["escritas_delta"] != 0):
        return "BLOQUEADO_EVIDENCIAS_INVALIDAS"
    if (evidencias.get("ligacao_transacional_gold_comprovada") is not False
            or evidencias.get("hash_bytes_csv_recalculado") is not False):
        return "BLOQUEADO_CONTRATO_EVIDENCIAS"
    if (evidencias.get("resultado") != "EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES"
            or evidencias.get("erros") != []):
        return "BLOQUEADO_EVIDENCIAS_DIVERGENTES"

    counts = evidencias.get("contagens")
    occurrences = evidencias.get("ocorrencias")
    if not isinstance(counts, dict) or not isinstance(occurrences, list):
        return "BLOQUEADO_EVIDENCIAS_INVALIDAS"
    expected = {
        "bronze": pre["registros_lidos"],
        "linhagem": pre["registros_lidos"],
        "silver": pre["registros_validos"],
        "gold": pre["registros_validos"],
        "auditoria": pre["registros_rejeitados"],
    }
    if any(type(counts.get(k)) is not int or counts[k] != n
           for k, n in expected.items()):
        return "BLOQUEADO_CONTAGENS_EVIDENCIAS"
    if len(occurrences) != pre["registros_lidos"]:
        return "BLOQUEADO_CONTAGENS_EVIDENCIAS"
    ids_ocorrencia = set()
    destinations = {"GOLD": 0, "AUDITORIA": 0}
    for item in occurrences:
        if not isinstance(item, dict):
            return "BLOQUEADO_EVIDENCIAS_INVALIDAS"
        occ_id = item.get("id_ocorrencia")
        if not isinstance(occ_id, str) or not occ_id or occ_id in ids_ocorrencia:
            return "BLOQUEADO_IDENTIDADE_EVIDENCIAS"
        ids_ocorrencia.add(occ_id)
        dest = item.get("destino_previsto")
        if (dest not in destinations
                or item.get("classificacao") != "OCORRENCIA_COMPLETA"
                or item.get("problemas") != []):
            return "BLOQUEADO_EVIDENCIAS_DIVERGENTES"
        destinations[dest] += 1
    if (destinations["GOLD"] != pre["registros_validos"]
            or destinations["AUDITORIA"] != pre["registros_rejeitados"]):
        return "BLOQUEADO_CONTAGENS_EVIDENCIAS"
    return "EVIDENCIAS_CONSISTENTES_PRELIMINARES"


def executar_pipeline_v3(
    spark_session,
    id_carga: str,
    config_preflight: PreflightConfig | None = None,
    fn_preflight=executar_preflight_v3,
    config_collector=None,
    fn_collector=None,
) -> dict:
    """Read-only executor with standard-path Evidence Collector integration.

    The default preflight uses the default collector automatically. If a
    preflight function is injected without a collector, legacy test behavior
    remains compatible but the report marks evidence unverified. For new tests,
    inject BOTH read-only dependencies to test integrated behavior.
    """
    inicio = datetime.now(timezone.utc)
    relatorio = {
        "id_carga": id_carga if isinstance(id_carga, str) else None,
        "modo": "DRY_RUN",
        "status_executor": "BLOQUEADO",
        "decisao_final": "BLOQUEADO_NAO_AVALIADO",
        "etapas": {},
        "erros": [],
        "evidencias_verificadas": False,
        "ligacao_transacional_gold_comprovada": False,
        "hash_bytes_csv_recalculado": False,
        "escritas_delta": 0,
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

        # Validate all explicitly provided collector dependencies before Spark.
        if fn_collector is not None and not callable(fn_collector):
            relatorio["decisao_final"] = "BLOQUEADO_DEPENDENCIA_INVALIDA"
            return relatorio
        if config_collector is not None and getattr(config_collector, "dry_run", None) is not True:
            relatorio["decisao_final"] = "BLOQUEADO_MODO_NAO_SEGURO"
            return relatorio

        # Production/default read path MUST collect evidence. Historical tests
        # inject preflight and no collector; retain that explicit mock path.
        usar_collector = fn_collector is not None or fn_preflight is executar_preflight_v3
        if usar_collector:
            from .evidence_collector_v3 import (
                EvidenceCollectorConfigV3,
                coletar_evidencias_v3,
            )
            if config_collector is None:
                config_collector = EvidenceCollectorConfigV3()
            if getattr(config_collector, "dry_run", None) is not True:
                relatorio["decisao_final"] = "BLOQUEADO_MODO_NAO_SEGURO"
                return relatorio
            if fn_collector is None:
                fn_collector = coletar_evidencias_v3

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
        if decisao not in (
            "CONCLUIDO_SEM_REPROCESSAR", "AGUARDANDO_RECUPERACAO_SUPERVISIONADA"
        ):
            return relatorio

        if usar_collector:
            evidence = fn_collector(spark_session, id_carga, config_collector)
            relatorio["etapas"]["evidence_collector"] = {
                "resultado": evidence.get("resultado") if isinstance(evidence, dict) else None,
                "contagens": evidence.get("contagens") if isinstance(evidence, dict) else None,
                "total_ocorrencias": len(evidence.get("ocorrencias", []))
                    if isinstance(evidence, dict) and isinstance(evidence.get("ocorrencias"), list)
                    else None,
                "erros": evidence.get("erros") if isinstance(evidence, dict) else None,
                "ligacao_transacional_gold_comprovada": False,
            }
            validacao = _validar_evidencias_v3(evidence, pre, id_carga)
            relatorio["etapas"]["evidence_collector"]["validacao"] = validacao
            if validacao != "EVIDENCIAS_CONSISTENTES_PRELIMINARES":
                relatorio["decisao_final"] = validacao
                return relatorio
            relatorio["evidencias_verificadas"] = True
        else:
            relatorio["etapas"]["evidence_collector"] = {
                "resultado": "NAO_EXECUTADO_DEPENDENCIA_SIMULADA"
            }

        if decisao == "CONCLUIDO_SEM_REPROCESSAR":
            relatorio["status_executor"] = "CONCLUIDO_SEM_ESCRITA"
        elif decisao == "AGUARDANDO_RECUPERACAO_SUPERVISIONADA":
            relatorio["status_executor"] = "AGUARDANDO_REVISAO"
        return relatorio
    except Exception as exc:
        relatorio["status_executor"] = "ERRO"
        relatorio["decisao_final"] = "BLOQUEADO_FALHA_EXECUTOR_V3"
        relatorio["erros"].append({
            "tipo": type(exc).__name__, "mensagem": str(exc)[:500],
        })
        return relatorio
    finally:
        fim = datetime.now(timezone.utc)
        relatorio["fim_utc"] = fim.isoformat()
        relatorio["duracao_segundos"] = round(
            (fim - inicio).total_seconds(), 3
        )
