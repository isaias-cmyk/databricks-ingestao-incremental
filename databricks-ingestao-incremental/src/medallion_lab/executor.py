"""Read-only orchestrator with explicit dependencies and fail-closed results."""
from datetime import datetime, timezone
from .config import PreflightConfig, ReconcileConfig
from .preflight import executar_preflight_v2
from .reconcile import reconciliar_carga_v2
from .decision_engine import avaliar_execucao_v2


def executar_pipeline_v2(
    spark_session, id_carga: str,
    config_preflight: PreflightConfig | None = None,
    config_reconcile: ReconcileConfig | None = None,
    fn_preflight=executar_preflight_v2,
    fn_reconcile=reconciliar_carga_v2,
    fn_decisao=avaliar_execucao_v2,
) -> dict:
    config_preflight = config_preflight or PreflightConfig()
    config_reconcile = config_reconcile or ReconcileConfig()
    inicio = datetime.now(timezone.utc)
    relatorio = {"id_carga": id_carga, "modo": "DRY_RUN", "status_executor": "BLOQUEADO",
                 "decisao_final": "BLOQUEAR_NAO_AVALIADO", "etapas": {}, "erros": [],
                 "inicio_utc": inicio.isoformat()}
    try:
        if config_preflight.dry_run is not True or config_reconcile.dry_run is not True:
            raise RuntimeError("MODO_PRODUTIVO_NAO_AUTORIZADO")
        pre = fn_preflight(spark_session, id_carga, config_preflight)
        if not isinstance(pre, dict):
            raise RuntimeError("PREFLIGHT_RETORNO_INVALIDO")
        relatorio["etapas"]["preflight"] = {"estado": pre.get("estado"), "decisao": pre.get("decisao")}
        if pre.get("decisao") not in ("BLOQUEAR_REPROCESSAMENTO", "EXIGIR_RECONCILIACAO"):
            relatorio["decisao_final"] = pre.get("decisao") or "BLOQUEAR_PREFLIGHT"
            return relatorio
        rec = fn_reconcile(spark_session, id_carga, config_reconcile)
        if not isinstance(rec, dict):
            raise RuntimeError("RECONCILIACAO_RETORNO_INVALIDO")
        relatorio["etapas"]["reconciliacao"] = {
            "status": rec.get("status"), "bronze": rec.get("total_bronze"),
            "silver": rec.get("total_silver"), "auditoria": rec.get("total_auditoria"),
            "gold": rec.get("total_gold"), "divergencias": rec.get("registros_com_divergencia")}
        decisao = fn_decisao(pre, rec)
        relatorio["decisao_final"] = decisao
        relatorio["etapas"]["decision_engine"] = {"status": "EXECUTADO", "decisao": decisao}
        if decisao == "CONCLUIDO_NAO_REPROCESSAR":
            relatorio["status_executor"] = "CONCLUIDO_SEM_ESCRITA"
        elif decisao == "EXIGIR_RECUPERACAO_SUPERVISIONADA":
            relatorio["status_executor"] = "AGUARDANDO_REVISAO"
    except Exception as erro:
        relatorio["status_executor"] = "ERRO"
        relatorio["decisao_final"] = "BLOQUEAR_FALHA_EXECUTOR"
        relatorio["erros"].append({"tipo": type(erro).__name__, "mensagem": str(erro)})
    finally:
        fim = datetime.now(timezone.utc)
        relatorio["fim_utc"] = fim.isoformat()
        relatorio["duracao_segundos"] = round((fim - inicio).total_seconds(), 3)
    return relatorio
