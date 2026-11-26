"""Pure decision engine: receives evidence; never reads or writes external state."""


def avaliar_execucao_v2(preflight, reconciliacao):
    if not isinstance(preflight, dict) or not isinstance(reconciliacao, dict):
        return "BLOQUEAR_ENTRADA_INVALIDA"
    if preflight.get("dry_run") is not True or reconciliacao.get("dry_run") is not True:
        return "BLOQUEAR_MODO_NAO_SEGURO"

    id_pre, id_rec = preflight.get("id_carga"), reconciliacao.get("id_carga")
    if not isinstance(id_pre, str) or not id_pre.strip() or id_pre != id_rec:
        return "BLOQUEAR_IDENTIDADE_DIVERGENTE"

    detalhes = reconciliacao.get("detalhes")
    if not isinstance(detalhes, list):
        return "BLOQUEAR_EVIDENCIAS_INCOMPLETAS"
    linhas = preflight.get("linhas_bronze")
    if type(linhas) is not int or linhas < 0:
        return "BLOQUEAR_CONTADORES_INCONSISTENTES"
    if len(detalhes) != linhas:
        return "BLOQUEAR_CONTAGEM_DIVERGENTE"
    if any(not isinstance(d, dict) for d in detalhes):
        return "BLOQUEAR_EVIDENCIAS_INCOMPLETAS"

    ids = [d.get("id_venda") for d in detalhes]
    if any(i is None for i in ids) or len(ids) != len(set(ids)):
        return "BLOQUEAR_IDS_DUPLICADOS_OU_NULOS"
    if any(d.get("status") != "RECONCILIADO" or d.get("motivos")
           or d.get("destino") not in ("SILVER_GOLD", "AUDITORIA") for d in detalhes):
        return "BLOQUEAR_DIVERGENCIAS"

    validos = sum(d["destino"] == "SILVER_GOLD" for d in detalhes)
    rejeitados = sum(d["destino"] == "AUDITORIA" for d in detalhes)
    verificacoes = (
        (validos, preflight.get("registros_validos")),
        (rejeitados, preflight.get("registros_rejeitados")),
        (validos + rejeitados, preflight.get("registros_lidos")),
        (linhas, preflight.get("registros_inseridos")),
        (linhas, preflight.get("linhas_distintas")),
        (linhas, reconciliacao.get("total_bronze")),
        (validos, reconciliacao.get("total_silver")),
        (validos, reconciliacao.get("total_gold")),
        (rejeitados, reconciliacao.get("total_auditoria")),
        (len(detalhes), reconciliacao.get("registros_reconciliados")),
        (0, reconciliacao.get("registros_com_divergencia")),
    )
    if any(type(valor) is not int or valor < 0 or type(esperado) is not int
           or valor != esperado for esperado, valor in verificacoes):
        return "BLOQUEAR_CONTADORES_INCONSISTENTES"
    if reconciliacao.get("status") != "RECONCILIACAO_APROVADA":
        return "BLOQUEAR_RECONCILIACAO"

    estado, decisao = preflight.get("estado"), preflight.get("decisao")
    if estado == "CONCLUIDO":
        return ("CONCLUIDO_NAO_REPROCESSAR" if decisao == "BLOQUEAR_REPROCESSAMENTO"
                else "BLOQUEAR_ESTADO_INCONSISTENTE")
    if estado == "ERRO":
        return "BLOQUEAR_INVESTIGAR_FALHA"
    if estado in ("PREPARADO", "BRONZE_CARREGADA", "SILVER_PROCESSADA"):
        return ("EXIGIR_RECUPERACAO_SUPERVISIONADA"
                if decisao == "EXIGIR_RECONCILIACAO"
                else "BLOQUEAR_ESTADO_INCONSISTENTE")
    return "BLOQUEAR_ESTADO_INCONSISTENTE"
