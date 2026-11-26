"""Read-only reconciliation for a controlled batch; id_venda is NOT global lineage."""
from collections import Counter
from decimal import Decimal, InvalidOperation
from .config import ReconcileConfig


def _decimal(valor):
    if valor is None:
        return None
    try:
        return Decimal(str(valor))
    except (InvalidOperation, TypeError, ValueError):
        return None


def _indexar(linhas):
    indice = {}
    for linha in linhas:
        indice.setdefault(str(linha["id_venda"]), []).append(linha)
    return indice


def reconciliar_carga_v2(spark_session, id_carga: str, config: ReconcileConfig) -> dict:
    from pyspark.sql import functions as F

    if config.dry_run is not True:
        raise RuntimeError("ESCRITA_NAO_AUTORIZADA")
    if not isinstance(id_carga, str) or not id_carga.strip():
        raise ValueError("ID_CARGA_INVALIDO")

    bronze = (spark_session.table(config.bronze)
              .filter(F.col("id_carga") == id_carga)
              .select("id_venda", "cod_produto", "qtd_vendida", "linha_origem")
              .collect())
    if not bronze:
        return {"id_carga": id_carga, "status": "BLOQUEADO",
                "motivos": ["BRONZE_AUSENTE"], "dry_run": True}

    ids = [str(x["id_venda"]) for x in bronze]
    contagem_ids = Counter(ids)
    try:
        ids_numericos = sorted(set(int(x) for x in ids))
    except (TypeError, ValueError):
        return {"id_carga": id_carga, "status": "BLOQUEADO",
                "motivos": ["ID_VENDA_INVALIDO"], "dry_run": True}
    ids_strings = [str(x) for x in ids_numericos]
    codigos = sorted(set(str(x["cod_produto"]) for x in bronze if x["cod_produto"] is not None))

    silver = (spark_session.table(config.silver)
              .filter(F.col("id_venda").isin(ids_numericos))
              .select("id_venda", "cod_produto", "qtd_vendida", "preco_venda", "valor_total")
              .collect())
    auditoria = (spark_session.table(config.auditoria)
                 .filter(F.col("id_venda").isin(ids_strings))
                 .select("id_venda", "motivo_inconsistencia").collect())
    gold = (spark_session.table(config.gold)
            .filter(F.col("id_venda").isin(ids_numericos))
            .select("id_venda", "cod_produto", "qtd_vendida", "preco_venda", "valor_total")
            .collect())
    produtos = (spark_session.table(config.produtos)
                .filter(F.col("cod_produto").isin(codigos))
                .select("cod_produto", "preco_venda").collect())
    mapa_produtos = {str(p["cod_produto"]): p for p in produtos}
    mapa_silver, mapa_auditoria, mapa_gold = (_indexar(x) for x in (silver, auditoria, gold))

    detalhes = []
    for b in bronze:
        venda, produto = str(b["id_venda"]), str(b["cod_produto"])
        quantidade = _decimal(b["qtd_vendida"])
        s = mapa_silver.get(venda, [])
        a = mapa_auditoria.get(venda, [])
        g = mapa_gold.get(venda, [])
        motivos = []
        if contagem_ids[venda] != 1:
            motivos.append("ID_DUPLICADO_NA_CARGA")
        cadastro = mapa_produtos.get(produto)
        if cadastro is None:
            destino = "AUDITORIA"
            if s or g:
                motivos.append("PRODUTO_INVALIDO_PUBLICADO")
            if len(a) != 1:
                motivos.append("AUDITORIA_AUSENTE_OU_DUPLICADA")
            elif a[0]["motivo_inconsistencia"] != "PRODUTO SEM CADASTRO":
                motivos.append("MOTIVO_AUDITORIA_DIVERGENTE")
        else:
            destino = "SILVER_GOLD"
            if len(s) != 1:
                motivos.append("SILVER_AUSENTE_OU_DUPLICADA")
            if len(g) != 1:
                motivos.append("GOLD_AUSENTE_OU_DUPLICADA")
            if a:
                motivos.append("AUDITORIA_INESPERADA")
            preco = _decimal(cadastro["preco_venda"])
            if quantidade is None or quantidade <= 0 or preco is None or preco < 0:
                motivos.append("VALORES_ORIGEM_INVALIDOS")
            else:
                total_esperado = quantidade * preco
                for nome, linhas in (("SILVER", s), ("GOLD", g)):
                    if len(linhas) != 1:
                        continue
                    item = linhas[0]
                    if str(item["cod_produto"]) != produto:
                        motivos.append(f"{nome}_PRODUTO_DIVERGENTE")
                    if _decimal(item["qtd_vendida"]) != quantidade:
                        motivos.append(f"{nome}_QUANTIDADE_DIVERGENTE")
                    if _decimal(item["preco_venda"]) != preco:
                        motivos.append(f"{nome}_PRECO_DIVERGENTE")
                    if _decimal(item["valor_total"]) != total_esperado:
                        motivos.append(f"{nome}_TOTAL_DIVERGENTE")
        detalhes.append({"id_venda": venda, "cod_produto": produto, "destino": destino,
                         "ocorrencias_silver": len(s), "ocorrencias_auditoria": len(a),
                         "ocorrencias_gold": len(g),
                         "status": "RECONCILIADO" if not motivos else "INVESTIGAR",
                         "motivos": motivos})
    falhas = sum(x["status"] != "RECONCILIADO" for x in detalhes)
    return {"id_carga": id_carga, "total_bronze": len(bronze), "total_silver": len(silver),
            "total_auditoria": len(auditoria), "total_gold": len(gold),
            "registros_reconciliados": len(detalhes) - falhas,
            "registros_com_divergencia": falhas,
            "status": "RECONCILIACAO_APROVADA" if falhas == 0 else "BLOQUEAR_INVESTIGAR_DIVERGENCIAS",
            "dry_run": True, "detalhes": detalhes}
