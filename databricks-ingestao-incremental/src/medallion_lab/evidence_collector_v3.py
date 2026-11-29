"""Evidence Collector V3: conservatively inspect a controlled Delta lab batch.

No DML, DDL, filesystem writes or Git operations. Results describe observable
consistency, NOT transaction-level Gold ownership or authorization to recover.
"""

from collections import Counter
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import re

from .lineage import gerar_id_ocorrencia
from .recovery_validator_v3 import classificar_ocorrencia_v3


@dataclass(frozen=True)
class EvidenceCollectorConfigV3:
    controle: str = "workspace.bronze.controle_ingestao_arquivos_lab"
    bronze: str = "workspace.bronze.vendas_incremental_lab"
    silver: str = "workspace.silver.vendas_incremental_lab"
    auditoria: str = "workspace.silver.auditoria_qualidade"
    gold: str = "workspace.gold.fato_vendas_incremental_lab"
    linhagem: str = "workspace.bronze.linhagem_ocorrencias_lab"
    fonte: str = "lab_medalhao_csv/vendas"
    dry_run: bool = True
    max_registros: int = 1000


_COLUNAS = {
    "controle": ("id_carga", "nome_arquivo", "caminho_arquivo", "hash_sha256"),
    "bronze": ("id_carga", "id_venda", "cod_produto", "qtd_vendida",
               "arquivo_origem", "linha_origem"),
    "linhagem": ("id_ocorrencia", "id_carga", "id_venda", "fonte",
                "arquivo_origem", "hash_arquivo", "linha_origem",
                "destino_previsto", "status_linhagem", "motivo_rejeicao"),
    "silver": ("id_venda", "cod_produto", "qtd_vendida", "preco_venda",
               "valor_total", "arquivo_origem"),
    "gold": ("id_venda", "cod_produto", "qtd_vendida", "preco_venda",
             "valor_total"),
    "auditoria": ("id_venda", "cod_produto", "qtd_vendida",
                 "motivo_inconsistencia", "arquivo_origem"),
}


def _ler_spark(spark_session, tabela, colunas, campo, valores, limite):
    """Only Spark table/select/filter/limit/collect; reject oversized results."""
    from pyspark.sql import functions as F

    if not valores:
        return []
    df = spark_session.table(tabela).select(*colunas)
    if len(valores) == 1:
        df = df.filter(F.col(campo) == valores[0])
    else:
        df = df.filter(F.col(campo).isin(valores))
    rows = df.limit(limite + 1).collect()
    if len(rows) > limite:
        raise ValueError("LIMITE_EXCEDIDO")
    return [row.asDict(recursive=False) for row in rows]


def _decimal(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return d if d.is_finite() else None


def _id_canonico(value):
    """Destination BIGINT is safe only for unambiguous canonical positive IDs."""
    if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]*", value):
        raise ValueError("ID_VENDA_NAO_CANONICO")
    number = int(value)
    if number > 9223372036854775807:
        raise ValueError("ID_VENDA_FORA_BIGINT")
    return number


def _indice(rows):
    groups = {}
    for row in rows:
        key = str(row.get("id_venda"))
        groups.setdefault(key, []).append(row)
    return groups


def coletar_evidencias_v3(spark_session, id_carga, config=None, fn_ler=None):
    """Return a fail-closed DRY_RUN report with per-occurrence classifications.

    fn_ler is a read-only dependency for unit testing. It must implement the
    same signature as _ler_spark; injection does not authorize any side effects.
    """
    report = {
        "id_carga": id_carga if isinstance(id_carga, str) else None,
        "modo": "DRY_RUN",
        "dry_run": True,
        "resultado": "BLOQUEADO",
        "ocorrencias": [],
        "erros": [],
        "ligacao_transacional_gold_comprovada": False,
        "hash_bytes_csv_recalculado": False,
        "escritas_delta": 0,
    }
    try:
        cfg = config if config is not None else EvidenceCollectorConfigV3()
        if getattr(cfg, "dry_run", None) is not True:
            raise ValueError("ESCRITA_NAO_AUTORIZADA")
        if not isinstance(id_carga, str) or not id_carga.strip():
            raise ValueError("ID_CARGA_INVALIDO")
        limite = getattr(cfg, "max_registros", None)
        if type(limite) is not int or not 1 <= limite <= 1000:
            raise ValueError("LIMITE_INVALIDO")
        if not isinstance(cfg.fonte, str) or not cfg.fonte.strip():
            raise ValueError("FONTE_INVALIDA")
        if fn_ler is not None and not callable(fn_ler):
            raise ValueError("LEITOR_INVALIDO")
        for kind in _COLUNAS:
            tabela = getattr(cfg, kind, None)
            if (not isinstance(tabela, str)
                    or not re.fullmatch(r"[A-Za-z_][\w]*\.[A-Za-z_][\w]*\.[A-Za-z_][\w]*", tabela)):
                raise ValueError("TABELA_INVALIDA_" + kind.upper())

        reader = fn_ler if fn_ler is not None else _ler_spark

        def read(kind, field, values):
            raw = reader(spark_session, getattr(cfg, kind), _COLUNAS[kind],
                         field, values, limite)
            if not isinstance(raw, list) or len(raw) > limite:
                raise ValueError("LEITURA_INVALIDA_" + kind.upper())
            if any(not isinstance(x, dict) or any(k not in x for k in _COLUNAS[kind])
                   for x in raw):
                raise ValueError("ESQUEMA_INVALIDO_" + kind.upper())
            return raw

        controls = read("controle", "id_carga", [id_carga])
        if len(controls) != 1 or controls[0]["id_carga"] != id_carga:
            raise ValueError("CONTROLE_AUSENTE_DUPLICADO_OU_DIVERGENTE")
        ctl = controls[0]
        hash_file = ctl["hash_sha256"]
        if not isinstance(hash_file, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", hash_file):
            raise ValueError("HASH_CONTROLE_INVALIDO")
        if any(not isinstance(ctl[k], str) or not ctl[k].strip()
               for k in ("nome_arquivo", "caminho_arquivo")):
            raise ValueError("ORIGEM_CONTROLE_INVALIDA")

        bronze = read("bronze", "id_carga", [id_carga])
        if not bronze or any(x["id_carga"] != id_carga for x in bronze):
            raise ValueError("BRONZE_AUSENTE_OU_DIVERGENTE")

        expected = {}
        numeric_ids = []
        ids = []
        for b in bronze:
            vid = b["id_venda"]
            numeric_ids.append(_id_canonico(vid))
            ids.append(vid)
            number = b["linha_origem"]
            if type(number) is not int or number < 1:
                raise ValueError("LINHA_ORIGEM_INVALIDA")
            if not isinstance(b["arquivo_origem"], str) or not b["arquivo_origem"].strip():
                raise ValueError("ARQUIVO_ORIGEM_INVALIDO")
            if not isinstance(b["cod_produto"], str) or not b["cod_produto"].strip():
                raise ValueError("PRODUTO_ORIGEM_INVALIDO")
            qty = _decimal(b["qtd_vendida"])
            if qty is None or qty <= 0:
                raise ValueError("QUANTIDADE_ORIGEM_INVALIDA")
            occ = gerar_id_ocorrencia(cfg.fonte, hash_file, number)
            if occ in expected:
                raise ValueError("OCORRENCIA_DUPLICADA_BRONZE")
            expected[occ] = b
        if len(set(ids)) != len(ids):
            raise ValueError("ID_VENDA_DUPLICADO_BRONZE")

        # An id reused in a different Bronze load makes Silver/Gold ownership
        # ambiguous. Query across all loads; only collected IDs are exposed.
        all_bronze = read("bronze", "id_venda", ids)
        if len(all_bronze) != len(bronze) or any(
                x["id_carga"] != id_carga for x in all_bronze):
            raise ValueError("COLISAO_OU_AMBIGUIDADE_ENTRE_CARGAS")
        if Counter((x["id_venda"], x["linha_origem"]) for x in all_bronze) != Counter(
                (x["id_venda"], x["linha_origem"]) for x in bronze):
            raise ValueError("BRONZE_IDENTIDADES_DIVERGENTES")

        trace = read("linhagem", "id_carga", [id_carga])
        trace_map = {}
        if len(trace) != len(bronze):
            raise ValueError("CONTAGEM_LINHAGEM_DIVERGENTE")
        for t in trace:
            key = t["id_ocorrencia"]
            if key in trace_map or key not in expected:
                raise ValueError("LINHAGEM_IDENTIDADE_INEXISTENTE_OU_DUPLICADA")
            b = expected[key]
            if (t["id_carga"] != id_carga or t["id_venda"] != b["id_venda"]
                    or t["linha_origem"] != b["linha_origem"]
                    or t["arquivo_origem"] != b["arquivo_origem"]
                    or t["fonte"] != cfg.fonte
                    or not isinstance(t["hash_arquivo"], str)
                    or t["hash_arquivo"].lower() != hash_file.lower()):
                raise ValueError("LINHAGEM_METADADOS_DIVERGENTES")
            trace_map[key] = t

        silver = _indice(read("silver", "id_venda", numeric_ids))
        gold = _indice(read("gold", "id_venda", numeric_ids))
        audit = _indice(read("auditoria", "id_venda", ids))
        for key in sorted(expected, key=lambda k: expected[k]["linha_origem"]):
            b = expected[key]
            vid = b["id_venda"]
            t = trace_map[key]
            s, g, a = silver.get(vid, []), gold.get(vid, []), audit.get(vid, [])
            issues = []
            dest = t["destino_previsto"]
            if dest == "GOLD":
                kind, required_status = "VALIDO", "VALIDADO"
            elif dest == "AUDITORIA":
                kind, required_status = "REJEITADO", "REJEITADO"
            else:
                kind, required_status = None, None
                issues.append("DESTINO_DESCONHECIDO")
            if t["status_linhagem"] != required_status:
                issues.append("STATUS_LINHAGEM_DIVERGENTE")
            for layer, records in (("SILVER", s), ("GOLD", g), ("AUDITORIA", a)):
                for rec in records:
                    if rec["cod_produto"] != b["cod_produto"]:
                        issues.append(layer + "_PRODUTO_DIVERGENTE")
                    if _decimal(rec["qtd_vendida"]) != _decimal(b["qtd_vendida"]):
                        issues.append(layer + "_QUANTIDADE_DIVERGENTE")
                    if layer != "GOLD" and rec["arquivo_origem"] != b["arquivo_origem"]:
                        issues.append(layer + "_ARQUIVO_DIVERGENTE")
            if len(s) == 1 and len(g) == 1:
                for field in ("preco_venda", "valor_total"):
                    v1, v2 = _decimal(s[0][field]), _decimal(g[0][field])
                    if v1 is None or v2 is None or v1 != v2:
                        issues.append("SILVER_GOLD_" + field.upper() + "_DIVERGENTE")
                price, total = _decimal(s[0]["preco_venda"]), _decimal(s[0]["valor_total"])
                if price is None or price < 0 or total is None or total != price * _decimal(b["qtd_vendida"]):
                    issues.append("TOTAL_VENDA_INCONSISTENTE")
            if kind == "REJEITADO" and len(a) == 1:
                if a[0]["motivo_inconsistencia"] != "PRODUTO SEM CADASTRO":
                    issues.append("MOTIVO_AUDITORIA_DIVERGENTE")
                if not isinstance(t["motivo_rejeicao"], str) or not t["motivo_rejeicao"].strip():
                    issues.append("MOTIVO_LINHAGEM_AUSENTE")
            classification = classificar_ocorrencia_v3(
                kind, len(s), len(g), len(a), 1,
                divergencia=bool(issues),
            )
            report["ocorrencias"].append({
                "id_ocorrencia": key,
                "id_venda": vid,
                "linha_origem": b["linha_origem"],
                "destino_previsto": dest,
                "classificacao": classification,
                "problemas": sorted(set(issues)),
            })

        report["contagens"] = {
            "bronze": len(bronze), "linhagem": len(trace),
            "silver": sum(len(v) for v in silver.values()),
            "gold": sum(len(v) for v in gold.values()),
            "auditoria": sum(len(v) for v in audit.values()),
        }
        report["resultado"] = (
            "EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES"
            if all(x["classificacao"] == "OCORRENCIA_COMPLETA" for x in report["ocorrencias"])
            else "BLOQUEAR_OU_EXIGIR_REVISAO"
        )
    except Exception as exc:
        report["erros"].append({"tipo": type(exc).__name__, "mensagem": str(exc)[:500]})
        report["resultado"] = "BLOQUEADO"
    return report
