"""Classificador de recuperacao V3.

Versao inicial: classificacao pura de contagens.

Nao consulta Spark.
Nao executa SQL.
Nao modifica tabelas ou arquivos.
Nao autoriza a execucao de recuperacoes.
"""


def classificar_ocorrencia_v3(
    tipo,
    silver,
    gold,
    auditoria,
    linhagem,
    divergencia=False
):
    """Classifica uma ocorrencia com evidencias previamente validadas.

    Contagens isoladas nao comprovam identidade, conteudo
    ou propriedade transacional dos registros.
    """

    contagens = (silver, gold, auditoria, linhagem)

    if (
        tipo not in ("VALIDO", "REJEITADO")
        or any(type(x) is not int or x < 0 for x in contagens)
        or type(divergencia) is not bool
    ):
        return "BLOQUEAR_DIVERGENCIA"

    if divergencia or any(x > 1 for x in contagens):
        return "BLOQUEAR_DIVERGENCIA"

    if tipo == "VALIDO":
        if auditoria != 0:
            return "BLOQUEAR_DIVERGENCIA"

        if silver == 0 and gold == 1:
            return "BLOQUEAR_DIVERGENCIA"

        if silver == 0 and gold == 0:
            if linhagem != 0:
                return "BLOQUEAR_DIVERGENCIA"
            return "SILVER_PENDENTE"

        if silver == 1 and gold == 0:
            if linhagem != 0:
                return "BLOQUEAR_DIVERGENCIA"
            return "GOLD_PENDENTE"

        if silver == 1 and gold == 1:
            return (
                "OCORRENCIA_COMPLETA"
                if linhagem == 1
                else "LINHAGEM_PENDENTE"
            )

    if tipo == "REJEITADO":
        if silver != 0 or gold != 0:
            return "BLOQUEAR_DIVERGENCIA"

        if auditoria == 0:
            if linhagem != 0:
                return "BLOQUEAR_DIVERGENCIA"
            return "AUDITORIA_PENDENTE"

        if auditoria == 1:
            return (
                "OCORRENCIA_COMPLETA"
                if linhagem == 1
                else "LINHAGEM_PENDENTE"
            )

    return "BLOQUEAR_DIVERGENCIA"
