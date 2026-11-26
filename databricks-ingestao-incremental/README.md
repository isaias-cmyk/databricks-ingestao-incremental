# Laboratorio de ingestao incremental Databricks — pacote de validacao read-only

**Versao:** 0.1.0 (consolidacao inicial)  
**Escopo:** laboratorio `workspace` Bronze/Silver/Gold, carga `CARGA_LAB_20261120_001`.  
**Seguranca:** **nao executa INSERT, UPDATE, MERGE, DELETE, CREATE nem Jobs**. Nao altera a tabela de linhagem ja criada.

## O que existe

- `src/medallion_lab/config.py`: configuracoes imutaveis por modulo.
- `preflight.py`: valida o controle de processamento e contadores Bronze.
- `reconcile.py`: valida destinos e valores de vendas para um lote controlado.
- `decision_engine.py`: decisao pura, com bloqueios conservadores.
- `lineage.py`: SHA-256 deterministico e auditoria read-only das ocorrencias persistidas.
- `executor.py`: chama os tres primeiros componentes em sequencia, sempre em DRY_RUN.
- `tests/`: testes locais sem conexao Databricks.
- `docs/manual_tecnico.md`: escopo, resultados observados, riscos e uso.

## Executar testes locais

Da raiz deste diretorio, Python >= 3.10:

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
```

Os testes locais **nao precisam de PySpark**. Eles validam a logica pura do motor,
a funcao de identidade e a orquestracao com funcoes simuladas.

## Executar no Databricks (sem alteracoes nas tabelas)

1. Importe os arquivos do pacote para o Workspace ou Git folder Databricks. Nenhum arquivo e enviado automaticamente por este pacote.
2. Coloque o diretorio `src` no Python path do notebook, ou instale o projeto em um ambiente que suporte seu pacote.
3. Execute a celula abaixo **somente em um notebook Python** com Spark disponivel:

```python
import sys
# Adapte para o caminho real no Databricks, sem usar um caminho ficticio literalmente:
# sys.path.insert(0, "/Workspace/Users/<usuario>/<repositorio>/src")

from medallion_lab import (
    executar_pipeline_v2, verificar_linhagem_persistida,
    LineageConfig,
)

r = executar_pipeline_v2(spark, "CARGA_LAB_20261120_001")
print(r)
assert r["status_executor"] == "CONCLUIDO_SEM_ESCRITA"

l = verificar_linhagem_persistida(
    spark, "CARGA_LAB_20261120_001", LineageConfig()
)
print(l)
assert l["resultado"] == "LINHAGEM_CONFERIDA"
```

**Recomendacao:** validar em uma nova sessao Python (nao reutilizar celulas antigas) para provar que as dependencias foram empacotadas. Nao use `Run all` no notebook antigo se contiver celulas SQL de escrita.

## O que nao esta incluido

- Executor produtivo de ingestao; reprocessamento, escrita ou recuperacao automatica.
- Garantia de unicidade/concorrencia real no Delta.
- Linhagem transacional completa Bronze -> Silver -> Gold (Gold atual so possui `id_venda`).
- Job agendado, CI/CD, instalacao em Databricks ou publicacao no Git.

## Requisitos para producao

Garantir linha de origem estavel e validacao dos bytes do CSV; definir chave de negocio e versao publicada;
adotar operacoes idempotentes supervisionadas, controle de concorrencia e reconciliacao apos falhas.
