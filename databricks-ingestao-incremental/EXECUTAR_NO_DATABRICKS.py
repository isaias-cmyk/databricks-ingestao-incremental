"""Copie o conteudo desta celula para um notebook Databricks Python LIMPO.

Antes: disponibilize `src/medallion_lab` em um Workspace/Git folder e
adicione o diretorio src ao sys.path. Nenhuma escrita sera executada.
"""
import json
from medallion_lab import (
    executar_pipeline_v2,
    verificar_linhagem_persistida,
    LineageConfig,
)

ID_CARGA = "CARGA_LAB_20261120_001"
resultado = executar_pipeline_v2(spark, ID_CARGA)
print("EXECUTOR V2:")
print(json.dumps(resultado, indent=2, ensure_ascii=False))
assert resultado["status_executor"] == "CONCLUIDO_SEM_ESCRITA"

linhagem = verificar_linhagem_persistida(spark, ID_CARGA, LineageConfig())
print("LINHAGEM:")
print(json.dumps(linhagem, indent=2, ensure_ascii=False))
assert linhagem["resultado"] == "LINHAGEM_CONFERIDA"
