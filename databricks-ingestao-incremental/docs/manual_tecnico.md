# Manual técnico e operacional — Databricks Incremental Ingestion Lab / Recovery V3

**Documento:** manual técnico de referência · **Idioma:** português brasileiro  
**Baseline de código:** [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4) · branch `main`  
**Versão declarada no `pyproject.toml`:** `0.1.0` (não foi alterada por esta documentação)  
**Escopo:** laboratório de validação de ingestão incremental existente e suporte a decisões de recuperação supervisionada, **somente leitura / DRY_RUN**.

> **Limite de segurança:** o pacote V3 não faz ingestão, reprocessamento, escrita Delta, reparo de Silver/Gold, criação de tabelas ou recuperação automática. `CONCLUIDO_SEM_ESCRITA` significa que o executor de inspeção não executou escrita; não é prova de procedência transacional da Gold nem de integridade dos bytes de origem. Todas as execuções reais neste documento foram informadas nos resultados de notebook da homologação; esta redação não as reexecutou.

## 1. Objetivo, público e entregáveis

Este manual permite a outro engenheiro entender o **fluxo de controle e verificação** de um lote de vendas já carregado no ambiente Databricks: identificar o estado registrado, reconciliar o número de linhas, relacionar cada linha Bronze com a linhagem determinística e os destinos previstos, e gerar uma decisão conservadora, sem modificar dados. O material também registra erros reais da homologação, procedimentos de reprodução em ambiente preparado e limites documentados do projeto.

Há duas fases distintas: **V2** (Preflight, Reconcile, Decision Engine, Lineage e Executor) e **V3** (Recovery Planner, Preflight V3, Recovery Validator, Evidence Collector e Executor V3 integrado). O projeto não é a plataforma Smart Factory 360 nem um serviço produtivo de ingestão.

**Base de evidência:** arquivos Python do commit fixado; histórico `docs/manual_tecnico.md` e `docs/test_results.txt` da V2; JSONs de homologação enviados pelo operador para as etapas `40.23.65.8`, `40.23.65.9`, `40.23.66.1C`, `40.23.66.2`, `40.23.67.2A`, `40.23.67.3`, `40.23.67.4` e `40.23.67.5`. O relatório complementar em inglês é `docs/validation_report.md`. O **commit de código 49eceb9** antecede o pacote documental e, portanto, não deve ser usado isoladamente para afirmar que esse relatório já estava publicado naquela revisão.

## 2. Arquitetura e fronteiras do laboratório

```mermaid
flowchart TD
    CT[(Controle de cargas)] --> PF[Preflight V3]
    BR[(Bronze vendas)] --> PF
    CT --> EC[Evidence Collector V3]
    BR --> EC
    LN[(Linhagem de ocorrências)] --> EC
    SI[(Silver vendas)] --> EC
    GO[(Gold fato de vendas)] --> EC
    AU[(Auditoria de qualidade)] --> EC
    PF --> EX[Executor V3]
    EC --> EX
    EX -->|Concluída e coerente| OK[Não reprocessar]
    EX -->|Parcial| RV[Revisão supervisionada]
    EX -->|Divergente / inválida| BL[Bloqueado]
```

**Sequência real:** o executor chama **primeiro** o Preflight; chama o coletor apenas quando a decisão preliminar é `CONCLUIDO_SEM_REPROCESSAR` ou `AGUARDANDO_RECUPERACAO_SUPERVISIONADA`. Se a resposta do Preflight já exigir bloqueio, o coletor não é executado. A decisão após o coletor exige consistência preliminar independente. A classificação de ocorrência é uma função pura chamada dentro do coletor.

### 2.1 As seis tabelas de inspeção

| Função | Tabela Delta | Campos relevantes / limitação |
|---|---|---|
| Controle | `workspace.bronze.controle_ingestao_arquivos_lab` | `id_carga`, `nome_arquivo`, `caminho_arquivo`, `hash_sha256`, `status_processamento`, contadores, `data_fim`, `mensagem_erro` |
| Origem Bronze | `workspace.bronze.vendas_incremental_lab` | `id_carga`, `id_venda` string, `arquivo_origem`, `linha_origem`, `cod_produto`, `qtd_vendida` |
| Silver | `workspace.silver.vendas_incremental_lab` | `id_venda` numérico, `arquivo_origem`, produto, quantidade, preço, total; **não possui `id_carga`** |
| Gold | `workspace.gold.fato_vendas_incremental_lab` | `id_venda` numérico, produto, quantidade, preço, total; **não possui `id_carga`, `arquivo_origem` ou `id_ocorrencia`** |
| Auditoria | `workspace.silver.auditoria_qualidade` | `id_venda`, `arquivo_origem`, `motivo_inconsistencia`, produto e quantidade |
| Linhagem | `workspace.bronze.linhagem_ocorrencias_lab` | `id_ocorrencia`, `id_carga`, `fonte`, `hash_arquivo`, `linha_origem`, `destino_previsto`, `status_linhagem` |

As tabelas e o lote foram criados/populados **fora deste pacote de inspeção**, em trabalhos históricos no notebook Databricks. Não executar criação, `MERGE`, `UPDATE` ou inserção para reproduzir esta **validação de leitura**. O domínio `workspace` depende de acesso existente e permissões apropriadas.

### 2.2 Dados da homologação V3

- `id_carga`: `CARGA_LAB_RECOVERY_V3_001`.
- Preflight: estado `CONCLUIDO`, decisão `BLOQUEAR_REPROCESSAMENTO`.
- Bronze: **3** registros; Silver: **2**; Gold: **2**; auditoria: **1**; linhagem: **3**.
- Ocorrências: venda `9301` → `GOLD`, `9302` → `GOLD`, `9303` → `AUDITORIA`; todas `OCORRENCIA_COMPLETA`, sem problemas reportados.
- O contrato V3 usa `destino_previsto="GOLD"` ou `"AUDITORIA"`. O manual V2 antigo registra valores históricos `SILVER_GOLD`; **não misturar os vocabulários entre cargas/versões**.

## 3. Estrutura real do repositório

A pasta raiz Git contém um segundo diretório `databricks-ingestao-incremental/`. A estrutura a seguir é **relativa ao diretório interno**, que contém `pyproject.toml`:

```text
README.md                         # README histórico V2 no commit auditado
EXECUTAR_NO_DATABRICKS.py         # exemplo histórico V2
pyproject.toml                    # medallion-lab-readonly 0.1.0
docs/
  manual_tecnico.md               # manual V2 histórico, ainda publicado
  test_results.txt                # saída histórica de 29 testes
src/medallion_lab/
  __init__.py                      # exports públicos V2
  config.py                       # PreflightConfig, ReconcileConfig, LineageConfig
  preflight.py                     # V2
  reconcile.py                     # V2
  decision_engine.py               # V2
  executor.py                      # V2
  lineage.py                       # IDs e verificação de linhagem
  recovery_planner_v3.py
  preflight_v3.py
  recovery_validator_v3.py
  evidence_collector_v3.py
  executor_v3.py
tests/
  test_decision_engine.py         # 17
  test_executor.py                # 5
  test_lineage.py                 # 7
  test_recovery_planner_v3.py     # 12
  test_recovery_validator_v3.py   # 12
  test_preflight_v3.py            # 8
  test_executor_v3.py             # 14
  test_evidence_collector_v3.py   # 24
  test_executor_collector_v3.py   # 22
```

**Atenção:** o `__init__.py` versionado exporta funções V2, não `executar_pipeline_v3` nem `EvidenceCollectorConfigV3`. Fazer os imports V3 **diretamente de seus módulos**, como nos exemplos da seção 6. O `pyproject.toml` requer Python `>=3.10` e não declara PySpark como dependência; o runtime de testes/integrado deve fornecê-lo, pois `preflight_v3.py` importa `pyspark.sql.functions`.

## 4. Contratos dos módulos: o que cada função realmente faz

### 4.1 `config.py` — configurações imutáveis V2/V3

`PreflightConfig(controle, bronze, dry_run=True)` define tabelas de leitura e um bloqueio de modo de execução. `ReconcileConfig` define Bronze/Silver/Auditoria/Gold/produtos no fluxo V2. `LineageConfig` define controle, Bronze, linhagem, `fonte="lab_medalhao_csv/vendas"` e `dry_run=True`. São dataclasses `frozen=True` no código publicado.

O coletor possui **sua própria** `EvidenceCollectorConfigV3`, também imutável, com seis tabelas, `fonte`, `dry_run=True` e `max_registros=1000`. `max_registros` aceita `int` real entre 1 e 1000; booleanos não servem como limites válidos.

### 4.2 `recovery_planner_v3.py` — avaliação pura do estado

`planejar_recuperacao_v3(EstadoCargaV3)` não usa Spark e não escreve dados. Verifica contadores inteiros não negativos, quantidade distinta de linhas de origem, ausência de linhas sem origem, presença/ausência coerente de data final e flag de erro. Estados relevantes:

| Estado de controle | Condição esperada | Decisão do planner |
|---|---|---|
| `CONCLUIDO` | 3 de 3 lidas/inseridas, 2 válidas + 1 rejeitada, data final presente, sem erro | `BLOQUEAR_REPROCESSAMENTO` |
| `BRONZE_CARREGADA` | Contadores coerentes, conclusão ainda pendente | `EXIGIR_RECUPERACAO_SUPERVISIONADA` |
| `SILVER_PROCESSADA` | Contadores de processamento coerentes e sem data final | `EXIGIR_RECUPERACAO_SUPERVISIONADA` |
| `PREPARADO` | Todos os contadores zerados, sem data final | `EXIGIR_VALIDACAO_ORIGEM` |
| `ERRO` | Estado falho sem erros prioritários de contagem | `BLOQUEAR_INVESTIGAR_FALHA` |
| Outro / incoerente | Controle inválido, origem incompleta ou estado desconhecido | Decisão `BLOQUEAR_*` |

Os bloqueios de contadores/rastreabilidade são avaliados antes da interpretação final de determinados estados; portanto, não inferir um resultado apenas pelo nome do estado.

### 4.3 `preflight_v3.py` — estado + Bronze

Assinatura:

```python
def executar_preflight_v3(spark_session, id_carga: str, config=None) -> dict:
    ...
```

Procedimento no código: rejeita `dry_run=False`, rejeita `id_carga` vazio, lê até duas linhas de controle por `id_carga` e exige **exatamente uma**. Verifica presença de strings não vazias para `nome_arquivo`, `caminho_arquivo`, `hash_sha256`. Se válidas, agrega na Bronze: total de linhas, contagem distinta de `linha_origem` e linhas com origem nula; monta `EstadoCargaV3` e chama o planner. **Não consulta destinos Gold/Silver nem valida o hash de bytes**. Na execução padrão, o executor complementa a avaliação com o coletor V3.

### 4.4 `lineage.py` — identidade determinística

```python
gerar_id_ocorrencia(fonte, hash_arquivo, linha_origem)
```

A função exige `fonte` não vazia, SHA-256 do arquivo com 64 dígitos hexadecimais e linha de origem inteira positiva. Canoniza o hash com `lower()`, serializa a lista `[fonte, hash.lower(), linha_origem]` em JSON compacto UTF-8 e calcula `sha256`. Portanto, a identidade é repetível quando **fonte, hash e numeração da linha** são estáveis. Não equivale a `id_venda`, que pode ser repetido em diferentes cargas. A função `verificar_linhagem_persistida()` apenas consulta as relações Bronze/Linhagem, sem comprovar commit transacional da Gold.

### 4.5 `recovery_validator_v3.py` — classificação de ocorrência

`classificar_ocorrencia_v3(tipo, silver, gold, auditoria, linhagem, divergencia=False)` aceita `tipo="VALIDO"` ou `"REJEITADO"`; exige contadores numéricos inteiros, sem negativos, e `divergencia` booleano. Com `divergencia=True`, quantidade maior que 1 em qualquer destino, ou combinação proibida, retorna `BLOQUEAR_DIVERGENCIA`.

| Tipo | Silver | Gold | Auditoria | Linhagem | Classificação |
|---|---:|---:|---:|---:|---|
| `VALIDO` | 0 | 0 | 0 | 0 | `SILVER_PENDENTE` |
| `VALIDO` | 1 | 0 | 0 | 0 | `GOLD_PENDENTE` |
| `VALIDO` | 1 | 1 | 0 | 1 | `OCORRENCIA_COMPLETA` |
| `REJEITADO` | 0 | 0 | 0 | 0 | `AUDITORIA_PENDENTE` |
| `REJEITADO` | 0 | 0 | 1 | 1 | `OCORRENCIA_COMPLETA` |
| Qualquer | — | — | — | — | `BLOQUEAR_DIVERGENCIA` em cenário inválido |

Outras configurações admitidas também retornam `LINHAGEM_PENDENTE`. O classificador só interpreta evidências fornecidas; o coletor é quem lê e compara registros.

### 4.6 `evidence_collector_v3.py` — reconciliação read-only de seis tabelas

Assinatura:

```python
coletar_evidencias_v3(spark_session, id_carga, config=None, fn_ler=None)
```

Fluxo:

1. Inicializa relatório `modo="DRY_RUN"`, `dry_run=True`, `escritas_delta=0`, flags de comprovação transacional/CSV `False`.
2. Rejeita modo inseguro, identificador vazio, `max_registros` fora de 1–1000, leitor injetado inválido, `fonte` vazia e nomes de tabelas fora do padrão `catalog.schema.table`.
3. Lê o controle e exige uma linha com hash hexadecimal SHA-256 válido (formato, não recomputação do arquivo); verifica metadados de origem não vazios.
4. Lê Bronze por `id_carga` e valida `id_venda` canônico positivo sem zeros à esquerda e compatível com BIGINT, produto, quantidade, linha e origem.
5. Lê Bronze também por `id_venda` em todas as cargas acessíveis e bloqueia reutilização/colisão que tornaria a propriedade dos destinos ambígua.
6. Lê linhagem por `id_carga`, calcula cada `id_ocorrencia` esperado e exige correspondência exata de identidade e metadados da origem.
7. Lê Silver e Gold por IDs numéricos de venda e Auditoria pelos IDs textuais, verifica duplicatas/ausências, produto, quantidade, `arquivo_origem` (onde existe), preço e valor total, e motivo `PRODUTO SEM CADASTRO` para rejeições.
8. Para cada ocorrência, chama `classificar_ocorrencia_v3` e registra `destino_previsto`, `classificacao` e `problemas`.
9. Em caso de exceção, retorna `resultado="BLOQUEADO"` com informações do erro; em caso de divergência, `BLOQUEAR_OU_EXIGIR_REVISAO`. Consistência preliminar completa retorna `EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES`.

**Leitura limitada:** `spark_session.table(...).select(...).filter(...).limit(max_registros+1).collect()` no leitor padrão; exceder limite gera bloqueio, não amostragem silenciosa. O modo de leitura depende das permissões do runtime Databricks. Campos originários não presentes na Gold impedem comprovação transacional da associação a uma carga.

### 4.7 `executor_v3.py` — orquestração + validação final

```python
def executar_pipeline_v3(
    spark_session,
    id_carga: str,
    config_preflight=None,
    fn_preflight=executar_preflight_v3,
    config_collector=None,
    fn_collector=None,
) -> dict:
    ...  # Assinatura documentada; a implementacao real esta no modulo.
```

**Contrato padrão com Spark:** valida `id_carga`, `dry_run=True`, funções injetadas e configuração do coletor **antes de acessar Spark**; executa preflight; se estado for potencialmente coerente, executa coletor; confere `id_carga`, `modo`, `dry_run`, `escritas_delta`, flags de limitações, contagens de cinco conjuntos, número e unicidade de ocorrências, classificação completa, distribuição `GOLD`/`AUDITORIA` e ausência de problemas. Só então marca `evidencias_verificadas=True`. Não executa reparo ou reprocessamento.

| Preflight + coletor | `status_executor` | `decisao_final` |
|---|---|---|
| Concluído + evidências consistentes | `CONCLUIDO_SEM_ESCRITA` | `CONCLUIDO_SEM_REPROCESSAR` |
| Parcial admissível + evidências consistentes | `AGUARDANDO_REVISAO` | `AGUARDANDO_RECUPERACAO_SUPERVISIONADA` |
| Falha ou contradição de evidências | `BLOQUEADO` | `BLOQUEADO_*` |
| Exceção em dependência ou runtime | `ERRO` | `BLOQUEADO_FALHA_EXECUTOR_V3` |

**Compatibilidade de testes:** se uma função `fn_preflight` simulada for injetada **sem** `fn_collector`, a execução mantém comportamento legado, mas registra `evidencias_verificadas=False` e `NAO_EXECUTADO_DEPENDENCIA_SIMULADA`. Esse caminho é apenas para testes históricos e **não comprova a integração real**. Para novos testes com injeção, fornecer as duas dependências. **Atenção:** os callbacks injetados (`fn_preflight`, `fn_collector` e `fn_ler`) não são executados em sandbox; o modo DRY_RUN do executor não inspeciona efeitos colaterais de funções externas arbitrárias. Usar apenas dependências confiáveis e somente leitura.

## 5. Evidências verificadas e interpretação

### 5.1 Suíte consolidada no notebook: etapa `40.23.66.1C`

| Módulo de teste | Quantidade |
|---|---:|
| `test_decision_engine` | 17 |
| `test_executor` | 5 |
| `test_lineage` | 7 |
| `test_recovery_planner_v3` | 12 |
| `test_recovery_validator_v3` | 12 |
| `test_preflight_v3` | 8 |
| `test_executor_v3` | 14 |
| `test_evidence_collector_v3` | 24 |
| `test_executor_collector_v3` | 22 |
| **Total** | **121** |

**Resultado informado:** 121 executados, **0 falhas, 0 erros, 0 ignorados**, `OK`, 0,009 segundo de tempo do executor unitário. Testes V2 históricos no `docs/test_results.txt` publicado: **29/29**. Não confundir o tempo unitário de mocks com as consultas Spark.

### 5.2 Integração com Spark real: etapa `40.23.66.2`

```json
{
  "id_carga": "CARGA_LAB_RECOVERY_V3_001",
  "modo": "DRY_RUN",
  "status_executor": "CONCLUIDO_SEM_ESCRITA",
  "decisao_final": "CONCLUIDO_SEM_REPROCESSAR",
  "evidencias_verificadas": true,
  "bronze": 3,
  "linhagem": 3,
  "silver": 2,
  "gold": 2,
  "auditoria": 1,
  "total_ocorrencias": 3,
  "erros": [],
  "ligacao_transacional_gold_comprovada": false,
  "hash_bytes_csv_recalculado": false,
  "escritas_delta": 0,
  "duracao_segundos": 3.717
}
```

O JSON acima é um **resumo editorial dos campos do relatório informado**, não uma saída literal do executor (que contém `etapas.preflight` e `etapas.evidence_collector`). A execução reportada foi de 3,717 s; isso **não** demonstra desempenho em escala. O teste não criou nem alterou registros.

### 5.3 Etapas de identidade e consistência

- `40.23.65.2`: inventário de identidades sem colisões preliminares entre cargas.
- `40.23.65.3`: Bronze e linhagem correspondentes para 3 ocorrências.
- `40.23.65.4A`: correção da expectativa de destino para `GOLD`/`AUDITORIA`, três ocorrências consistentes.
- `40.23.65.8`: coletor sozinho, Spark real: 3 Bronze, 3 linhagem, 2 Silver, 2 Gold e 1 auditoria, todas ocorrências completas.
- `40.23.65.9`: regressão anterior à integração: 99 testes aprovados.
- `40.23.66.1B/C`: módulo recarregado e 121 testes aprovados.
- `40.23.66.2`: execução integrada com Spark real aprovada.

### 5.4 Homologação Git e scanner

- `40.23.67.2A`: quatro arquivos conferidos com hash SHA-256, exatamente um modificado e três novos; dois notebooks não rastreados preservados.
- `40.23.67.3`: 949 linhas inspecionadas por scanner estático simples; zero alertas. A ausência de alertas **não** é auditoria de segurança abrangente.
- `40.23.67.4`: stage e commit locais com hash validado. `commit_pai=6d54ffb0...`.
- `40.23.67.5`: push normal sem force, `origin/main` no SHA `49eceb979796123c56e6a978fe507ff4c473b6d4`. Confirmado posteriormente por consulta de leitura ao GitHub.

## 6. Como reproduzir com segurança

### 6.1 Pré-requisitos

- Python >= 3.10; acesso ao Databricks com PySpark e sessão `spark` ativa para o teste integrado.
- Permissão **somente de leitura** nas seis tabelas e carga já existente. O projeto publicado **não cria os datasets**.
- Checkout do commit fixado, com a pasta interna `databricks-ingestao-incremental` contendo `src/`.
- Notebook Python novo/limpo e **sem executar** os notebooks históricos inteiros (`Run all`), pois podem conter células de DDL/DML fora do pacote.
- Identificar o caminho real do seu Git folder; os exemplos usam `<USUARIO>/<GIT_FOLDER>` como marcadores, nunca valores que devam ser executados literalmente.

### 6.2 Rodar testes unitários

Da pasta interna do projeto, em um terminal que disponha de PySpark:

```bash
PYTHONPATH=src python -m unittest discover -s tests -p 'test_*.py' -v
```

No PowerShell:

```powershell
$env:PYTHONPATH = 'src'
python -m unittest discover -s tests -p 'test_*.py' -v
```

**Interpretação:** espera-se que o loader descubra 121 testes, mas esse número por si só não garante sucesso. Confirmar `OK`, falhas e erros zero. A suíte em si usa mocks e não precisa de consultas a Delta; contudo, **a importação de `preflight_v3.py` requer PySpark disponível no ambiente**. Não marcar suíte como homologada em ambiente que não executou os testes.

### 6.3 Executar o Executor V3 padrão — somente leitura

```python
import sys
from pathlib import Path

# Substitua pelos diretórios reais do seu Workspace.
project_root = Path('/Workspace/Users/<USUARIO>/<GIT_FOLDER>/databricks-ingestao-incremental')
sys.path.insert(0, str(project_root / 'src'))

from medallion_lab.executor_v3 import executar_pipeline_v3
from medallion_lab.evidence_collector_v3 import EvidenceCollectorConfigV3

config = EvidenceCollectorConfigV3(dry_run=True, max_registros=1000)
relatorio = executar_pipeline_v3(
    spark_session=spark,
    id_carga='CARGA_LAB_RECOVERY_V3_001',
    config_collector=config,
)

print('STATUS:', relatorio['status_executor'])
print('DECISAO:', relatorio['decisao_final'])
print('EVIDENCIAS:', relatorio['evidencias_verificadas'])
print('ERROS:', relatorio['erros'])
print('ETAPAS:', relatorio['etapas'])

assert relatorio['modo'] == 'DRY_RUN'
assert relatorio['escritas_delta'] == 0
# A decisao pode ser BLOQUEADO ou AGUARDANDO_REVISAO para outra carga.
```

**Nota sobre cache:** se você substituiu arquivos numa sessão já iniciada, Python pode manter a versão antiga do módulo. Prefira reiniciar **apenas a sessão Python/notebook**; como alternativa, recarregue o `medallion_lab.executor_v3` com `importlib.reload` e reimporte os testes. Não executar comandos Git para corrigir cache.

### 6.4 Interpretação da decisão

| Status | O que significa | Conduta |
|---|---|---|
| `CONCLUIDO_SEM_ESCRITA` / `CONCLUIDO_SEM_REPROCESSAR` | Lote concluído, evidências preliminares consistentes; executor não reprocessa | Registrar evidência, não alterar carga |
| `AGUARDANDO_REVISAO` / `AGUARDANDO_RECUPERACAO_SUPERVISIONADA` | Estado parcial potencialmente admissível, exige inspeção humana | Abrir análise supervisionada; não executar recuperação |
| `BLOQUEADO` / `BLOQUEADO_*` | Preflight/collector inconsistentes, insuficientes ou configuração insegura | Investigar origem e dados sem escrita |
| `ERRO` / `BLOQUEADO_FALHA_EXECUTOR_V3` | Exceção capturada pelo executor | Conferir `erros`, módulos, permissões e schemas sem alterar tabelas |

## 7. Solução de problemas documentada

### 7.1 Erro de assinatura antiga do Executor V3 — ocorreu na etapa 40.23.66.1

**Sintoma:** `TypeError: executar_pipeline_v3() got an unexpected keyword argument 'config_collector'` nos 22 testes novos, mantendo 99 testes antigos aprovados. **Causa verificada:** `executor_v3.py` atualizado no disco, porém assinatura antiga na memória (`config_collector` ausente). **Resolução utilizada:** recarregar `evidence_collector_v3` e `executor_v3` com `importlib.reload`, depois recarregar os módulos de testes; regressão fechou 121/121. Alternativa: sessão Python limpa.

**Diagnóstico sem escrita:** `inspect.signature(executar_pipeline_v3)` e caminho de `modulo.__file__`; não substituir arquivos sem comparar com a versão no disco.

### 7.2 Identidade ambígua entre cargas

O coletor consulta Bronze por `id_venda` entre cargas disponíveis. Uma venda reutilizada fora da carga impede atribuição segura a Silver/Gold, que não transportam `id_carga` de ponta a ponta. **Resultado:** bloqueio conservador. **Não** remover registros da Gold nem alterar IDs para fazer o teste “passar”.

### 7.3 Contagens divergentes

Bronze `!=` controle, origem repetida, Silver/Gold sem par ou ocorrência extra bloqueiam a decisão. Revisar `etapas.preflight` e `etapas.evidence_collector`, fonte e tabelas, sem efetuar correção automática. Diferenciar erro de dados de divergência de esquema/permissão.

### 7.4 `dry_run=False`, `max_registros` inválido ou nome de tabela indevido

Bloqueios são esperados e intencionais. O coletor permite no máximo 1.000 registros por leitura, não processa lotes superiores dividindo-os automaticamente. Não elevar limites por conta própria nem contornar DRY_RUN.

### 7.5 Git paths e notebooks fora do escopo

O Git folder tem **raiz Git um nível acima** da pasta `pyproject.toml`; comandos `git diff` com caminhos relativos inconsistentes podem reportar falsamente zero linhas. Na homologação, o primeiro scanner ignorou o diff por esse motivo; o procedimento corrigido executou a inspeção com raiz Git real. Dois notebooks não rastreados permaneceram fora do commit. A publicação final conteve apenas quatro arquivos auditados.

## 8. Limitações explícitas, não conformidades e roadmap

| Limitação comprovada | Efeito | Trabalho futuro (não realizado) |
|---|---|---|
| Gold não contém `id_carga`/`id_ocorrencia` | Não comprova que cada linha Gold pertence transacionalmente à carga | Propagar identidade e definir vínculo de commit/versão |
| Hash de arquivo é verificado por metadados | Não prova correspondência aos bytes atuais do CSV | Recalcular digest dos bytes originais com controle de imutabilidade |
| Testes V3 unitários usam mocks | Não prova recuperação com falhas reais, concorrência ou escala | Construir fixtures Spark isoladas e testes de falhas |
| Apenas três linhas homologadas no Spark real | Não permite extrapolar throughput, latência ou custo | Avaliar desempenho com dados adequados e critérios definidos |
| Sem executor de reparo | Não há recuperação automática | Projetar procedimento supervisionado com rollback e aprovação própria |
| No commit de referência, README/manual são V2 | Material de apresentação não reflete a V3 | Revisar documentos e publicar em etapa autorizada |
| Não existe CI versionada no baseline | Testes rodados interativamente, sem pipeline automatizado | Planejar CI e secret scanning em mudança futura |

## 9. Checklist de homologação e publicação

- [x] Código Recovery V3 com Collector integrado publicado no commit de referência.
- [x] 121 testes unitários reportados `OK`, sem falhas, erros ou ignorados.
- [x] Teste de integração Spark real, read-only, reportado consistente em carga controlada.
- [x] Varredura estática simples de 949 linhas dos quatro arquivos auditados, sem alertas.
- [x] Dois notebooks temporários mantidos fora do commit.
- [x] Commit e push controlados publicados com SHA remoto verificado.
- [ ] Rascunhos documentais revisados e aprovados pelo responsável.
- [ ] Capturas reais com dados sensíveis ocultados selecionadas e legendadas.
- [ ] Publicação documental revisada em **commit separado, após autorização explícita** (marcar este item no registro da publicação, não assumir pela existência deste arquivo).

## 10. Evidências visuais recomendadas — nenhuma imagem inventada

O commit auditado não inclui screenshots reais. Antes de publicar um manual ilustrado, coletar **somente por meios autorizados** e revisar/redigir dados sensíveis dos registros/usuários. Sugestões de figuras a serem inseridas posteriormente (não incluídas neste rascunho):

1. Catálogo com as seis tabelas (nomes e schemas; sem registros sensíveis).
2. Consulta de controle da carga `CARGA_LAB_RECOVERY_V3_001` e contadores.
3. Bronze com três registros, `id_venda`, `linha_origem` e destino esperado.
4. Linhagem de três ocorrências, IDs determinísticos e ausência de duplicatas.
5. Execução unitária `Ran 121 tests ... OK` com data e ambiente.
6. Saída real do executor V3 com `CONCLUIDO_SEM_ESCRITA`, `evidencias_verificadas=True` e flags de limites `False`.
7. Página do commit `49eceb9` exibindo quatro arquivos alterados e exclusão dos notebooks.

### Modelo de legenda

> **Figura N — [nome da tela].** Etapa `40.23.xx`, ambiente Databricks Free Edition, carga `[id]`. Objetivo: [o que esta tela verifica]. Resultado observado: [campo e valor]. Limitação: [quando aplicável]. **Fonte:** captura original do notebook do autor, com informações pessoais/credenciais ocultadas.

## 11. Referências e rastreabilidade

- [Commit Recovery V3 + Evidence Collector](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4).
- [README V2 histórico no mesmo commit](https://github.com/isaias-cmyk/databricks-ingestao-incremental/blob/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental/README.md).
- [Manual V2 histórico](https://github.com/isaias-cmyk/databricks-ingestao-incremental/blob/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental/docs/manual_tecnico.md).
- [Relatório de testes V2 histórico](https://github.com/isaias-cmyk/databricks-ingestao-incremental/blob/49eceb979796123c56e6a978fe507ff4c473b6d4/databricks-ingestao-incremental/docs/test_results.txt).
- **Evidências de execução V3:** registros JSON das etapas `40.23.65.8`, `40.23.66.1C` e `40.23.66.2`, fornecidos pelo responsável no histórico de homologação; não se encontram todos publicados como artefatos brutos no GitHub.

---

**Conclusão:** a implementação publicada oferece inspeção conservadora e verificações preliminares do laboratório Medallion; não executa ações de recuperação, nem prova linhagem transacional completa. A documentação ainda depende de revisão e publicação específica.
