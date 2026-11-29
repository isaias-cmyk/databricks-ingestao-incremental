# Guia de troubleshooting — Databricks Incremental Ingestion Lab / Recovery V3

**Origem documental:** etapa 40.23.68.4 · **Tipo:** guia de referência  
**Idioma:** português brasileiro · **Commit de referência (somente leitura):** [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4)  
**Escopo:** V2 histórica e V3 de inspeção, decisão conservadora e Recovery supervisionado em **DRY_RUN**.

> **Regra de segurança:** este documento **não** autoriza `INSERT`, `UPDATE`, `MERGE`, `DELETE`, DDL, Jobs, recuperação automática, alteração de arquivos do workspace ou comandos Git de publicação. As correções abaixo são de diagnóstico, configuração de sessão, imports e interpretação de evidências. O banco não deve ser alterado para “fazer o teste passar”.

## 1. Como ler os registros de problemas

- **OBSERVADO:** ocorreu na homologação e foi relatado com código/JSON pelo operador.
- **COBERTO POR TESTE:** comportamento exercitado pelos testes automatizados, mas não necessariamente provocado em uma tabela real.
- **RISCO / LIMITAÇÃO:** condição que a implementação não consegue provar ou tratar de forma produtiva. Não significa defeito observado em produção.
- **CORREÇÃO DOCUMENTAL:** ajuste na explicação, sem mudança de dados/código.

As evidências de execução estão no histórico das etapas `40.23.65.*`, `40.23.66.*` e `40.23.67.*` e **não foram reproduzidas novamente** durante a redação. O repositório publicado contém o código, mas não inclui os resultados completos de todas as execuções no notebook nem o dataset Delta necessário para recriar a carga em um workspace vazio.

## 2. Resumo executivo das ocorrências

| Caso | Categoria | Sintoma | Diagnóstico / medida segura | Estado |
|---|---|---|---|---|
| T01 | OBSERVADO | 22 erros `unexpected keyword argument 'config_collector'` na suíte de 121 testes | Módulo antigo em memória; recarregar dependências e suíte, ou iniciar sessão Python limpa | Resolvido na `40.23.66.1C` |
| T02 | OBSERVADO | Auditoria mostrou 0 linhas adicionadas apesar do arquivo modificado | `git diff` recebeu caminhos relativos à raiz, mas rodou em diretório interno; executar na raiz Git | Resolvido na `40.23.67.2A` |
| T03 | OBSERVADO | Auditoria detectou só um notebook não rastreado; havia dois | Parsing textual não tratou nomes com espaços/aspas; usar `git status --porcelain=v1 -z -uall` | Resolvido na `40.23.67.2A` |
| T04 | OBSERVADO | Auditoria preliminar classificou destinos V3 incorretamente | Script comparava `SILVER_GOLD`, enquanto a linhagem V3 registrava `GOLD`; separar contratos V2/V3 | Corrigido em `40.23.65.4A` |
| T05 | OBSERVADO | `docs/test_results.txt` registra 29 testes enquanto foram homologados 121 | Arquivo publicado é histórico V2; usar relatório V3 próprio, sem reescrever evidência antiga | Pendente de publicação documental |
| T06 | COBERTO POR TESTE | `dry_run=False`, configuração inválida ou `fn_collector` indevido | Bloqueio antes das leituras; não desabilitar guardas para testar | 121/121 testes passaram |
| T07 | COBERTO POR TESTE | Identidade repetida / hash / linha de origem não confiáveis | Coletor bloqueia evidências ambíguas ou adulteradas; investigar origem, sem recompor manualmente destinos | Exercitado em testes |
| T08 | LIMITAÇÃO | Gold sem `id_carga` / `id_ocorrencia` | Consistência observável não comprova origem transacional da linha Gold | Limitação declarada |
| T09 | LIMITAÇÃO | SHA-256 do controle presente, mas bytes CSV não relidos | `hash_bytes_csv_recalculado=False`; não afirmar validação criptográfica do arquivo de origem | Limitação declarada |
| T10 | CONFIGURAÇÃO | Import V3 falha ou ambiente sem PySpark | Executar imports diretos dos módulos e usar runtime compatível; `preflight_v3.py` importa `pyspark.sql.functions` | Procedimento de reprodução |

## 3. T01 — Cache Python: função antiga importada após atualizar o arquivo

**Evidência OBSERVADA:** a primeira regressão `40.23.66.1` executou 121 casos, com **99 aprovados, 22 erros e 0 falhas de asserção**. Todos os 22 novos testes falharam por assinatura antiga ou por ausência de campos novos. O trecho característico foi:

```text
TypeError: executar_pipeline_v3() got an unexpected keyword argument 'config_collector'
```

O diagnóstico `40.23.66.1A` comprovou:

- Arquivo efetivamente carregado: `src/medallion_lab/executor_v3.py` no Git folder esperado.
- Assinatura **em disco**: parâmetros `config_collector` e `fn_collector` presentes.
- Assinatura **em memória**: parâmetros ausentes.
- Diagnóstico: `MODULO_ANTIGO_EM_CACHE`.

### Procedimento seguro

1. Evite executar novamente o notebook inteiro: ele pode conter células históricas com gravações.
2. Em uma célula Python limpa, inspecione a assinatura importada:

```python
import inspect
import medallion_lab.executor_v3 as ex
print(ex.__file__)
print(inspect.signature(ex.executar_pipeline_v3))
```

3. Se a versão **do disco** já estiver correta, recarregue primeiro o coletor e depois o executor:

```python
import importlib
import medallion_lab.evidence_collector_v3 as collector_module
import medallion_lab.executor_v3 as executor_module

importlib.reload(collector_module)
importlib.reload(executor_module)
assert "config_collector" in inspect.signature(executor_module.executar_pipeline_v3).parameters
```

4. Recarregue também os **módulos de teste** já importados; referências criadas por `from ... import ...` podem permanecer antigas. Preferencialmente, reinicie somente a sessão Python e rode a suíte em um notebook de testes sem células de escrita.
5. Confirme o retorno `REGRESSAO_121_TESTES_APROVADA`, `121`, erros `0`, falhas `0`, ignorados `0`.

**Comprovação OBSERVADA:** `40.23.66.1B` confirmou a assinatura atualizada; `40.23.66.1C` aprovou **121/121**.

## 4. T02/T03 — Caminhos e nomes Git produziram uma falsa auditoria limpa

**Evidência OBSERVADA:** `40.23.67.2` apresentou `total_linhas_adicionadas_no_diff=0` e detectou apenas um notebook, apesar de a auditoria anterior mostrar modificação de `executor_v3.py` e **dois** notebooks não rastreados.

A raiz Git real era:

```text
<git-folder>/databricks-ingestao-incremental/     # raiz Git
  databricks-ingestao-incremental/                 # pasta interna do projeto
    src/medallion_lab/executor_v3.py
    tests/...
```

O Git recebe caminhos **relativos ao diretório em que o comando opera**. Um caminho com prefixo `databricks-ingestao-incremental/` passado após `git -C <pasta-interna>` não corresponde ao mesmo arquivo que após `git -C <raiz-git>`.

### Leitura correta (não modifica o repositório)

```bash
# Executar na RAIZ GIT, não na pasta interna do projeto.
git rev-parse --show-toplevel
git diff HEAD -- databricks-ingestao-incremental/src/medallion_lab/executor_v3.py
git -c core.quotePath=false status --porcelain=v1 -z -uall
```

`-z` é essencial para tratar nomes com espaços e evitar interpretar aspas como parte do arquivo. A saída com NUL deve ser lida por script/terminal capaz de tratar bytes — não separando ingenuamente em linhas.

**Comprovação OBSERVADA:** na `40.23.67.2A`, o diff correto apontou **129 linhas adicionadas e 19 removidas**; os dois notebooks foram reconhecidos e preservados.

## 5. T04 — `SILVER_GOLD` histórico não é igual a `GOLD` na V3

**Evidência OBSERVADA:** um verificador preliminar de `40.23.65.4` esperava o destino textual `SILVER_GOLD`; a linhagem da carga V3 utilizava `GOLD` (vendas `9301`, `9302`) e `AUDITORIA` (venda `9303`). Isso gerou classificação indevida de destinos no script de verificação, **não uma comprovação de falha dos registros Gold**.

O contrato do coletor V3 publicado trabalha com `destino_previsto` igual a `GOLD` ou `AUDITORIA` e exige `status_linhagem` coerente (`VALIDADO` ou `REJEITADO`).

**Correção adotada:** alinhar o verificador ao vocabulário real da carga V3; manter no manual V2 o valor histórico como dado da fase anterior. A revisão `40.23.65.4A` relatou três destinos preliminarmente consistentes, sem erro.

**Evitar:** mudar registros Delta de linhagem, substituir os valores históricos em massa ou ensinar que os dois rótulos são intercambiáveis sem versão de contrato.

## 6. T05 — Evidência antiga de 29 testes não contradiz a regressão de 121

A árvore publicada em `49eceb9` contém `docs/test_results.txt` com **29 testes**. Ele foi criado na fase V2, enquanto os 121 testes atuais incluem mais seis módulos V3.

| Suíte | Testes homologados |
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

**Correção documental proposta:** preservar `docs/test_results.txt` como histórico, adicionar `docs/validation_report.md` com as etapas `40.23.66.1C` e `40.23.66.2`, e referenciar no README. Não escrever `121 tests passed in CI`: os registros são de suíte executada no Databricks, **não** de um pipeline CI.

## 7. T06/T07 — Bloqueios intencionais e testes negativos

**COBERTO POR TESTE, não necessariamente ocorrido em Spark real.** A ausência de processamento é comportamento de segurança, não motivo para forçar o código a prosseguir. Essa garantia se refere ao caminho padrão do pacote: callbacks injetados por terceiros não são sandboxed e devem cumprir explicitamente o contrato de somente leitura.

| Sintoma / decisão | Motivo provável | Ação segura |
|---|---|---|
| `BLOQUEADO_MODO_NAO_SEGURO` | `config_preflight.dry_run` ou `config_collector.dry_run` diferente de `True` | Manter `dry_run=True`; revisar configuração, sem criar caminho de escrita |
| `BLOQUEADO_IDENTIDADE_INVALIDA` | `id_carga` divergente, identidade do controle não confiável | Conferir `id_carga` e metadados existentes |
| `BLOQUEADO_CONTADORES_INVALIDOS` | Contador ausente, string, booleano ou negativo | Corrigir causa na origem do controle em fluxo autorizado separado; não fazer UPDATE para passar na validação |
| `BLOQUEADO_CONTADORES_INCONSISTENTES` | Quantidade de linhas e totais incompatíveis | Conferir leitura do controle e Bronze, sem reprocessar |
| `BLOQUEADO_EVIDENCIAS_INVALIDAS` | Resposta do coletor inválida, `dry_run` falso, escrita reportada ou forma do JSON errada | Investigar dependência/contrato do coletor |
| `BLOQUEADO_EVIDENCIAS_DIVERGENTES` | Coletor reportou bloqueio, erros, ocorrência incompleta ou problemas | Comparar relatórios, investigar divergência |
| `BLOQUEADO_CONTAGENS_EVIDENCIAS` | Bronze/linhagem/Silver/Gold/auditoria ou distribuição de destinos não corresponde ao controle | Examinar camada e chave de negócio da carga |
| `BLOQUEADO_IDENTIDADE_EVIDENCIAS` | IDs de ocorrência vazios ou repetidos | Verificar geração de identidade determinística e fonte |
| `BLOQUEADO_CONTRATO_EVIDENCIAS` | Resposta afirma comprovação transacional/bytes que o contrato atual não sustenta | Preservar flags `False`; revisar origem da afirmação |
| `BLOQUEADO_FALHA_EXECUTOR_V3` | Exceção do Preflight ou do Collector | Inspecionar `erros[].tipo` e `erros[].mensagem`; não habilitar escrita |

O coletor também pode registrar erros específicos, como `CONTROLE_AUSENTE_DUPLICADO_OU_DIVERGENTE`, `HASH_CONTROLE_INVALIDO`, `BRONZE_AUSENTE_OU_DIVERGENTE`, `ID_VENDA_NAO_CANONICO`, `OCORRENCIA_DUPLICADA_BRONZE`, `COLISAO_OU_AMBIGUIDADE_ENTRE_CARGAS`, `CONTAGEM_LINHAGEM_DIVERGENTE`, `LINHAGEM_METADADOS_DIVERGENTES`, `LIMITE_EXCEDIDO`, `LIMITE_INVALIDO` e `ESCRITA_NAO_AUTORIZADA`.

**Semântica:** o coletor é conservador e limitado a `max_registros` entre 1 e 1000. O resultado `EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES` não é uma certificação de idempotência de todos os lotes nem prova de atomicidade entre tabelas Delta.

## 8. T08/T09 — O que uma execução com sucesso NÃO comprova

**RISCOS/LIMITAÇÕES registrados no código e no JSON real `40.23.66.2`:**

- **Proveniência Gold:** a tabela `workspace.gold.fato_vendas_incremental_lab` não tem `id_carga`, `id_ocorrencia` ou `arquivo_origem`. A igualdade de `id_venda`, produto, quantidade, preço e total não comprova vínculo com uma transação Delta específica. Por isso `ligacao_transacional_gold_comprovada = false`.
- **Integridade do arquivo CSV:** o hash SHA-256 do controle é validado quanto à presença/formato e relacionado à linhagem, mas a implementação não lê novamente o CSV para recalcular o hash dos bytes. Por isso `hash_bytes_csv_recalculado = false`.
- **Sem mutações:** `escritas_delta = 0` é resultado do contrato e da execução auditada do executor, não evidência de que as tabelas nunca foram gravadas em fases históricas.
- **Sem recuperação produtiva:** `AGUARDANDO_RECUPERACAO_SUPERVISIONADA` representa uma decisão para análise humana; o executor não chama rotina de reparação.

Não “corrigir” essas flags no relatório. Para superar as limitações, seria necessário projeto de arquitetura e autorização de implementação em outra etapa.

## 9. T10 — Ambiente, versão Python e imports

- A **pasta Git externa** não é a mesma pasta interna que contém `pyproject.toml` e `src/`.
- O `__init__.py` publicado exporta API V2; os imports V3 devem ser feitos **pelos submódulos**:

```python
from medallion_lab.executor_v3 import executar_pipeline_v3
from medallion_lab.evidence_collector_v3 import EvidenceCollectorConfigV3
```

- O `pyproject.toml` declara Python `>=3.10` e **não declara PySpark** como dependência. O módulo `preflight_v3.py` importa `pyspark.sql.functions` no topo; portanto, rodar a suíte completa em Python local **sem PySpark** pode falhar durante o import, mesmo que as funções de leitura sejam simuladas nos testes. Usar Databricks ou ambiente de testes compatível.
- Uma falha de Spark/capacidade deve ser tratada separadamente de bloqueio lógico do Recovery. Não reinterpretar erros da plataforma como evidência de corrupção do dataset.
- Os dados e as seis tabelas Delta da carga V3 não estão empacotados no repositório. Clonar o Git não reproduz automaticamente os números 3/2/2/1/3.

## 10. Git: integridade do stage, dos notebooks e do remoto

**OBSERVADO:** a etapa `40.23.67.4` criou um commit local com quatro arquivos: `executor_v3.py`, `evidence_collector_v3.py`, `test_evidence_collector_v3.py`, `test_executor_collector_v3.py`. A auditoria de hashes do disco e do stage passou; os dois notebooks não rastreados ficaram fora do commit. A etapa `40.23.67.5` publicou o commit normalmente e informou remoto atualizado. O commit também foi verificado no GitHub conectado.

```text
commit 49eceb979796123c56e6a978fe507ff4c473b6d4
parent 6d54ffb0b49c6d252c96fd266e7ca92066e48834
branch main
4 arquivos em escopo
push sem --force
```

**Prática de diagnóstico read-only:** `git status --porcelain -z`, `git diff --check`, `git diff --cached --name-only`, `git rev-parse HEAD`, `git ls-remote origin refs/heads/main`. Nunca usar `git add -A` como atalho neste laboratório: notebooks locais podem estar não rastreados. Qualquer novo stage, commit ou push demanda autorização própria.

## 11. Checklist para investigar um problema novo

1. Registrar `id_carga`, etapa e versão do módulo importado sem incluir credenciais.
2. Distinguir **erro de importação**, **erro Spark**, **bloqueio de contrato** e **diferença nos dados**.
3. Confirmar se a execução era DRY_RUN e somente leitura; não rodar notebooks históricos inteiros.
4. Inspecionar `status_executor`, `decisao_final`, `etapas.preflight`, `etapas.evidence_collector`, `erros`.
5. Se import/cache: comparar assinatura em memória e arquivo em disco. Se dados: conferir identidade e contagens por camada.
6. Registrar evidência sem dados pessoais, tokens nem endereços de workspace em capturas públicas.
7. Rodar novamente apenas testes de leitura quando apropriado; **nunca** alterar tabelas para satisfazer o teste.
8. Registrar o resultado na documentação com rótulo **OBSERVADO**, **COBERTO POR TESTE** ou **LIMITAÇÃO**.

## 12. Referências e anexos

- [Commit consolidado do código V3](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4)
- `src/medallion_lab/executor_v3.py`, `src/medallion_lab/evidence_collector_v3.py`, `src/medallion_lab/preflight_v3.py`, `src/medallion_lab/recovery_planner_v3.py`, `src/medallion_lab/lineage.py`.
- `docs/manual_tecnico.md`: manual V2 no commit-base de código e manual V3 atualizado no pacote documental.
- `docs/validation_report.md` e `README.md`: relatório de homologação V3 e apresentação técnica.
- `docs/screenshot_capture_plan.md`: manifesto de imagens reais, ainda pendentes de seleção e validação.

**Escopo de manutenção:** este guia registra o histórico do laboratório. Revisões posteriores, novas capturas ou mudanças no Git/Databricks exigem aprovação separada; nenhum procedimento aqui autoriza escrita.
