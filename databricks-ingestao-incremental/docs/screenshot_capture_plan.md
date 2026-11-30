# Plano de capturas de tela e evidências visuais — Recovery V3

**Etapa de origem:** 40.23.68.4 · **Status das imagens:** pendentes de seleção e validação; **não é pacote de prints prontos**  
**Idioma:** português brasileiro · **Baseline:** [`49eceb979796123c56e6a978fe507ff4c473b6d4`](https://github.com/isaias-cmyk/databricks-ingestao-incremental/commit/49eceb979796123c56e6a978fe507ff4c473b6d4)  
**Objetivo:** oferecer uma prova visual reprodutível do laboratório de inspeção read-only, sem atribuir a ele capacidades produtivas.

> **Situação das evidências:** existem JSONs de homologação fornecidos pelo operador e imagens históricas do Databricks de etapas anteriores, mas **nenhuma das capturas abaixo foi certificada nesta etapa como correspondendo exatamente à carga `CARGA_LAB_RECOVERY_V3_001`**. Nenhuma nova captura foi produzida ou adicionada ao GitHub. Não utilizar imagem de outro projeto, de outra carga, do Microsoft Fabric ou de uma etapa V2 como se fosse resultado V3.

## 1. O que o manual precisa demonstrar

A apresentação deve responder visualmente:

1. **Onde está o código?** Estrutura do Git folder e identificação de versão.
2. **Quais dados são verificados?** Controle, Bronze, Silver, Gold, Auditoria e Linhagem.
3. **Como a identidade é reconstruída?** Combinação de fonte + hash registrado + linha de origem.
4. **O que o Preflight decide?** Status e contadores com proteção contra reprocessamento.
5. **O que o coletor encontra?** Contagens coerentes e três ocorrências completas.
6. **Qual a conclusão do Executor?** `CONCLUIDO_SEM_ESCRITA`, evidências verificadas, zero erros.
7. **Como foi testado?** 121 testes, nenhum erro/falha/skip, além de validação Spark real.
8. **Quais limites permanecem?** Gold sem metadados de carga e CSV não revalidado por bytes.
9. **O que foi versionado?** Um commit GitHub com quatro arquivos, sem notebooks.

## 2. Política de autenticidade, privacidade e escopo

- Capturar **a tela real do Databricks/GitHub** com identificação da etapa e resultado visível. Capturas fabricadas ou reconstituições com números manualmente digitados não são provas.
- Manter **uma cópia bruta privada** de cada imagem selecionada; produzir somente uma cópia revisada para o repositório, se autorizada depois.
- **Ocultar** endereços de e-mail pessoais, nomes de usuário, tokens, URL de workspace com dados privados, IDs de conta, caminhos de usuários e informações de clientes. Não apagar os campos técnicos necessários à compreensão.
- Não incluir imagens de dados de produção. O lote `CARGA_LAB_RECOVERY_V3_001` é um conjunto controlado; ainda assim, revisar os valores antes da publicação.
- Evitar telas inteiras ilegíveis: priorizar área de código, nome da operação e resultado; títulos, legenda e recorte devem permanecer fiéis à execução.
- **Nunca executar “Run all” em notebooks históricos** que possam incluir células `MERGE`, DDL ou gravações. Quando uma evidência não estiver disponível, marcá-la `PENDENTE`, sem tentar recriá-la com operações de escrita.
- Esta etapa **não autoriza** alterações no Databricks, nas tabelas Delta ou no GitHub. Reexecuções de leitura abaixo são apenas propostas para uma fase posterior, caso necessárias e aprovadas pelo operador.

## 3. Inventário de imagens propostas

**Situação inicial de todas as imagens: `PENDENTE DE SELEÇÃO/VALIDAÇÃO`**. O JSON da homologação é evidência textual, mas não equivale à existência da imagem.

| ID | Prioridade | Nome de arquivo proposto | Tela a demonstrar | Critério de aceitação |
|---|---|---|---|---|
| S01 | Essencial | `01_git_folder_structure.png` | Projeto no Git folder com `src/medallion_lab`, `tests` e `docs` | Módulos V3 e caminho interno visíveis, sem e-mail pessoal |
| S02 | Essencial | `02_lab_tables.png` | Catálogo com seis tabelas consultadas pelo laboratório | Identificar controle, Bronze, Silver, Gold, Auditoria e Linhagem; pode ser montagem editorial de duas capturas reais rotuladas |
| S03 | Essencial | `03_preflight_v3.png` | JSON da etapa `40.23.66.2`, segmento Preflight | `CONCLUIDO`, `BLOQUEAR_REPROCESSAMENTO`, Bronze=3, válidos=2, rejeitados=1 |
| S04 | Essencial | `04_collector_v3.png` | JSON do Evidence Collector V3 | `EVIDENCIAS_PRELIMINARMENTE_CONSISTENTES`, contagens 3/3/2/2/1, `erros=[]` |
| S05 | Essencial | `05_occurrences.png` | Três ocorrências da carga V3 | Vendas 9301/9302 `GOLD`, 9303 `AUDITORIA`; todas `OCORRENCIA_COMPLETA` |
| S06 | Essencial | `06_executor_integrated.png` | Saída completa do Executor V3 | `CONCLUIDO_SEM_ESCRITA`, `CONCLUIDO_SEM_REPROCESSAR`, `evidencias_verificadas=true`, sem erro |
| S07 | Essencial | `07_regression_121.png` | Rodapé de execução do `unittest` | `Ran 121 tests`, `OK`, falhas=0, erros=0, ignorados=0; não confundir com 29 testes históricos |
| S08 | Essencial | `08_github_commit.png` | Commit `49eceb9` no GitHub | Quatro arquivos; branch `main`; SHA conferível; nenhum notebook no diff |
| S09 | Recomendado | `09_gold_schema_limitation.png` | Schema da Gold | Ausência observável de `id_carga`, `id_ocorrencia` e `arquivo_origem` |
| S10 | Recomendado | `10_python_module_cache.png` | Comparativo de assinatura em disco vs memória | `config_collector` ausente na memória antes do reload e presente depois, da etapa `40.23.66.1A/1B` |
| S11 | Recomendado | `11_git_audit.png` | Relatório de auditoria de quatro arquivos | Diff 129/19, SHA de arquivos validado, dois notebooks fora do commit |
| S12 | Recomendado | `12_safety_contract.png` | JSON de flags de segurança | `ligacao_transacional_gold_comprovada=false`, `hash_bytes_csv_recalculado=false`, `escritas_delta=0` |

### Ordem editorial para um leitor externo

- **README inglês:** S01, diagrama Mermaid de arquitetura (diagrama conceitual, **não** captura de execução), S06, S07, S08. Evitar excessos.
- **Manual técnico português:** S01 → S02 → S03 → S04 → S05 → S06 → S07 → S09 → S10 → S11 → S12; cada imagem precisa de explicação antes/depois.
- **Relatório de homologação inglês:** S03, S04, S06, S07 e S08, com fonte/etapa explícita.
- **Guia de troubleshooting:** S10 e S11 são opcionais; texto e saídas JSON curtas podem ser mais legíveis.

## 4. Procedimento seguro para identificar capturas já existentes

1. Revisar as imagens previamente armazenadas **sem copiá-las diretamente** para o GitHub.
2. Para cada candidata, verificar se o conteúdo realmente mostra a carga `CARGA_LAB_RECOVERY_V3_001`, qual etapa (`40.23.65`/`66`/`67`) e se o valor está completo e legível.
3. Registrar a correspondência no manifesto abaixo como `VALIDADA`, `INCOMPLETA` ou `NAO_CORRESPONDE`.
4. Se a imagem é da fase V2, rotular explicitamente “V2 / Historical evidence”; nunca usá-la para sustentar as 121 verificações V3.
5. Somente com autorização posterior, preparar versões saneadas para eventual inclusão no repositório. Nenhuma imagem foi modificada nesta etapa.

### Manifesto por captura

| ID | Fonte original (arquivo/célula/URL) | Etapa e data da captura | Resultado visível conferido | Revisão de dados pessoais | Status |
|---|---|---|---|---|---|
| S01 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S02 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S03 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S04 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S05 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S06 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S07 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S08 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S09 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S10 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S11 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |
| S12 | PENDENTE | PENDENTE | PENDENTE | PENDENTE | PENDENTE |

## 5. Coleta futura de novas evidências (apenas leitura, não executar automaticamente)

Para resultados que não tenham imagem validada, seguir esta ordem, **somente quando autorizado pelo operador**:

1. Usar notebook Python separado e limpo, em compute que já esteja disponível; não criar ou modificar Jobs.
2. Configurar `sys.path` para a **pasta interna** que contém `src`; não fixar caminho com e-mail no material público.
3. Confirmar import real dos módulos V3 e o uso de `dry_run=True`.
4. Consultar **somente** a carga controlada `CARGA_LAB_RECOVERY_V3_001`; não fotografar dados pessoais.
5. Para a tela S06, chamar `executar_pipeline_v3(spark, id_carga, config_collector=EvidenceCollectorConfigV3(dry_run=True, max_registros=1000))`; a rotina inspeciona seis tabelas, não escreve.
6. Capturar o JSON com dados relevantes: `modo`, `status_executor`, `decisao_final`, `etapas`, `erros`, `evidencias_verificadas`, flags de procedência. Não reclassificar bloqueios como aprovação.
7. Para a tela S07, rodar exclusivamente os testes `unittest` dos nove arquivos; o ambiente precisa de PySpark disponível para importar `preflight_v3.py`, embora os testes não consultem Delta.
8. Para a tela S08, abrir diretamente a página do commit GitHub, sem executar novo push.
9. Se o ambiente ou os dados tiverem mudado, **não reutilizar números antigos como novos**: datar a execução e comparar o resultado ao relatório histórico.

### Registro mínimo recomendado para cada evidência nova

```text
ID: S06
Projeto: Databricks Incremental Ingestion Lab / Recovery V3
Commit de código: 49eceb979796123c56e6a978fe507ff4c473b6d4
Carga: CARGA_LAB_RECOVERY_V3_001
Ambiente: Databricks Free Edition, runtime registrado pelo operador
Comando executado: executar_pipeline_v3(...)
Modo: DRY_RUN
Resultado: registrar exatamente a saída observada
Data/hora: preencher no momento da coleta
Captura bruta: arquivo privado
Captura saneada: arquivo destinado à revisão documental
Responsável pela verificação: preencher
```

## 6. Legendas bilíngues modelo (preencher com imagem autenticada)

**S03, PT:** “Preflight V3: o controle da carga foi classificado como concluído, com três linhas Bronze, duas válidas e uma rejeitada; a decisão impediu o reprocessamento.”  
**S03, EN:** “V3 preflight: the completed batch had three Bronze rows, two valid and one rejected; reprocessing was disallowed.”

**S06, PT:** “Executor V3 em DRY_RUN: o Preflight e o Evidence Collector validaram preliminarmente a carga e produziram `CONCLUIDO_SEM_ESCRITA`, sem recuperação automática.”  
**S06, EN:** “Read-only V3 executor: preflight and evidence collection supported a no-reprocessing decision; no automatic recovery was performed.”

**S07, PT:** “Regressão Python: 121 testes executados com sucesso no ambiente Databricks, sem falhas, erros ou testes ignorados.”  
**S07, EN:** “Python regression: 121 tests passed in the Databricks runtime, with zero failures, errors or skips.”

**S09, PT:** “Limitação de procedência: o schema Gold não expõe `id_carga` nem `id_ocorrencia`; reconciliação de campos não equivale a vínculo transacional.”  
**S09, EN:** “Provenance boundary: the Gold table lacks `id_carga` and `id_ocorrencia`, so field reconciliation is not transaction-level attribution.”

## 7. Como inserir as imagens no Markdown no futuro

**Não criar links ativos enquanto a imagem não existir.** Após seleção, verificação de privacidade e autorização posterior de escrita, usar caminhos relativos como os exemplos abaixo:

```markdown
`![Executor V3 DRY_RUN result](assets/screenshots/06_executor_integrated.png)` *(modelo de referência; imagem ainda não publicada)*

*Figure: V3 executor, step 40.23.66.2, controlled load CARGA_LAB_RECOVERY_V3_001.*
```

Proposta de diretório futuro: `docs/assets/screenshots/`; os arquivos **não** foram criados, alterados nem publicados agora.

## 8. Critérios de aceite antes de publicar screenshots

- [ ] Cada imagem corresponde à versão e à carga declaradas.
- [ ] É legível e não esconde informação que alteraria a interpretação do resultado.
- [ ] Não contém credenciais, e-mails, dados pessoais ou links privados.
- [ ] A legenda informa etapa, versão, carga e limitação relevante.
- [ ] A cópia bruta foi preservada fora do repositório.
- [ ] Capturas históricas V2 não foram rotuladas como V3.
- [ ] Nenhuma captura representa testes unitários como execução de dados Spark reais.
- [ ] A publicação foi autorizada separadamente, com revisão do escopo Git.

## 9. Relação com outros documentos

- `README.md` (EN): apresentação do projeto e links de navegação.
- `docs/validation_report.md` (EN): evidências textuais e referências de homologação.
- `docs/manual_tecnico.md` (PT): passo a passo técnico, sem imagens autenticadas até a sua seleção.
- `docs/architecture.md` (EN): diagramas conceituais, não capturas de execução.
- `docs/troubleshooting.md` (PT): problemas observados e restrições.

**Escopo deste plano:** manifesto das evidências visuais, sem capturas fabricadas. A inclusão de imagens autênticas exige seleção, revisão de privacidade e autorização de publicação separadas.
