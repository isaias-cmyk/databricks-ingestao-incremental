# Manual tecnico — consolidacao Python do laboratorio Medallion

**Versao do pacote:** 0.1.0. **Fase:** consolidacao read-only, nao produtiva.

## 1. Objetivo e escopo

Consolidar funcoes desenvolvidas no notebook `Preflight` em arquivos Python reutilizaveis, mantendo as tabelas Delta existentes intactas. O pacote executa leitura e validacao; nao ingere novos arquivos, nao atualiza status e nao faz writes. Esta entrega nao e a homologacao completa do laboratorio nem do projeto Smart Factory 360.

## 2. Arquitetura do laboratorio observada

| Camada | Objeto | Identidade de carga disponivel? |
|---|---|---|
| Controle | `workspace.bronze.controle_ingestao_arquivos_lab` | `id_carga`, hash SHA-256 |
| Bronze | `workspace.bronze.vendas_incremental_lab` | `id_carga`, `linha_origem`, `arquivo_origem` |
| Silver | `workspace.silver.vendas_incremental_lab` | `id_venda`, `arquivo_origem` |
| Auditoria | `workspace.silver.auditoria_qualidade` | `id_venda`, `arquivo_origem` |
| Gold | `workspace.gold.fato_vendas_incremental_lab` | `id_venda` apenas |
| Linhagem | `workspace.bronze.linhagem_ocorrencias_lab` | `id_ocorrencia`, `id_carga`, `id_venda`, hash, linha |

A tabela de linhagem foi criada e preenchida **fora deste pacote**, no notebook do usuario; o resultado reportado do MERGE foi 3 inserted / 0 updated / 0 deleted. Em seguida, o usuario verificou 3 registros, 2 `SILVER_GOLD`, 1 `AUDITORIA`, sem identidade duplicada detectada.

## 3. Evidencias historicas reportadas

Carga `CARGA_LAB_20261120_001`, arquivo `vendas_incremental_001.csv`:

| Venda | Produto | Destino | Resultado informado |
|---|---|---|---|
| 9101 | P01 | Silver/Gold | reconciliado |
| 9102 | P03 | Silver/Gold | reconciliado |
| 9103 | P99 | Auditoria | produto sem cadastro |

Preflight V2: `CONCLUIDO`, Bronze 3, validos 2, rejeitados 1, decisao `BLOQUEAR_REPROCESSAMENTO`. Executor V2: `CONCLUIDO_SEM_ESCRITA`, zero divergencias, tempo informado de 3.472 s. Testes comparativos V1 x V2: 15/15 aprovados no notebook. O hash do arquivo foi lido da tabela de controle; **nao** foi recalculado dos bytes do CSV nesta sequencia.

## 4. Contratos dos modulos

### `config.py`

Dataclasses imutaveis `PreflightConfig`, `ReconcileConfig`, `LineageConfig`. Recebem nomes de tabelas e `dry_run=True`. Alterar o indicador para `False` provoca erro, nunca ativa escrita.

### `preflight.py`

`executar_preflight_v2(spark_session, id_carga, config)` consulta o controle (exatamente uma linha), conta linhas Bronze, linhas de origem distintas, contadores administrativos, hashes/identidade nao vazios, e identifica o estado atual. `CONCLUIDO` valido retorna `BLOQUEAR_REPROCESSAMENTO`; estados parciais retornam `EXIGIR_RECONCILIACAO`, sem permissionamento para continuar a ingestao.

### `reconcile.py`

`reconciliar_carga_v2(spark_session, id_carga, config)` consulta dados da Bronze filtrados pela carga, depois usa `id_venda` para buscar os destinos. Confere produto, quantidade, preco e total. Para produto desconhecido, exige um registro de auditoria com motivo exato `PRODUTO SEM CADASTRO`. Para produto cadastrado, exige uma ocorrencia Silver e uma Gold.

**Limites:** este algoritmo reutiliza a logica V2 do notebook. As consultas feitas por `id_venda` sao validas apenas na carga controlada sem colisao; ele nao serve como comprovacao geral de lineage. Tambem nao trata todas as regras de qualidade (datas invalidas, referencias corrigidas, snapshots inconsistentes).

### `decision_engine.py`

`avaliar_execucao_v2(preflight, reconciliacao)` e pura. Em caso de evidencia incompleta, estado inconsistente ou modo nao seguro, bloqueia. Carga concluida e reconciliada retorna `CONCLUIDO_NAO_REPROCESSAR`. Carga parcial coerente retorna `EXIGIR_RECUPERACAO_SUPERVISIONADA`, **nao** executa recuperacao.

### `lineage.py`

`gerar_id_ocorrencia(fonte, hash_arquivo, linha_origem)` usa SHA-256 de JSON compacto de `[fonte, hash_arquivo.lower(), linha_origem]`. O resultado precisa de fonte estavel, arquivo imutavel e numeracao de linha deterministica. `verificar_linhagem_persistida(spark, id_carga, config)` verifica vinculo do registro de linhagem com o controle e com a Bronze, sem modificar dados.

**Importante:** a tabela de linhagem auxiliar ainda nao liga uma ocorrencia a um commit Delta especifico da Gold. `ligacao_transacional_gold_comprovada=False` e intencional.

### `executor.py`

`executar_pipeline_v2(...)` orquestra Preflight -> Reconcile -> Decision. Em caso de excecao captura tipo e mensagem e retorna estado `ERRO`. O relatorio inclui timestamps UTC e duracao; resultados reais variam com processamento Serverless.

## 5. Reproducao no Databricks

1. Importe o pacote para Git folder ou Workspace, preservando `src/medallion_lab`.
2. Configure o Python path ate `src` com o **caminho real** do seu Workspace.
3. Inicie um notebook Python limpo, em compute com acesso ao catalogo `workspace`.
4. Execute a celula de exemplo do README. **Nao execute automaticamente o notebook antigo inteiro:** ele possui celulas DDL/DML historicas.
5. Confira `CONCLUIDO_SEM_ESCRITA` e `LINHAGEM_CONFERIDA` e registre a saida para o manual completo.
6. Rode os testes locais com Python `>=3.10`, sem Spark.

## 6. Governanca e limitacoes

Nao foi realizado, nesta entrega, nenhum acesso direto ao workspace remoto, instalacao, execucao de Job, DDL, DML, ou push Git. O pacote foi gerado no ambiente local de arquivos e testado apenas via testes Python locais. As consultas Spark devem ser verificadas por execucao do usuario em nova sessao Databricks.

O `MERGE` historico relatado pelo usuario inseriu tres linhas, mas uma operacao `MERGE WHEN NOT MATCHED` nao assegura unicidade forte entre execucoes concorrentes. Delta ACID por tabela nao torna automaticamente atomica uma sequencia de gravacoes em multiplas tabelas. Para producao, definir controle serializado e verificavel, tratamento de reenvio, captura de falhas, snapshot/coerencia das fontes e reconciliacao transacional.

## 7. Pendencias antes do encerramento do laboratorio

1. **Validar o pacote apos reinicio de sessao** usando caminho de importacao correto, sem variaveis do notebook antigo.
2. **Criar fixtures Spark** de teste de colisao entre cargas e dados malformados em ambiente isolado; revisar politica de validade.
3. **Especificar associacao completa ao destino**, com versao de negocio e estado de publicacao reconciliado.
4. **Desenhar executor produtivo**, com autorizacao separada para cada alteracao e plano de rollback/recuperacao.
5. **Avaliar Job no Databricks Free Edition**, limites de recursos, concorrencia e observabilidade; nao assumir viabilidade antes de testar.
6. **Escrever manual final ilustrado**, com prints de cada celula e parametros, evidencias reais, problemas e solucoes. Este arquivo e um manual parcial da consolidacao, nao substitui o manual final.

## 8. Diario de decisao da consolidacao

- Preservar V2 em modulo em vez de seguir expandindo o notebook em centenas de celulas.
- Injetar a sessao Spark por parametro.
- Usar biblioteca padrao `unittest` para testes locais independentes do Databricks.
- Manter `dry_run` obrigatorio e nenhum caminho de escrita no codigo.
- Permitir auditoria de linhagem persistida apenas em leitura; nao gerar retroativamente outra operacao de MERGE.
