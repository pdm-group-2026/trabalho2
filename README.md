# Trabalho Final: pipeline integrado e orquestrado (volatilidade do Bitcoin)

Previsão de **alta volatilidade do BTC nas próximas 4 horas** (variação de 0,5% ou mais), de ponta a ponta:

- **Trabalho 1 (batch):** camadas Medallion no BigQuery sobre os trades da Binance e treino do modelo.
- **Trabalho 2 (streaming e serving):** simulador → Pub/Sub → Dataflow, modelo no Vertex AI e API REST no Cloud Run.
- **Trabalho Final:** o Dataflow chama a API **durante o processamento de cada hora**, anexa a previsão ao
  evento e grava no BigQuery, onde ela entra nas camadas Silver e Gold. O **Airflow** orquestra a ingestão
  de dados novos, o gerador de eventos, o reprocessamento batch, as checagens de saúde e o liga/desliga
  do que cobra por hora.

Projeto GCP: `pdm-trabalho-508212` · Dataset BigQuery: `btc` (US) · Região dos serviços: `us-central1`

## Arquitetura

```mermaid
flowchart LR
  BIN(["Binance<br/>dados públicos"])

  subgraph T1["Batch · Medallion (Trabalho 1)"]
    TB[("btc_trades_bronze")] --> TS[("btc_trades_silver<br/>velas de 1 h")] --> TG[("btc_trades_gold<br/>13 features + alvo")]
  end

  subgraph T2["Streaming enriquecido (Trabalho 2 + Final)"]
    K1[("btc_klines_1m<br/>velas de 1 min")] --> SIM["Simulador<br/>Cloud Run Job"] --> PS["Pub/Sub<br/>btc-klines"] --> DF["Dataflow<br/>velas-btc"]
    DF --> SB[("btc_stream_bronze")]
    DF --> SS[("btc_stream_silver")]
    DF --> SP[("btc_stream_previsoes<br/>evento + previsão")]
  end

  subgraph SERV["Serving"]
    API["API REST<br/>Cloud Run"] --> VX["Vertex AI<br/>Random Forest"]
  end

  subgraph GOLD["Gold das previsões"]
    GP[("btc_gold_previsoes<br/>previsão x real")] --> GD[("btc_gold_desempenho_diario")]
  end

  BIN -->|"trades"| TB
  BIN -->|"velas de 1 min · GCS"| K1
  TB --> K1
  TG -->|"treino"| VX
  DF <-->|"POST /prever/features<br/>1 chamada por hora fechada"| API
  SP --> GP
  TG --> GP

  AF{{"Airflow 3.1<br/>6 DAGs"}}
  AF -.->|"ingestão diária"| K1
  AF -.->|"dispara"| SIM
  AF -.->|"lança e cancela"| DF
  AF -.->|"publica e despublica"| VX
  AF -.->|"saúde"| API
  AF -.->|"reprocessa"| GP
```

### Streaming enriquecido (Dataflow → API → BigQuery)

O job `velas-btc` tem três saídas: a Bronze (cada vela de 1 minuto, crua), a Silver (vela de 1 hora fechada)
e, no Trabalho Final, o **evento enriquecido**:

1. Cada vela de 1 hora fechada entra num **estado** do Beam que guarda as últimas 48 horas.
2. Com 25 horas seguidas no estado, o Dataflow calcula as **13 features** com as mesmas regras da
   `btc_trades_gold` (testado contra o SQL e conferido em produção por `sql/final/08_check_features.sql`).
3. Faz **uma requisição HTTP por hora fechada**, `POST /prever/features`, para a API privada no Cloud Run,
   com token de identidade da conta do Dataflow.
4. Anexa a resposta (classe prevista e significado) ao evento e grava em `btc_stream_previsoes`, junto com
   as features, a latência, o número de tentativas e o `status`.

| `status` | Quando |
|---|---|
| `ok` | API respondeu; a previsão está no evento |
| `erro_api` | API falhou depois das tentativas (o erro fica na coluna `erro`) |
| `sem_historico` | ainda não há 25 horas seguidas no estado (começo do replay) |
| `hora_incompleta` | a hora fechou por tempo, sem os 60 minutos |
| `features_invalidas` | alguma feature nula ou infinita (divisão por zero) |

**Tratamento de erros e eficiência:** timeout de 20 s; até 3 tentativas com espera crescente (1 s, 2 s) só
para erros transitórios (5xx, timeout, rede); erro do cliente (400, 404, 422) não é repetido; 401 ou 403
renovam o token; sessão HTTP reaproveitada no worker; token guardado por 45 minutos. Nenhum evento some:
o que não vira previsão é gravado com o motivo. Contadores e a distribuição de latência aparecem como
métricas do job no console do Dataflow; linhas recusadas pelo BigQuery são registradas no log e contadas.

### Integração com Silver e Gold

| Tabela | Camada | Conteúdo |
|---|---|---|
| `btc_stream_previsoes` | Silver | um evento por hora fechada: vela, 13 features, previsão, status, latência |
| `btc_gold_previsoes` | Gold | uma linha por hora prevista, com o resultado real (da `btc_trades_gold` do Trabalho 1; para dias depois dela, calculado das velas de 1 minuto) e se o modelo acertou |
| `btc_gold_desempenho_diario` | Gold | por dia: horas previstas, alertas, acurácia, precisão, recall e latência da API |
| `ops_saude` | Operação | cada checagem do Airflow, com resultado e detalhe |

### Orquestração (Airflow)

Airflow 3.1 com Docker Compose numa VM (`airflow-btc`), como na aula: a interface só é acessível por túnel
IAP e as DAGs chegam por um bucket, sincronizado a cada 30 s. As DAGs chamam o GCP com a conta de serviço
`airflow-btc`, que tem só os papéis necessários.

| DAG | Quando | O que faz |
|---|---|---|
| `btc_ingestao_binance` | diária, 03:20 UTC | baixa da Binance as velas de 1 minuto dos dias que faltam, confere o checksum, valida, grava no GCS e troca os dias na `btc_klines_1m` numa transação |
| `btc_ligar_ambiente` | manual, antes da demo | publica o modelo no endpoint, lança o Dataflow (Cloud Run Job `lancador-dataflow`) e reproduz as 25 horas de aquecimento |
| `btc_demo_ponta_a_ponta` | manual, na demo | checa API, endpoint e Dataflow; dispara o simulador; espera as previsões; reconstrói a Gold; checa a qualidade |
| `btc_reprocessamento_batch` | diária, 06:00 UTC | confere features stream x batch, reconstrói as Gold e checa a qualidade |
| `btc_monitoramento` | a cada 30 min | saúde da API (`/health`), últimas execuções dos Cloud Run Jobs, Dataflow e endpoint ligados juntos, taxa de erro da API; grava em `ops_saude` e alerta no Cloud Logging |
| `btc_desligar_ambiente` | manual, depois da demo | cancela o Dataflow e tira o modelo do endpoint (pede confirmação) |

## Estrutura

| Pasta | Conteúdo |
|---|---|
| `sql/medallion/` | Trabalho 1: tabela externa, Bronze, Silver e Gold dos trades |
| `sql/modelo_bqml/` | Trabalho 1: treino, avaliação e previsão no BigQuery ML |
| `sql/streaming/` | Trabalho 2: fita de velas de 1 minuto, tabelas e view do stream, conferências |
| `sql/final/` | Trabalho Final: tabela de previsões, Gold das previsões, ingestão, regras de qualidade e consultas da demo |
| `pubsub/` | Schema Avro, tópico e assinaturas |
| `simulador/` | Gerador de eventos (Cloud Run Job) |
| `dataflow/` | Pipeline Apache Beam com a chamada à API, testes, lançador (Cloud Run Job) e scripts |
| `vertex/` | Registro, deploy, teste e desligamento do endpoint |
| `notebooks/` | Treino do Random Forest em scikit-learn para o Vertex AI |
| `api/` | API REST (FastAPI) no Cloud Run: código, Dockerfile, deploy e teste |
| `orquestracao/gcloud/` | Instalação do Airflow na VM, sincronização das DAGs, acesso e remoção |
| `orquestracao/airflow/` | DAGs, módulo `comum/` (acesso ao GCP e à Binance), imagem e testes |

## Como executar (no Cloud Shell, a partir da raiz)

Pré-requisito: a parte do Trabalho 2 publicada (Pub/Sub, simulador, API e modelo no Vertex AI), como em
[Do zero](#do-zero-trabalhos-1-e-2).

```bash
source ~/venv/bin/activate                      # venv com dataflow/requirements.txt

# 1. Testes locais, sem nuvem
python dataflow/test_pipeline.py                # features iguais ao SQL, API falsa, ponta a ponta
bash orquestracao/airflow/tests/rodar_testes.sh # as 6 DAGs rodando com o GCP simulado

# 2. Tabelas do Trabalho Final
bq query --use_legacy_sql=false < sql/final/01_tabela_previsoes.sql
bq query --use_legacy_sql=false < sql/final/06_tabela_saude.sql
bq query --use_legacy_sql=false < sql/final/11_view_features_da_fita.sql

# 3. Lançador do Dataflow (Cloud Run Job que o Airflow executa)
bash dataflow/deploy_lancador.sh

# 4. Airflow na VM (~15 min) e acesso à interface
bash orquestracao/gcloud/instalar_airflow.sh
bash orquestracao/gcloud/30_abrir_ui.sh         # Web Preview > porta 8080
```

As DAGs já entram ativas: na primeira leitura, `btc_ingestao_binance` completa a fita de velas até ontem e
`btc_monitoramento` passa a rodar a cada 30 minutos. Para economizar entre um uso e outro, a VM pode ser
parada (`gcloud compute instances stop airflow-btc --zone=us-central1-a`) e ligada de novo com `start`:
o Airflow volta sozinho em ~3 minutos.

Sem o Airflow, o job com a chamada à API também sobe pelo Cloud Shell: `bash dataflow/lancar.sh`.

### Demonstração

1. **30 min antes:** DAG `btc_ligar_ambiente` (publica o modelo, lança o Dataflow e aquece o estado com as
   25 horas anteriores à demo).
2. **Na apresentação:** DAG `btc_demo_ponta_a_ponta` (padrão: 26/06/2026 das 14h às 18h, a 120x, uma hora
   de mercado a cada 30 s). Para outro período, *Trigger DAG w/ config* com `inicio`, `fim` e `velocidade`
   (o aquecimento tem que cobrir as 25 horas antes de `inicio`).
3. **Ao vivo:** grafo do job no Dataflow (passo *Classificar na API*), `sql/final/05_monitorar_previsoes.sql`
   no BigQuery e o resumo da DAG; depois, `btc_gold_previsoes` e `btc_gold_desempenho_diario`.
4. **Depois:** DAG `btc_desligar_ambiente` com `{"confirmar": true}` e, se não for usar mais,
   `bash orquestracao/gcloud/99_remover_airflow.sh`.

## Decisões de projeto

- **Features calculadas no Dataflow, não na API.** A API recebe as 13 features prontas
  (`/prever/features`). Se o Dataflow chamasse `/prever`, a API teria que ler a hora no BigQuery logo
  depois de o próprio Dataflow gravá-la (corrida entre escrita e leitura) e cada chamada custaria uma
  consulta. O estado do Beam guarda só 48 velas de 1 hora.
- **Uma chamada por hora fechada.** O modelo prevê por hora; chamar a cada minuto seria 60 vezes mais
  requisições para a mesma resposta.
- **Todo evento é gravado.** Falha da API vira `erro_api` com o motivo, não perda de dado; a Gold usa só
  `status = 'ok'`, e o monitoramento alerta se mais de 20% das horas processadas nas últimas 2 horas
  ficarem em `erro_api` (vale a tentativa mais recente de cada hora: hora reprocessada com sucesso conta
  como ok).
- **Gold reconstruída, não acumulada.** As Gold das previsões são recriadas a partir da Silver: reprocessar
  não duplica, e uma hora reproduzida duas vezes fica com a previsão mais recente.
- **Ingestão leve e idempotente.** Os arquivos de velas de 1 minuto da Binance têm ~60 KB por dia, contra
  centenas de MB de trades; cada dia é validado (checksum, OHLC, minutos únicos) e trocado numa transação.
- **Custo sob controle.** Dataflow e endpoint cobram por hora: o Airflow liga os dois antes da demo e
  desliga depois, e o monitoramento alerta se um estiver ligado sem o outro.

## Testes

| Onde | Testes | O que cobre |
|---|---|---|
| `dataflow/test_pipeline.py` | 6 | Bronze e Silver; features do stream iguais às do SQL; status dos eventos; tentativas, timeout, 422 sem repetir e renovação de token; ponta a ponta com 26 horas de velas |
| `orquestracao/airflow/tests/` | 34 | as 6 DAGs rodando de verdade (`dag.test`) com Cloud Run, Dataflow, Vertex AI, GCS, BigQuery e Binance simulados: caminho feliz, falhas e alertas; leitura e validação das velas da Binance |

Nenhum dos dois toca o GCP: `python dataflow/test_pipeline.py` (no venv do Dataflow) e
`bash orquestracao/airflow/tests/rodar_testes.sh` (cria o próprio venv com o Airflow 3.1).

## API REST

| Rota | Entrada | O que faz |
|---|---|---|
| `GET /health` | | Verificação de vida (usada pelo monitoramento) |
| `POST /prever/features` | `{"features": {...13 valores pelo nome...}}` | Previsão a partir de features prontas (usada pelo Dataflow) |
| `POST /prever` | `{"hour": "2026-06-26T12:00:00Z", "fonte": "stream"}` | Lê as features da hora na Gold (`stream` ou `batch`) e prevê |
| `GET /docs` | | Documentação interativa (Swagger) |

O serviço é privado. Para chamar: `TOKEN=$(gcloud auth print-identity-token)` e
`curl -H "Authorization: Bearer $TOKEN" ...`. Contrato do endpoint: 13 features **por posição**, nesta ordem:
`return_1h, return_4h, return_8h, volatility_24h, volume_ratio_24h, trade_count, order_flow_ratio,
candle_range, candle_body, hour_of_day, day_of_week, hour_sin, hour_cos`.

## Resultados do Trabalho 2

| Verificação | Resultado |
|---|---|
| Velas de 1 minuto x Silver do Trabalho 1 | 3.528 horas, 0 divergências |
| Schema do tópico | Mensagem incompleta recusada (`INVALID_JSON_AVRO_MESSAGE`) |
| Modelo no Vertex AI (scikit-learn) | AUC 0,667 no teste (BigQuery ML: 0,669); baseline de acurácia 0,618 |
| Gold do stream x Gold do Trabalho 1 (26/06 08h a 13h) | 6 horas iguais; volatilidade com diferença de 0,004% |
| Previsão pela API: stream x batch | Idêntica nas 6 horas; o modelo acertou 4 de 6 |

**Achado da conferência stream x batch:** a Silver do Trabalho 1 escolhe o fechamento da hora entre trades
do mesmo milissegundo sem critério fixo; o stream desempata pelo `id` do trade. Em dias calmos o fechamento
muda na 6ª casa decimal. Em horas agitadas, quando uma ordem grande vira dezenas de trades no mesmo
milissegundo, a diferença chega a US$ 1,80 no fechamento e 0,06% na volatilidade (26/06/2026, 13h às 17h),
ainda sem mudar nenhuma previsão. Por isso o Trabalho Final confere o stream contra
`btc_features_da_fita` (`sql/final/11_view_features_da_fita.sql`): as mesmas regras da Gold do T1 sobre
a fita de 1 minuto, com o mesmo desempate, onde stream e batch batem até o arredondamento.

## Resultados do Trabalho Final

Ensaio completo em 01/12/2026, com o Airflow na VM e a demo no replay de 26/06/2026 (horas das 13h às 17h,
`inicio` 13:00 e `fim` 18:00) a 120x.

| Verificação | Resultado |
|---|---|
| Ingestão da Binance (`btc_ingestao_binance`) | 88 dias novos (04/09 a 30/11/2026), checksum e validação ok; `btc_klines_1m` com 338.400 velas de 10/04 a 30/11, sem minuto faltando |
| Demo ponta a ponta (`btc_demo_ponta_a_ponta`) | 5 de 5 horas com `status = 'ok'`, uma tentativa cada |
| Latência da API vista pelo Dataflow | média de 213 ms (mínimo 139, máximo 377) em 13 chamadas; no T2, a rota `/prever` levava ~2 s |
| Features do stream x `btc_features_da_fita` | iguais nas 5 horas (tolerância relativa de 1e-6) |
| Previsão stream x batch | idêntica nas 5 horas; o modelo acertou 2 de 5 num dia agitado (a medida do modelo continua sendo a AUC do teste) |
| Falha real: 403 na API | a conta do Dataflow não podia invocar o Cloud Run: as horas viraram `erro_api` com o motivo, o monitoramento alertou (56% de erro) e a checagem de qualidade barrou a Gold. Com o papel `run.invoker` (hoje em `deploy_lancador.sh`), a demo passou |
| Testes | 6 do pipeline e 34 das DAGs, todos passando |

### Limites e próximos passos

- **Dados novos não entram no treino.** A ingestão diária estende a fita `btc_klines_1m`; os dias novos
  servem para reproduzir horas que o modelo nunca viu e para calcular o resultado real delas na Gold
  (`fonte_real = 'velas_1m'`).
- **Sem retreino automático.** O modelo foi treinado uma vez, no Trabalho 2, com a Gold do Trabalho 1
  (corte temporal 80/20, teste de abril a setembro de 2026). Em produção, o acompanhamento é a
  `btc_gold_desempenho_diario`. Próximo passo: uma DAG de retreino que monte o treino com
  `btc_features_da_fita`, compare a AUC com a do modelo campeão e só publique se for melhor.

## Do zero (Trabalhos 1 e 2)

```bash
python3 -m venv ~/venv && source ~/venv/bin/activate
pip install -r simulador/requirements.txt -r dataflow/requirements.txt

# Trabalho 1: sql/medallion/ na ordem (tabela externa, Bronze, Silver, Gold) e sql/modelo_bqml/
# Trabalho 2: sql/streaming/01_klines_1m.sql, 02_stream_tables.sql e 05_stream_gold.sql
bash pubsub/criar_pubsub.sh
bash simulador/deploy.sh
bash vertex/registrar_e_publicar.sh     # de 10 a 20 min
bash api/deploy.sh
bash dataflow/lancar.sh                 # job de streaming, já com a chamada à API
```

## Custos: desligue depois de usar

Cobram por hora enquanto ligados: o job do Dataflow, o endpoint com modelo e a VM do Airflow. Cloud Run (API,
simulador e lançador) só cobra quando executa.

```bash
# pelo Airflow: DAG btc_desligar_ambiente com {"confirmar": true}; ou pelo Cloud Shell:
bash dataflow/parar.sh
bash vertex/desligar_endpoint.sh
bash orquestracao/gcloud/99_remover_airflow.sh   # remove a VM do Airflow
```
