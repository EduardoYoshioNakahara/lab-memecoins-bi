# lab-memecoins-bi 🚧

Pipeline horário no Databricks que descobre e acompanha tokens recém-lançados na rede Solana a partir de APIs públicas (DexScreener e GeckoTerminal), com código versionado neste repositório.

O foco não é trading: é modelar um universo que muda a cada hora (tokens nascem, morrem e somem) sem perder dado e sem deixar falha passar calada.

> **Status:** em construção. Extração, bronze e watchlist estão prontas; silver, gold e o relatório Power BI são os próximos passos.

**EN:** Hourly Databricks pipeline that discovers and tracks newly launched Solana tokens from public APIs (DexScreener, GeckoTerminal). Raw JSON landing with a request envelope, per-call run log, append-only bronze snapshots via idempotent MERGE and a rule-based watchlist (entry by liquidity and pair age; exit on rug, crash, dead or aged-out). Silver/gold layers and a Power BI (PBIP) report are in progress.

## Arquitetura

| Camada | Objeto | Papel |
|---|---|---|
| Landing | Volume `raw_memecoins.landing` | JSON bruto com envelope (`run_id`, `extracted_at`, `request`, `payload_json`), particionado por `source=/endpoint=/inserted_date=/inserted_hour=` |
| Ops | `ops_memecoins.run_log` | Uma linha por chamada de API (`ok` / `failed`): prova de que a coleta rodou e do que falhou |
| Ops | `ops_memecoins.watchlist` | Universo acompanhado: `tracked` ou `retired`, com o motivo da saída |
| Bronze | `bronze_memecoins.dex_pair_snapshot` | Append-only: um snapshot por par por execução (chave `run_id` + `pair_address`) |
| Silver / Gold / Consumo | `silver_memecoins_context`, `gold_memecoins_context`, `visualization_memecoins` | Schemas criados; em desenvolvimento |

## Fluxo de cada execução

`01_extract` → `10_bronze_dex_pairs` → `12_watchlist` → `90_final_status`

1. **Descoberta:** perfis e boosts recentes do DexScreener e pools novos e em alta do GeckoTerminal (só Solana, sem SOL/USDC/USDT).
2. **Acompanhamento:** watchlist ativa primeiro, depois os candidatos novos, em lotes de 30 endereços (limite da API), até `max_tracked`.
3. **Bronze:** lê a landing das últimas `janela_horas`, explode os pares e faz MERGE idempotente.
4. **Watchlist:** escolhe o par principal de cada token e aplica as regras de entrada e saída.
5. **Status final:** a execução termina vermelha se a extração não terminou.

## Decisões de desenho

| Decisão | Por quê |
|---|---|
| Gravar o JSON bruto com envelope antes de qualquer tabela | Reprocessar e auditar sem chamar a API de novo; o `request` mostra exatamente o que foi pedido |
| Intervalo mínimo por host (1 s no DexScreener, 6 s no GeckoTerminal) | Respeitar o rate limit de cada API em vez de tomar 429 |
| Retry com espera de 15/30/60 s só para 429 e 5xx | Erro recuperável não é falha permanente; os outros erros não são repetidos |
| Falha de uma chamada vai para o `run_log` e não derruba a execução | Uma fonte fora do ar não pode zerar a hora inteira |
| O Job falha se todas as fontes de descoberta caírem ou nenhum lote responder | Hora sem snapshot é perda de dado: a execução não pode ficar verde |
| `max_tracked` com aviso de quantos tokens ficaram de fora | Limite explícito e visível, nunca corte silencioso |
| Schema explícito no `from_json`, só com os campos usados | Campo novo na API é ignorado; campo que some vira NULL em vez de quebrar a leitura |
| Preço como texto → `DECIMAL(38,18)`, nunca double | Memecoins têm preços com muitas casas decimais; double perde precisão |
| Pares sem endereço descartados com contagem impressa | Descarte visível, nunca calado |
| MERGE por `run_id` + `pair_address` | Reexecutar a mesma janela não duplica |
| Par principal = maior liquidez (desempate: par mais antigo) | Um token pode ter vários pares; as regras olham o que de fato tem mercado |

## Regras da watchlist

- **Entrada:** liquidez de pelo menos US$ 10 mil e par criado há até 72 h.
- **Saída**, comparando os dois últimos snapshots do token:
  - `aged_out`: mais de 14 dias na watchlist
  - `rug`: a liquidez foi a zero (LP retirado, ninguém consegue vender)
  - `crash`: liquidez **e** preço caíram 90% ou mais juntos
  - `dead`: 6 snapshots seguidos com liquidez abaixo de US$ 1 mil
- Liquidez caindo sem o preço cair **não** aposenta: costuma ser LP saindo do pool ou troca de par principal, e o token segue vivo. Se secar de vez, a regra `dead` pega.

## Estrutura do repositório

```
databricks/
  00_setup.sql             schemas, Volume, watchlist, run_log e bronze
  01_extract.py            descoberta + acompanhamento → JSON na landing e run_log
  10_bronze_dex_pairs.py   landing → bronze (MERGE idempotente)
  12_watchlist.sql         par principal e regras de entrada e saída
  90_final_status.py       falha alta se a hora ficou sem coleta
```

## Como reproduzir

1. Crie uma conta no Databricks Free Edition e ligue este repositório como Git folder.
2. Rode `databricks/00_setup.sql`.
3. Crie um Job agendado a cada hora com as tarefas na ordem 01 → 10 → 12 → 90. A tarefa de extração usa a chave `extract` (o `90_final_status` lê o resumo dela) e a última roda com *Run if: All done*.
4. Parâmetros: `max_tracked` (padrão 300) na extração e `janela_horas` (padrão 6) na bronze.

## Próximos passos

- Silver e gold com métricas por token e por hora, e view de consumo para BI
- Checagens de qualidade entre camadas que derrubam o Job
- Relatório Power BI em PBIP, versionado como no [lab-pipeline-openmeteo](https://github.com/EduardoYoshioNakahara/lab-pipeline-openmeteo)

---

Projeto de estudo de engenharia de dados. Não é recomendação de investimento.
