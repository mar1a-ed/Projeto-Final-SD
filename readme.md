# Servidor Stateful com Gerênciamento de Sessões e Recuperação de Falhas

Projeto final da disciplina de **Sistemas Distribuídos**. A proposta é construir um cluster de servidores que mantém o estado das sessões na memória RAM e o replica entre os nós, para garantir alta disponibilidade e tolerância a falhas. O caso de uso é um **carrinho de compras distribuído**.

Em um servidor *stateless*, o estado fica apenas em um banco de dados externo. Neste projeto, o servidor é *stateful*: ele próprio guarda as sessões e precisa preservá-las quando um nó falha.

## Sumário

- [Arquitetura](#arquitetura)
- [Divisão do Trabalho](#divisão-do-trabalho)
- [Tecnologias e estrutura](#tecnologias-e-estrutura)
- [Como executar](#como-executar)
- [Configuração](#configuração)
- [Parte 1: Núcleo do Servidor e Sessões](#parte-1-núcleo-do-servidor-e-sessões)
- [Parte 2: Replicação de Estado e Persistência (WAL)](#parte-2-replicação-de-estado-e-persistência-wal)
- [Parte 3: Detecção de Falhas e Eleição de Líder](#parte-3-detecção-de-falhas-e-eleição-de-líder)
- [Parte 4: Gateway e Demonstração](#parte-4-gateway-e-demonstração)
- [Estado atual do projeto](#estado-atual-do-projeto)
- [Como executar com Docker](#como-executar-com-docker)


## Arquitetura

O projeto adota a **replicação Primário-Backup**, com quatro elementos:

- **Cliente / Gateway:** guarda o `Session-ID` e encaminha as requisições ao nó primário.
- **Nó primário (Líder):** processa as leituras e escritas, e replica as alterações.
- **Nós secundários (réplicas):** recebem o estado e monitoram o líder.
- **WAL (*Write-Ahead Log*):** registra as alterações em disco para recuperação.

```mermaid
flowchart LR
    C[Cliente] --> G[Gateway]
    G --> P[Nó primário]
    P --> |replicação| R1[Réplica 1]
    P --> |replicação| R2[Réplica 2]
    P --> W[(WAL)]
```

O diagrama representa a arquitetura completa planejada. O que já está implementado aparece na tabela abaixo.

## Divisão do Trabalho

O trabalho foi dividido em **quatro partes**:

| Parte | Tema | Escopo | Situação |
| ----- | ---- | ------ | -------- |
| 1 | Núcleo do Servidor e Sessões | API Rest, sessões em RAM, TTL e versão | Concluída |
| 2 | Replicação de Estado e Persistência | Replicação entre nós, WAL e *snapshots* | Concluída |
| 3 | Detecção de Falhas e Eleição de Líder | *Heartbeat* e *failover* | Concluída |
| 4 | Gateway e Demonstração | Redirecionamento, *retries* e interface | Concluída |

## Tecnologias e Estrutura

- **Node.js** 18 ou superior
- **Express 5**
- **node:test** (testes nativos do Node)
- Módulos **CommonJS** (`require` / `module.exports`)


```text
projeto-final-sd/
├── src/
│   ├── store.js             # Sessões: TTL, versão, fila e idempotência
│   ├── store.test.js        # Testes do núcleo de sessões
│   ├── replication.js       # Replicação, WAL, checkpoints e recovery
│   ├── replication.test.js  # Testes de replicação e persistência
│   ├── heartbeat.js         # Monitoramento e detecção de falhas
│   ├── election.js          # Eleição e comunicação da liderança
│   ├── election.test.js     # Testes de eleição e recuperação
│   ├── proxy.js             # Gateway inteligente e redirecionamento
│   └── proxy.test.js        # Testes do gateway
├── data/                    # Arquivos locais de persistência
├── server.js                # API REST e integração dos módulos
├── index.html               # Interface web de demonstração
├── Dockerfile               # Configuração da imagem Docker
├── docker-compose.yml       # Orquestração do cluster
├── .gitignore
├── package.json
├── package-lock.json
└── readme.md
```


A lógica das sessões (`store.js`) não depende de HTTP. Assim, ela pode ser testada sozinha e reaproveitada pela replicação.

## Como executar

```bash
npm install
npm start
```

Saída esperada:

```
node-1 ouvindo na porta 3000
```

## Configuração

Toda a configuração é feita por variáveis de ambiente.

| Variável | Padrão | Descrição | 
| -------- | ------ | --------- |
| `NODE_ID` | `node-1` | Identificador deste nó |
| `PORT` | `3000` | Porta HTTP |
| `LEADER_ID` | `node-1` | Identificador do líder atual |
| `SESSION_TTL_MS` | `1800000` (30 min) | Tempo de vida da sessão, em milissegundos |
| `PEERS` | `""` (vazio) | Lista de nós pares no formato `id=url,id2=url2` |
| `CHECKPOINT_MS` | `10000` (10 s) | Intervalo entre *checkpoints* atômicos em disco, em milissegundos |
| `REPLICATE_TIMEOUT_MS` | `1500` (1,5 s) | Tempo limite de espera por confirmação de cada réplica, em milissegundos |

Exemplo no PowerShell, com sessões que expiram em 10 segundos:

```powershell
$env:SESSION_TTL_MS=10000; npm start
```

Para voltar ao padrão:

```powershell
Remove-Item Env:SESSION_TTL_MS
```

## Parte 1: Núcleo do Servidor e Sessões

Esta parte implementa a base do sistema: a API Rest e o gerenciamento das sessões em memória. Ela oferece:

- Criação de sessões com identificador aleatório e tabela em memória (`Map`);
- Expiração automática por TTL (*Time-To-Live*);
- Controle de versão e fila de escritas por sessão;
- Idempotência por `Request-ID`;
- Recusa de requisições em nós que não são o líder.

### API

| Método | Rota | Cabeçalhos | Corpo | Sucesso |
|---|---|---|---|---|
| `POST` | `/session` | nenhum | nenhum | `201` |
| `GET` | `/cart` | `Session-ID` | nenhum | `200` |
| `POST` | `/cart/add` | `Session-ID`, `Request-ID` | JSON | `200` |

Corpo de `POST /cart/add`:

| Campo | Tipo | Obrigatório | Descrição |
|---|---|---|---|
| `product_id` | texto | sim | Identificador do produto |
| `quantity` | inteiro maior que zero | sim | Quantidade a somar |
| `version` | inteiro | não | Versão que o cliente conhece |

Exemplo de resposta:

```json
{
    "session_id": "sess-d0c587748e465f23",
    "version": 2,
    "leader_id": "node-1",
    "last_request_id": "req-1",
    "expires_at": "2026-12-13T15:30:00.000Z",
    "data": {
        "items": [{ "product_id": "item-10", "quantity": 2}]
    },
    "node_id": "node-1"
}
```

#### Erros

| Status | `error` | Quando acontece |
|---|---|---|
| `400` | `invalid_request` | Falta `Request-ID` ou o corpo tem campos inválidos |
| `400` | `entity.parse.failed` | JSON malformado |
| `404` | `session_not_found` | Sessão inexistente ou expirada |
| `409` | `version_conflict` | `version` diferente da atual (a resposta traz `current_version`) |
| `503` | `not_leader` | O nó não é o líder (a resposta traz `leader_id`) |
| `500` | `internal_error` | Falha inesperada, por exemplo ao gravar ou replicar |

#### Exemplo de uso (PowerShell)

Com o servidor rodando, abra outro terminal:
 
```powershell
# Cria a sessão
$s = Invoke-RestMethod -Method Post http://localhost:3000/session
 
# Adiciona um item
$h = @{ "Session-ID" = $s.session_id; "Request-ID" = "req-1" }
$body = @{ product_id = "item-10"; quantity = 2 } | ConvertTo-Json
Invoke-RestMethod -Method Post http://localhost:3000/cart/add -Headers $h -ContentType "application/json" -Body $body | ConvertTo-Json -Depth 5
 
# Consulta o carrinho
Invoke-RestMethod http://localhost:3000/cart -Headers $h | ConvertTo-Json -Depth 5
```
 
### Como funciona
 
#### Estrutura da sessão
 
| Campo | Função |
|---|---|
| `session_id` | Identificador único (`sess-` + 16 caracteres hexadecimais) |
| `version` | Começa em 1 e aumenta a cada alteração |
| `leader_id` | Líder que fez a última alteração |
| `last_request_id` | Última requisição aplicada |
| `processed_requests` | Últimos 50 `Request-ID` aplicados (uso interno, não aparece na resposta) |
| `expires_at` | Data e hora de expiração |
| `data` | Conteúdo do carrinho |
 
#### Fluxo de uma escrita
 
```mermaid
flowchart TD
    A[POST /cart/add] --> B{Este nó é o líder?}
    B -- não --> C[503 not_leader]
    B -- sim --> D{Requisição válida?}
    D -- não --> E[400 invalid_request]
    D -- sim --> F[Entra na fila da sessão]
    F --> G{Sessão existe e não expirou?}
    G -- não --> H[404 session_not_found]
    G -- sim --> I{Request-ID já processado?}
    I -- sim --> J[200 com o estado atual]
    I -- não --> K{version ausente ou igual à atual?}
    K -- não --> L[409 version_conflict]
    K -- sim --> M[Altera uma cópia e incrementa a versão]
    M --> N[onCommit: ponto para WAL e replicação]
    N --> O[Salva na RAM e responde 200]
```
 
#### Expiração (TTL)
 
Cada sessão guarda o instante em que expira. Ela é removida de duas formas:
 
1. **Ao ser acessada:** se já expirou, é apagada e a API responde `404`.
2. **Por limpeza periódica:** a cada 5 segundos, as sessões abandonadas são removidas.
 
Só escritas renovam o prazo. Se a leitura também renovasse, cada consulta mudaria o estado e precisaria ser replicada.
 
#### Concorrência
 
O Node.js executa o JavaScript em uma única *thread*, mas isso não elimina as condições de corrida. Enquanto uma escrita espera a replicação (`await`), outra requisição pode ler a mesma versão antiga, e uma das alterações se perderia.
 
Por isso o código usa duas proteções:
 
- **Fila por sessão:** escritas na mesma sessão são executadas uma de cada vez. Sessões diferentes continuam em paralelo.
- **Controle de versão:** se o cliente enviar uma `version` desatualizada, recebe `409` e precisa consultar o carrinho antes de tentar de novo.
 
#### Idempotência
 
Se o líder aplicar uma operação e falhar antes de responder, o cliente não sabe se ela aconteceu e tenta novamente. Com o mesmo `Request-ID`, o item não é somado duas vezes.
 
A lista de requisições processadas fica **dentro da sessão**. Quando ela for replicada, o novo líder também reconhecerá o reenvio. Essa checagem vem antes da de versão, para que um reenvio legítimo não receba `409`.
 
#### Alteração em cópia
 
A escrita é feita em uma cópia da sessão. A tabela em memória só é atualizada se `onCommit` terminar sem erro.
 
### Pontos de integração
 
O núcleo já deixa preparados os encaixes para as demais partes.
 
#### Replicação e WAL (Parte 2)
 
```js
const store = require('./src/store');
 
store.hooks.onCommit = async (session) => {
  // gravar no WAL e enviar para as réplicas
};
```
 
| Função | Uso |
|---|---|
| `store.hooks.onCommit(session)` | Chamada antes de salvar uma criação ou alteração |
| `store.applyReplica(session)` | Aplica uma réplica ou um registro do WAL se a versão for maior; retorna `true` ou `false` |
| `store.all()` | Lista as sessões, para *snapshots* e sincronização |
 
Uma réplica fora do ar não deve fazer `onCommit` lançar erro, ou o líder deixará de aceitar escritas.
 
#### Eleição de líder (Parte 3)
 
O líder atual fica em `cluster.leaderId`, no `server.js`. Após uma eleição, basta atualizar esse valor.
 
#### Gateway (Parte 4)
 
- Enviar `Session-ID` e `Request-ID`.
- Ao receber `503 not_leader`, redirecionar para o nó indicado em `leader_id`.
- Ao repetir uma operação, manter o **mesmo** `Request-ID`.
- Usar o campo `node_id` para mostrar qual nó respondeu.
 
### Testes
 
```bash
npm test
```
 
O teste simula o atraso da replicação e verifica que:
 
1. 20 escritas simultâneas resultam em 20 itens e versão 21;
2. um `Request-ID` repetido não altera a sessão;
3. uma versão desatualizada é recusada com `409`;
4. a sessão deixa de existir depois do TTL.
 
## Parte 2: Replicação de Estado e Persistência (WAL)

Esta parte adiciona tolerância a falhas e durabilidade ao cluster, garantindo que o estado das sessões sobreviva tanto à queda de um nó isolado quanto à reinicialização completa de todos os servidores. Ela oferece:

- Replicação síncrona de estado do líder para as réplicas via HTTP;
- Registro incremental em disco via WAL (*Write-Ahead Log*) antes da confirmação em memória;
- Geração periódica de *snapshots* (*checkpoints*) atômicos com compactação do WAL;
- Recuperação automática de estado (*crash-recovery*) na inicialização do nó;
- Rota interna de inspeção e sincronização de estado entre nós.

### Rotas internas

| Método | Rota | Cabeçalhos | Corpo | Sucesso |
|---|---|---|---|---|
| `POST` | `/internal/replicate` | nenhum | JSON | `200` |
| `GET` | `/internal/state` | nenhum | nenhum | `200` |

Corpo de `POST /internal/replicate`:

| Campo | Tipo | Obrigatório | Descrição |
|---|---|---|---|
| `session` | objeto | sim | Objeto completo da sessão atualizado pelo líder (deve conter `session_id` e `version`) |

Exemplo de resposta (`POST /internal/replicate`):

```json
{
    "ok": true,
    "applied": true,
    "node_id": "node-2"
}
```

Exemplo de resposta (`GET /internal/state`):

```json
{
    "node_id": "node-2",
    "leader_id": "node-1",
    "sessions": [
        {
            "session_id": "sess-241925377736a5c3",
            "version": 2,
            "leader_id": "node-1",
            "last_request_id": "req-001",
            "processed_requests": ["req-001"],
            "expires_at": "2026-12-13T15:30:00.000Z",
            "data": {
                "items": [{ "product_id": "teclado-mecanico", "quantity": 2 }]
            }
        }
    ]
}
```

#### Erros

| Status | `error` | Quando acontece |
|---|---|---|
| `400` | `invalid_replica` | O corpo não traz um objeto `session` válido com `session_id` e `version` numérico |
| `500` | `internal_error` | Falha inesperada ao gravar no WAL ou atualizar a memória da réplica |

#### Exemplo de uso (PowerShell)

Com uma réplica (`node-2` na porta `3002`) e um líder (`node-1` na porta `3001`) rodando localmente:

```powershell
# Terminal 1 — Sobe a réplica
$env:NODE_ID="node-2"; $env:PORT="3002"; $env:LEADER_ID="node-1"; $env:CHECKPOINT_MS="15000"; npm start

# Terminal 2 — Sobe o líder apontando para a réplica
$env:NODE_ID="node-1"; $env:PORT="3001"; $env:LEADER_ID="node-1"; $env:PEERS="node-2=http://localhost:3002"; $env:CHECKPOINT_MS="15000"; npm start

# Terminal 3 — Cria uma sessão no líder e verifica a cópia na memória da réplica
$s = Invoke-RestMethod -Method Post http://localhost:3001/session
Invoke-RestMethod http://localhost:3002/internal/state | ConvertTo-Json -Depth 5
```

### Como funciona

#### Fluxo de persistência e replicação

```mermaid
flowchart TD
    A["store.hooks.onCommit(session)"] --> B["appendWal: grava em data/wal-node.ndjson"]
    B --> C{"Este nó é o líder?"}
    C -- não --> D[Conclui commit local]
    C -- sim --> E["Envia POST /internal/replicate para os peers"]
    E --> F{"Réplica valida versão e não-expiração"}
    F -- "version <= atual ou expirada" --> G["Retorna applied: false"]
    F -- "version > atual" --> H["Salva na RAM e grava no WAL da réplica"]
    H --> I["Retorna applied: true"]
    E --> J["Promise.allSettled aguarda respostas sem travar em nó caído"]
    J --> D
```

#### Replicação síncrona e tolerância a falhas parciais

Toda criação (`POST /session`) ou alteração (`POST /cart/add`) aciona `store.hooks.onCommit` antes de efetivar o dado na memória RAM do líder:

1. O líder persiste a mutação no seu próprio WAL em disco.
2. Em seguida, dispara `POST /internal/replicate` em paralelo para todos os nós listados em `PEERS` usando `Promise.allSettled` com *timeout* (`REPLICATE_TIMEOUT_MS`).

O uso de `Promise.allSettled` garante consistência forte com os nós ativos sem comprometer a disponibilidade: se uma réplica estiver fora do ar, a falha dela é isolada e o líder continua operando normalmente com os demais nós sobreviventes.

#### Controle de versão na réplica

Ao receber uma atualização em `POST /internal/replicate`, a réplica executa `store.applyReplica(session)` antes de gravar no disco:

- Se a sessão já estiver vencida (`expires_at <= agora`), ela é descartada;
- Se já existir uma cópia local com `version >= session.version`, a atualização é ignorada (`applied: false`), evitando que pacotes atrasados na rede sobrescrevam um estado mais recente.

#### Persistência em disco (WAL e Checkpoints)

Cada nó mantém dois arquivos locais na pasta `data/` (ignorada pelo Git):

| Arquivo | Formato | Função |
|---|---|---|
| `data/wal-<NODE_ID>.ndjson` | NDJSON (1 JSON por linha) | Registra sequencialmente cada mutação ocorrida após o último *checkpoint* |
| `data/checkpoint-<NODE_ID>.json` | JSON | Guarda o *snapshot* consolidado de todas as sessões ativas em memória |

Para evitar condições de corrida entre escritas simultâneas de sessões diferentes, todas as operações de arquivo passam por uma **fila serial de disco** (`diskQueue`). Periodicamente (a cada `CHECKPOINT_MS`), o nó gera um novo *snapshot* usando **escrita atômica** (grava em `.tmp` e substitui o oficial via `fs.rename`) e limpa o arquivo WAL já consolidado.

#### Recuperação pós-falha (*Crash-Recovery*)

Antes de abrir a porta HTTP (`app.listen`), a função `start()` do servidor executa `replication.recover()`:

1. Lê `data/checkpoint-<NODE_ID>.json` (se existir) e restaura as sessões ainda válidas na RAM;
2. Lê `data/wal-<NODE_ID>.ndjson` linha por linha e reaplica as mutações posteriores ao último *checkpoint* usando `store.applyReplica`;
3. Inicia o agendador periódico de *checkpoints* (`startCheckpoints`).

Dessa forma, mesmo que todos os nós do cluster sejam encerrados simultaneamente, nenhuma operação confirmada ao cliente é perdida.

### Pontos de integração

O módulo `src/replication.js` expõe `{ createReplicationManager, parsePeers }` e já está conectado ao `server.js`:

| Função / Propriedade | Uso |
|---|---|
| `replication.onCommit(session)` | Acoplada a `store.hooks.onCommit`; grava no WAL e replica para os *peers* quando o nó é o líder |
| `replication.receiveReplica(session)` | Chamada por `POST /internal/replicate`; aplica o estado na RAM da réplica e registra no WAL local |
| `replication.recover()` | Chamada no *boot* do servidor para restaurar *checkpoint* + WAL |
| `replication.saveCheckpoint()` | Pode ser chamada pela **Parte 3** logo após a promoção de um novo líder para consolidar o estado |

### Testes

```bash
npm test
```

A suíte `src/replication.test.js` verifica que:

1. Uma sessão salva em *checkpoint* somada a uma mutação registrada apenas no WAL é restaurada integralmente após a limpeza da memória RAM;
2. A replicação HTTP entre líder e réplica sincroniza o estado em tempo real e recusa pacotes com versão menor ou igual à atual (`applied: false`);
3. A função `parsePeers` converte corretamente a variável de ambiente `PEERS` em pares `{ id, url }`.
 
## Parte 3: Detecção de Falhas e Eleição de Líder
 
Essa parte implementa os mecanismos responsáveis por detectar a indisponibilidade do líder e promover automaticamente uma das réplicas disponíveis, permitindo a continuidade do serviço. Ela oferece: 
- Monitoramento periódico dos nós por meio de *Heartbeat*;
- Detecção de falhas após três verificações consecutivas sem sucesso;
- Eleição automática de líder pelo maior ID disponível, utilizando uma versão simplificada do algoritmo *Bully*;
- Comunicação da nova liderança entre os nós;
- Controle de mandatos de liderança (`term`);
- Reintegração automática de servidores após falhas;
- Sincronização das sessões durante a recuperação;
- Detecção e reconciliação de lideranças concorrentes (*Split-Brain*).

A implementação está organizada nos módulos `src/heartbeat.js` e `src/election.js`, integrados às demais funcionalidades pelo arquivo `server.js`.
Exemplo de resposta (`GET /internal/heartbeat`):

```json
{
    "ok": true,
    "node_id": "node-2",
    "leader_id": "node-3",
    "is_leader": false,
    "term": 1,
    "ready": true
}
```
 Campo | Função |
|---|---|
| `ok` | Indica que a requisição foi respondida com sucesso |
| `node_id` | Identificador do nó consultado |
| `leader_id` | Identificador do líder reconhecido pelo nó |
| `is_leader` | Indica se o próprio nó está exercendo a liderança |
| `term` | Mandato atual da liderança |
| `ready` | Indica se o nó concluiu sua inicialização |

Corpo de `POST /internal/election`:

| Campo | Tipo | Obrigatório | Descrição |
|---|---|---|---|
| `leader_id` | texto | sim | Identificador do novo líder |
| `term` | inteiro não negativo | sim | Mandato da liderança anunciada |

Exemplo de anúncio:

```json
{
    "leader_id": "node-3",
    "term": 1
}
```

Exemplo de resposta:

```json
{
    "ok": true,
    "node_id": "node-2",
    "leader_id": "node-3",
    "term": 1
}
```
### Como funciona

#### Monitoramento e detecção de falhas (Heartbeat)
O módulo `src/heartbeat.js` disponibiliza a função `createHeartbeatManager`, responsável pelo monitoramento periódico do cluster.

Cada réplica consulta o líder atual por meio de requisições HTTP `GET /internal/heartbeat`.

Os parâmetros utilizados por padrão são:

| Parâmetro | Valor padrão | Função |
|---|---|---|
| `intervalMs` | 1000 ms | Intervalo entre as verificações |
| `timeoutMs` | 800 ms | Tempo máximo de espera por uma resposta |
| `maxFailures` | 3 | Quantidade de falhas consecutivas para iniciar uma eleição |

A cada verificação os seguintes passos são realizados:

1. A réplica consulta o líder reconhecido localmente.
2. Se receber uma resposta válida, o contador de falhas é zerado.
3. Se ocorrer um erro, timeout ou resposta de liderança inválida, o contador é incrementado.
4. Após três falhas consecutivas, o líder é considerado indisponível e a função `onLeaderFailure` é executada.

A variável `checking` impede que verificações simultâneas sejam realizadas pelo mesmo nó. O contador também é reiniciado quando ocorre uma mudança no identificador ou no mandato do líder.
```mermaid
flowchart TD
    A[Verificação periódica] --> B[Consulta o líder por Heartbeat]
    B --> C{Resposta válida?}
    C -- sim --> D[Zera contador de falhas]
    C -- não --> E[Incrementa contador]
    E --> F{Atingiu 3 falhas?}
    F -- não --> G[Aguarda próxima verificação]
    F -- sim --> H[Considera o líder indisponível]
    H --> I[Executa onLeaderFailure]
    D --> G
    G --> A
    I --> G
```
O diagrama acima exibe visualmente o fluxo de checagem da disponibilidade ou não de um líder.
#### Eleição de líder e Failover
O módulo `src/election.js` implementa uma versão simplificada do algoritmo *Bully*, utilizando o valor numérico dos identificadores dos nós como critério de prioridade.
| Nó | Prioridade |
|---|---|
| `node-1` | 1 |
| `node-2` | 2 |
| `node-3` | 3 |
O processo de eleição ocorre da seguinte forma:

1. A função `discover()` consulta os demais nós do cluster em paralelo para identificar quais estão disponíveis.
2. Caso já exista um líder ativo com mandato válido, sua liderança pode ser reconhecida sem iniciar uma nova eleição.
3. Caso contrário, `electLeader()` seleciona o nó disponível com o maior identificador numérico, incluindo o próprio nó entre os candidatos.
4. Apenas o vencedor pode promover a si mesmo a líder. Os demais aguardam o anúncio ou voltam a consultar o cluster.
5. Antes de assumir a liderança, o vencedor tenta sincronizar suas sessões com os demais nós disponíveis.
6. O novo líder atualiza `cluster.leaderId`, incrementa o mandato considerando o maior valor conhecido e anuncia sua liderança aos demais servidores.

O anúncio é realizado pela função `announceLeader()`, utilizando requisições HTTP `POST /internal/election`.

```mermaid
flowchart TD
    A[Falha do líder detectada] --> B[Consulta os demais nós]
    B --> C{Existe outro líder válido?}
    C -- sim --> D[Sincroniza sessões e reconhece liderança]
    C -- não --> E[Seleciona o maior ID disponível]
    E --> F{Este nó é o vencedor?}
    F -- não --> G[Aguarda anúncio ou nova consulta]
    F -- sim --> H[Tenta sincronizar as sessões]
    H --> I[Atualiza mandato e líder local]
    I --> J[Assume a liderança]
    J --> K[Anuncia liderança aos demais nós]
```
#### Controle de mandatos de liderança
Cada servidor mantém um objeto `cluster` no arquivo `server.js`:

```js
const cluster = {
    leaderId: INITIAL_LEADER,
    term: 0,
    ready: false
};
```

| Atributo | Função |
|---|---|
| `leaderId` | Identificador do líder reconhecido localmente |
| `term` | Contador lógico que representa o mandato da liderança |
| `ready` | Indica se o servidor concluiu sua inicialização |

O mandato é atualizado a cada nova eleição:

```js
cluster.term = Math.max(failedTerm, result.maxTerm) + 1;
cluster.leaderId = NODE_ID;
```
A função `onlyLeader()` permite que um servidor processe as requisições dos clientes somente quando estiver inicializado e reconhecer a si mesmo como líder.

### Exemplo de uso (PowerShell)
Para executar os três servidores manualmente, abra três terminais na pasta do projeto.

```powershell
# Terminal 1 — node-1 (líder inicial)
$env:NODE_ID="node-1"
$env:PORT="3001"
$env:LEADER_ID="node-1"
$env:PEERS="node-2=http://localhost:3002,node-3=http://localhost:3003"
npm start
```

```powershell
# Terminal 2 — node-2
$env:NODE_ID="node-2"
$env:PORT="3002"
$env:LEADER_ID="node-1"
$env:PEERS="node-1=http://localhost:3001,node-3=http://localhost:3003"
npm start
```

```powershell
# Terminal 3 — node-3
$env:NODE_ID="node-3"
$env:PORT="3003"
$env:LEADER_ID="node-1"
$env:PEERS="node-1=http://localhost:3001,node-2=http://localhost:3002"
npm start
```

Inicie primeiro o `node-1` e aguarde a conclusão de sua inicialização antes de iniciar as réplicas.
Para simular uma falha, encerre o líder com `Ctrl + C` no terminal correspondente.

Exemplo de saída esperada no terminal do `node-3`:

```text
[Heartbeat] node-3: falha ao consultar node-1 (1/3)
[Heartbeat] node-3: falha ao consultar node-1 (2/3)
[Heartbeat] node-3: falha ao consultar node-1 (3/3)
[Failover] node-3: líder node-1 considerado indisponível!
[Election] node-3: iniciando eleição
[Election] node-3: nós disponíveis: node-3, node-2
[Election] node-3: vencedor da eleição: node-3
[Failover] node-3: assumi a liderança do cluster! (mandato 1)
```

Ao reiniciar o `node-1` com `npm start`, ele deverá reconhecer o novo líder e retornar como réplica.

### Testes

```bash
npm test
```

A suíte `src/election.test.js` verifica que:

1. Anúncios referentes a mandatos antigos são rejeitados;
2. Identificadores de nós desconhecidos não alteram a liderança;
3. Anúncios de menor prioridade dentro do mesmo mandato são rejeitados;
4. Uma réplica assume a liderança após a falha do líder;
5. As sessões replicadas permanecem acessíveis após a eleição;
6. O antigo líder retorna como réplica e sincroniza seu estado;
7. Novas eleições podem ocorrer após falhas sucessivas.

Esses comportamentos são verificados por dois testes automatizados: um de validação dos anúncios e outro de integração entre três processos independentes.

#### Validação manual

| Etapa | Ação | Resultado esperado |
|---|---|---|
| 1 | Inicializar os três nós | `node-1` assume a liderança |
| 2 | Interromper `node-1` | `node-3` é eleito |
| 3 | Reiniciar `node-1` | Retorna como réplica |
| 4 | Interromper `node-3` | `node-2` é eleito |
| 5 | Reiniciar `node-3` | Retorna como réplica |
| 6 | Interromper `node-2` | `node-3` é eleito |
| 7 | Reiniciar `node-2` | Retorna como réplica |

A liderança pode ser acompanhada pelos registros nos terminais e pelas respostas da rota `/internal/heartbeat`.




## Parte 4: Gateway e Demonstração
 
_Em desenvolvimento._
 

## Estado atual do projeto

- As quatro partes do projeto estão implementadas.
- As sessões são armazenadas em memória RAM e possuem controle de versão, concorrência, idempotência e expiração por TTL.
- O estado das sessões é replicado entre os nós e persistido localmente por meio de WAL e checkpoints atômicos.
- O monitoramento por Heartbeat permite detectar a indisponibilidade do líder.
- A eleição automática promove uma réplica disponível após a detecção de falhas.
- Os servidores reiniciados podem reconhecer o líder atual e sincronizar suas sessões.
- Lideranças concorrentes podem ser reconciliadas quando existe comunicação entre os nós.
- O gateway inteligente realiza o redirecionamento automático das requisições.
- A interface web permite demonstrar o funcionamento do carrinho e acompanhar o estado do cluster.
- O ambiente pode ser executado manualmente ou por meio do Docker Compose.
- O algoritmo de eleição não garante consenso durante partições de rede.
- A replicação não exige a confirmação bem-sucedida de uma quantidade mínima de réplicas.
- Não há rota para remover itens ou encerrar uma sessão.
- A idempotência cobre os últimos 50 `Request-ID` de cada sessão e não vale para `POST /session`.
- Não há autenticação além do `Session-ID`.





























## Como Executar com Docker

```bash
# Suba o cluster completo (3 nós + proxy reverso e painel web)
docker compose up --build -d

# Acesse o painel em http://localhost:8080

# Verificar status dos containers
docker compose ps

# Parar e remover os containers
docker compose down -v

# Reiniciar os containers
docker compose restart
```
