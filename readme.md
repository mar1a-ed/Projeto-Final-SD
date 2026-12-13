# Servidor Stateful com Gerênciamento de Sessões e Recuperação de Falhas

Projeto final da disciplina de **Sistemas Distribuídos**. A proposta é construir um cluster de servidores que mantém o estado das sessões na memória RAM e o replica entre os nós, para garantir alta disponibilidade e tolerância a falhas. O caso de uso é um **carrinho de compras distribuído**.

Em um servidor *stateless*, o estado fica apenas em um banco de dados externo. Neste projeto, o servidor é *stateful*: ele próprio guarda as sessões e precisa preservá-las quando um nó falha.

## Sumário

- [Arquitetura](#arquitetura)
- [Divisão do Trabalho](#divisão-do-trabalho)
- [Tecnologias e estrutura](#tecnologias-e-estrutura)
- [Como executar](#como-executar)
- [Configuração](#configuracao)
- [Parte 1: Núcleo do Servidor e Sessões](#parte1)
- [Parte 2: Replicação de Estado e Persistência (WAL)](#parte2)
- [Parte 3: Detecção de Falhas e Eleição de Líder](#parte3)
- [Parte 4: Gateway e Demonstração](#parte4)
- [Estado atual do projeto](#estado-atual)

## Arquitetura

O projeto adota a **replicação Primário-Backup**, com quatro elementos:

- **Cliente / Gateway:** guarda o `Session-ID` e encaminha as requisições ao nó primário.
- **Nó primário (Líder):** processa as leituras e escritas, e replica as alterações.
- **Nós secundários (réplicas):** recebem o estado e monitoram o líder.
- **WAL (*Write-Ahead Log*):** registra as alterações em disco para recuperação.

``` mermaid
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

```
projeto-final-sd/
├── src/
│   ├── store.js         # Sessões: TTL, versão, fila e idempotência
│   └── store.test.js    # Teste automatizado
├── server.js            # API REST (rotas e tratamento de erros)
├── package.json
└── package-lock.json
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
 
_Em desenvolvimento._
 
## Parte 3: Detecção de Falhas e Eleição de Líder
 
_Em desenvolvimento._
 
## Parte 4: Gateway e Demonstração
 
_Em desenvolvimento._
 
## Estado atual do projeto
 
- As sessões existem só na RAM de um nó; reiniciar o servidor apaga tudo.
- Replicação, WAL, *heartbeat*, eleição e gateway ainda não estão implementados.
- As rotas internas (`/internal/*`) ainda não existem.
- Não há rota para remover itens ou encerrar uma sessão.
- A idempotência cobre os últimos 50 `Request-ID` de cada sessão e não vale para `POST /session`.
- Não há autenticação além do `Session-ID`.




























## Como Executar com Docker

# Suba o cluster completo (3 nós + proxy reverso e painel web)
docker compose up --build -d

# Acesse o painel em http://localhost:8080

# Verificar status dos containers
docker compose ps

# Parar e remover os containers
docker compose down -v

# Reiniciar os containers
docker compose restart