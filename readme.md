# Instale as dependências com `npm install`
# Depois rode `npm test` (tem que dar tests 1 fail 0)
# Depois rode `npm start` (se aparecer node-1 escutando na porta 3000 é pq deu certo)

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