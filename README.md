# Chat Distribuído - Equipe 11

Projeto da disciplina de Sistemas Distribuídos e Redes de Computadores.

## Equipe 11

- Igor Soares
- Izadora Taline Gonçalves Andrade
- Mateus Barbosa de Oliveira Santos
- Mateus Martins Burgos

## Funcionalidades

- Chat em tempo real por WebSocket, com interface web e cliente de terminal.
- Duas instâncias FastAPI independentes, sincronizadas pelo Redis Pub/Sub.
- Histórico centralizado com as últimas 50 mensagens.
- Lista de usuários conectados e notificações de entrada e saída.
- Validação de nomes de usuário (3 a 20 caracteres: letras, números, `_` e `-`) e mensagens (1 a 500 caracteres).
- Reconexão automática na interface web e rota de verificação de saúde em `/health`.
- Logs operacionais identificados por instância.
- Tratamento visual de erros.

## Arquitetura

O Docker Compose inicia duas instâncias da API e um Redis. As instâncias não compartilham memória: o Redis distribui os eventos do chat e mantém o histórico e a lista de usuários conectados.

```text
Navegadores / clientes
       | WebSocket
  +----+----+
  |         |
API :8001  API :8002
  |         |
  +----Redis+
    Pub/Sub, histórico e usuários online
```

## Executar com Docker

Pré-requisito: Docker Desktop (ou Docker Engine) com o comando `docker compose`.

Na raiz do projeto, inicie os serviços:

```bash
docker compose up --build -d
```

Abra `http://localhost:8001/` ou `http://localhost:8002/` para entrar no chat. Selecione a instância no formulário para testar a comunicação entre elas.

Verifique a saúde das APIs:

```bash
curl http://localhost:8001/health
curl http://localhost:8002/health
```

As respostas devem indicar `"status": "online"` e `"redis_conectado": true`.

Para executar o teste automatizado de comunicação entre as instâncias, com os serviços ativos:

```bash
python test_client.py
```

O cliente de terminal também pode ser iniciado com Python instalado e as dependências do projeto:

```bash
pip install -r requirements.txt
python client_cli.py 8001 Mateus
```

Encerre os serviços com:

```bash
docker compose down
```

## Testando o Chat na Prática (Interface Web)

Com o Docker rodando, abra janelas no seu navegador para simular usuários em servidores diferentes.

Acesse `http://localhost:8001/` ou `http://localhost:8002/`, escolha seu nome de usuário e a instância para testar.

Essa interface cumpre com as features previamente descritas na seção [Funcionalidades](#funcionalidades).

Para testar a feature de reconexão automática, utilize os comandos abaixo no terminal para parar o servidor enquanto um usuário já está conectado, e posteriormente retomar seu funcionamento.

```bash
docker compose stop chat-a
docker compose start chat-a
```

## Protocolo WebSocket

Conexão: `ws://localhost:8001/ws?usuario=Mateus` (ou porta `8002`).

O cliente envia mensagens no formato:

```json
{"evento": "enviar_mensagem", "texto": "Boa noite, pessoal!"}
```

O servidor envia eventos `historico`, `lista_usuarios`, `nova_mensagem`, `usuario_entrou`, `usuario_saiu` e `erro`, cada um com seus dados no campo `dados`.
