# Kafka Listener (Python 3.12)

Microservico simples para consumir mensagens de um topico Kafka no Confluent Cloud usando `confluent-kafka`.

## Arquitetura

- `app/config.py`: carrega e valida variaveis de ambiente.
- `app/consumer.py`: encapsula o consumer em classe (`KafkaConsumerService`) e contem o processamento de mensagem.
- `app/main.py`: ponto de entrada, configura logging e inicia o servico.

Fluxo:
1. Carrega configuracoes via ambiente.
2. Cria consumer com SASL_SSL + PLAIN.
3. Faz `poll(1.0)` em loop infinito.
4. Processa mensagem (UTF-8 + JSON) e faz commit manual.
5. Em `KeyboardInterrupt`, faz shutdown gracioso com `close()`.

## Requisitos

- Python 3.12+
- Credenciais e configuracoes do Confluent Cloud

## Variaveis de ambiente

Obrigatorias:
- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_API_KEY`
- `KAFKA_API_SECRET`
- `KAFKA_TOPIC`
- `KAFKA_GROUP_ID`

Opcional:
- `AUTO_OFFSET_RESET` (default: `earliest`)

## Exemplo de `.env`

```env
KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
KAFKA_API_KEY=SEU_API_KEY
KAFKA_API_SECRET=SEU_API_SECRET
KAFKA_TOPIC=meu-topico
KAFKA_GROUP_ID=meu-grupo-consumidor
AUTO_OFFSET_RESET=earliest
```

## Como rodar local

1. Criar ambiente virtual e instalar dependencias:

```bash
python -m venv .venv
# Linux/macOS
source .venv/bin/activate
# Windows PowerShell
# .venv\Scripts\Activate.ps1

pip install -r requirements.txt
```

2. Exportar variaveis de ambiente (ou carregar de `.env`).

3. Executar:

```bash
python -m app.main
```

## Como rodar com Docker

1. Criar arquivo `.env` na raiz do projeto (mesmo nivel de `docker-compose.yml`).
2. Subir o servico:

```bash
docker compose up --build
```

## Logging

O servico registra em nivel `INFO`:
- inicializacao
- conexao/subscricao
- mensagem recebida
- erros e warnings de parsing
- shutdown
