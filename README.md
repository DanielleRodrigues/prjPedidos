# Processamento de Pedidos com Kafka e Redis

Projeto prático demonstrando eventos distribuídos com **Apache Kafka** (tópicos, partições e consumer groups) e operações em memória com **Redis** (rate limiting, cache com TTL e ranking com Sorted Sets).

## Como executar

1. Suba o Kafka e o Redis:
   ```bash
   docker compose up -d