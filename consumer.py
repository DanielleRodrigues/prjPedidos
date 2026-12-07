import json
import redis
from kafka import KafkaConsumer

r = redis.Redis(host="localhost", port=6379, decode_responses=True)
consumer = KafkaConsumer(
    "pedidos",
    bootstrap_servers="localhost:9092",
    group_id="processadores-pedidos",
    auto_offset_reset="earliest",  # Lê desde o início se não houver offset salvo
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Aguardando eventos no Kafka...")
for msg in consumer:
    pedido = msg.value
    user_id = pedido["user_id"]
    produto = pedido["produto"]

    # 1. REDIS: Salva estado/cache do último pedido do usuário (expira em 5 min)
    r.setex(f"ultimo_pedido:{user_id}", 300, json.dumps(pedido))

    # 2. REDIS: Atualiza ranking de produtos mais vendidos (Sorted Set)
    r.zincrby("ranking:produtos", 1, produto)

    top_produtos = r.zrevrange("ranking:produtos", 0, 2, withscores=True)
    print(f"[<- KAFKA] Partição {msg.partition} | Offset {msg.offset}: {pedido}")
    print(f"[REDIS TOP 3]: {top_produtos}\n")