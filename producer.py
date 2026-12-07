import json
import time
import redis
from kafka import KafkaProducer

r = redis.Redis(host="localhost", port=6379, decode_responses=True)
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

def criar_pedido(user_id: str, produto: str, valor: float):
    # 1. REDIS: Rate Limiting (máx. 3 pedidos a cada 10s por usuário)
    chave_rate = f"rate_limit:{user_id}"
    tentativas = r.incr(chave_rate)
    if tentativas == 1:
        r.expire(chave_rate, 10)  # TTL de 10 segundos

    if tentativas > 3:
        print(f"[BLOQUEADO] {user_id} excedeu o limite de requisições.")
        return

    # 2. KAFKA: Publica evento durável no tópico 'pedidos'
    evento = {"user_id": user_id, "produto": produto, "valor": valor}
    producer.send("pedidos", key=user_id, value=evento)
    producer.flush()
    print(f"[KAFKA ->] Pedido enviado: {evento}")

if __name__ == "__main__":
    pedidos_teste = [
        ("user_1", "Teclado Mecânico", 350.0),
        ("user_1", "Mouse Gamer", 180.0),
        ("user_2", "Monitor 27", 1400.0),
        ("user_1", "Mousepad", 60.0),
        ("user_1", "Headset", 290.0),  # Deve ser bloqueado pelo Redis
    ]
    for uid, prod, val in pedidos_teste:
        criar_pedido(uid, prod, val)
        time.sleep(0.5)