from kafka import KafkaProducer
from faker import Faker
import json
import uuid
import time
from datetime import datetime

# Função que detecta fraudes e salva no banco


fake = Faker()

# Configura o produtor Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = "transacoes-entrada"

clientes = []

def gerar_transacao():
    if len(clientes) < 5 or fake.boolean(chance_of_getting_true=30):
        cliente_id = str(uuid.uuid4())
        clientes.append(cliente_id)
    else:
        cliente_id = fake.random_element(clientes)

    return {
        "id_transacao": str(uuid.uuid4()),
        "id_cliente": cliente_id,
        "valor": round(fake.pyfloat(left_digits=4, right_digits=2, positive=True) * 100, 2),
        "country": fake.country(),
        "city": fake.city(),
        "hora": datetime.now().isoformat()
    }


print("🚀 Enviando transações para o Kafka a cada 3 segundos...")
while True:
    transacao = gerar_transacao()
    producer.send(topic_name, transacao)
    print(f"Enviada: {transacao}")
    time.sleep(3)
