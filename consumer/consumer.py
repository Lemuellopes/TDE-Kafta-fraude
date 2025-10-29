from kafka import KafkaConsumer
import json
import psycopg2
from datetime import datetime, timedelta

# Função que gera transações aleatórias para o Kafka


# ==============================
# CONFIGURAÇÕES DO BANCO DE DADOS
# ==============================
conn = psycopg2.connect(
    host="localhost",
    database="tde_db",
    user="tde",
    password="tde_pass"
)
cursor = conn.cursor()

# ==============================
# CONFIGURAÇÕES DO CONSUMER
# ==============================
consumer = KafkaConsumer(
    'transacoes-entrada',  # Mesmo tópico do producer
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='grupo-consumidor-tde',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("\n🟢 Consumer conectado! Aguardando mensagens...\n")

# ==============================
# FUNÇÃO DE INSERÇÃO NO BANCO
# ==============================
def salvar_transacao(transacao, alerta=None):
    cursor.execute("""
        INSERT INTO transacoes (id_transacao, id_cliente, valor, country, city, hora, fraude, motivos, raw)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        transacao["id_transacao"],
        transacao["id_cliente"],
        transacao["valor"],
        transacao["country"],
        transacao["city"],
        transacao["hora"],
        bool(alerta),           # true se houver fraude
        alerta if alerta else None,
        json.dumps(transacao)   # guarda a transação completa
    ))
    conn.commit()


# ==============================
# REGRAS DE DETECÇÃO DE FRAUDE
# ==============================
def detectar_fraude(transacao):
    alertas = []
    id_cliente = transacao["id_cliente"]
    valor = transacao["valor"]
    cidade = transacao["city"]
    hora_atual = datetime.fromisoformat(transacao["hora"])

    # ALTO_VALOR
    if valor >= 10000:
        alertas.append("ALTO_VALOR")

    # TEMPO_60s
    cursor.execute("""
        SELECT COUNT(*) FROM transacoes
        WHERE id_cliente = %s
        AND hora >= %s
    """, (id_cliente, hora_atual - timedelta(seconds=60)))
    qtd_ultimas = cursor.fetchone()[0]
    if qtd_ultimas >= 3:
        alertas.append("TEMPO_60s")

    # GEO_10m
    cursor.execute("""
        SELECT DISTINCT city FROM transacoes
        WHERE id_cliente = %s
        AND hora >= %s
    """, (id_cliente, hora_atual - timedelta(minutes=10)))
    cidades = [row[0] for row in cursor.fetchall()]
    if cidade not in cidades and len(cidades) >= 1:
        alertas.append("GEO_10m")

    return ", ".join(alertas) if alertas else None


    # 3️⃣ Regra GEO_10m — cidades diferentes em 10 min
    cursor.execute("""
        SELECT DISTINCT city FROM transacoes
        WHERE id_cliente = %s
        AND hora >= %s
    """, (id_cliente, hora_atual - timedelta(minutes=10)))
    cidades = [row[0] for row in cursor.fetchall()]
    if cidade not in cidades and len(cidades) >= 1:
        alerta = "GEO_10m"

    return alerta

# ==============================
# LOOP PRINCIPAL
# ==============================
for msg in consumer:
    transacao = msg.value
    alerta = detectar_fraude(transacao)
    salvar_transacao(transacao, alerta)

    if alerta:
        print(f"🚨 FRAUDE DETECTADA ({alerta}): {transacao}")
    else:
        print(f"✅ Transação normal: {transacao}")
