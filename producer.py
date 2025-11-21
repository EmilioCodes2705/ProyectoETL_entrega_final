from kafka import KafkaProducer
import json, time, random

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def clasificar_nivel(puntaje):
    if puntaje >= 350:
        return "ALTO"
    elif puntaje >= 250:
        return "MEDIO"
    else:
        return "BAJO"

try:
    while True:
        punt_global = random.randint(100, 500)
        msg = {
            "estu_consecutivo": random.randint(1, 10000),
            "punt_global": punt_global,
            "punt_matematicas": random.randint(0, 100),
            "nivel_estudiante": clasificar_nivel(punt_global),
            "evento": "ICFES-LIVE"
        }
        producer.send("icfes_stream", msg)
        print(f"✅ Enviado: {msg}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\n⏹️ Deteniendo producer...")
finally:
    producer.close()