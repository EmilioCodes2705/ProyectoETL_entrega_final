from kafka import KafkaConsumer
import json
import asyncio
import websockets

consumer = KafkaConsumer(
    "icfes_stream",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="icfes_dashboard_group"
)

async def send_to_websocket():
    uri = "ws://localhost:8765"
    
    while True:
        try:
            async with websockets.connect(uri) as websocket:
                print("✅ Conectado al WebSocket Server")
                
                for msg in consumer:
                    try:
                        data = json.dumps(msg.value)
                        await websocket.send(data)
                        print(f"📤 Enviado a WebSocket: {msg.value}")
                        await asyncio.sleep(0.01)
                    except Exception as e:
                        print(f"❌ Error enviando mensaje: {e}")
                        break
                        
        except Exception as e:
            print(f"⚠️ Error de conexión: {e}")
            print("🔄 Reintentando en 5 segundos...")
            await asyncio.sleep(5)

if __name__ == "__main__":
    print("🎯 Consumer iniciado. Esperando mensajes de Kafka...")
    asyncio.run(send_to_websocket())