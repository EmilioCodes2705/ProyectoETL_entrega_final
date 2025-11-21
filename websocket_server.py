import asyncio
import websockets
import json

connected_clients = set()

async def handler(websocket):
    """Handler para clientes conectados"""
    connected_clients.add(websocket)
    print(f"✅ Cliente conectado. Total: {len(connected_clients)}")
    
    try:
        async for message in websocket:
            print(f"📥 Recibido: {message[:100]}...")  # Mostrar solo primeros 100 caracteres
            
            # BROADCAST: Reenviar el mensaje a TODOS los demás clientes
            await broadcast(message, sender=websocket)
            
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        connected_clients.remove(websocket)
        print(f"❌ Cliente desconectado. Total: {len(connected_clients)}")

async def broadcast(message, sender=None):
    """Envía mensaje a todos los clientes EXCEPTO al que lo envió"""
    if connected_clients:
        # Filtrar el cliente que envió el mensaje (consumer)
        recipients = [client for client in connected_clients if client != sender]
        
        if recipients:
            print(f"📤 Broadcasting a {len(recipients)} cliente(s)")
            
            disconnected = set()
            for client in recipients:
                try:
                    await client.send(message)
                except:
                    disconnected.add(client)
            
            # Limpiar clientes desconectados
            for client in disconnected:
                connected_clients.discard(client)

async def main():
    async with websockets.serve(handler, "0.0.0.0", 8765):
        print("🚀 Servidor WebSocket activo en ws://localhost:8765")
        print("📡 Modo: BROADCAST (reenvía mensajes a todos los clientes)")
        await asyncio.Future()  # Mantener corriendo indefinidamente

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n⏹️ Servidor detenido")