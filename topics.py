from kafka.admin import KafkaAdminClient, NewTopic

# Conexión a Kafka local
admin = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id='icfes_admin'
)

# Lista de tópicos a crear
topics = [
    NewTopic(name="icfes_stream", num_partitions=1, replication_factor=1),
    NewTopic(name="icfes_dashboard", num_partitions=1, replication_factor=1),
    NewTopic(name="icfes_resultados", num_partitions=1, replication_factor=1)
]

try:
    admin.create_topics(new_topics=topics, validate_only=False)
    print("Tópicos creados correctamente")
except Exception as e:
    print(f"⚠️ Error creando tópicos: {e}")

print("Tópicos existentes:")
print(admin.list_topics())