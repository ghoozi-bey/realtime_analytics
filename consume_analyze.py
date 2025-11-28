from confluent_kafka import Consumer, KafkaError
import json
import pandas as pd

# Configuration du consommateur Kafka
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'analytics_group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['user_events'])

# DataFrame pour stocker les événements
df = pd.DataFrame(columns=['user_id', 'action'])

print("Lecture et analyse des événements en temps réel...")

try:
    while True:
        msg = consumer.poll(1.0)  # attendre 1 seconde pour un message
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Erreur: {msg.error()}")
                break

        # Convertir le message JSON en dictionnaire
        event = json.loads(msg.value().decode('utf-8'))
        df = pd.concat([df, pd.DataFrame([event])], ignore_index=True)

        # Afficher un résumé simple
        print("Résumé des actions par utilisateur :")
        print(df.groupby('user_id')['action'].value_counts().unstack(fill_value=0))
        print("-" * 50)

except KeyboardInterrupt:
    print("Consommation arrêtée.")

finally:
    consumer.close()
