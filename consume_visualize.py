from confluent_kafka import Consumer, KafkaError
import json
import pandas as pd
import matplotlib.pyplot as plt
from collections import Counter

# Configuration du consommateur Kafka
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'analytics_visual_group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['user_events'])

# Stockage des événements
events = []

plt.ion()  # mode interactif pour mise à jour graphique
fig, ax = plt.subplots()

print("Lecture et visualisation des événements en temps réel...")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Erreur: {msg.error()}")
                break

        # Ajouter l'événement à la liste
        event = json.loads(msg.value().decode('utf-8'))
        events.append(event)

        # Compter le nombre d'actions
        action_counts = Counter([e['action'] for e in events])

        # Effacer le graphique précédent
        ax.clear()

        # Créer un graphique à barres
        ax.bar(action_counts.keys(), action_counts.values(), color='skyblue')
        ax.set_title("Nombre d'actions par type en temps réel")
        ax.set_ylabel("Nombre d'événements")
        ax.set_xlabel("Actions")

        # Afficher le graphique
        plt.pause(0.5)

except KeyboardInterrupt:
    print("Visualisation arrêtée.")

finally:
    consumer.close()
