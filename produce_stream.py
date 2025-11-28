from confluent_kafka import Producer
import json
import time
import random

# Configuration du producteur Kafka
conf = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(conf)

# Liste d’actions possibles
actions = ['login', 'logout', 'click', 'view_page', 'purchase']

# Simulation de 10 utilisateurs
user_ids = list(range(1, 11))

print("Envoi des événements utilisateurs en temps réel...")

try:
    while True:
        user_id = random.choice(user_ids)
        action = random.choice(actions)
        event = {"user_id": user_id, "action": action}

        # Envoyer l'événement au topic 'user_events'
        producer.produce('user_events', json.dumps(event).encode('utf-8'))
        producer.flush()

        print(f"Événement envoyé : {event}")

        # Pause entre 0.5 et 2 secondes pour simuler le temps réel
        time.sleep(random.uniform(0.5, 2.0))

except KeyboardInterrupt:
    print("Simulation arrêtée.")
