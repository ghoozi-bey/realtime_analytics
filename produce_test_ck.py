from confluent_kafka import Producer
import json

# Configuration du producteur Kafka
conf = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(conf)

# Message à envoyer
message = {"user_id": 1, "action": "login"}
producer.produce('user_events', json.dumps(message).encode('utf-8'))
producer.flush()

print("Message envoyé avec succès via confluent-kafka !")
