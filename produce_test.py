from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers='localhost:9092')
producer.send('user_events', b'{"user_id": 1, "action": "login"}')
producer.flush()
print("Message envoyé avec succès !")
