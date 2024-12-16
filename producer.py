from google.cloud import storage
from kafka import KafkaProducer
import json
from time import sleep

producer = KafkaProducer(bootstrap_servers='localhost:9092')

topic='oppe-topic'

storage_client = storage.Client()
bucket = storage_client.bucket("22f1001797-ibd-bucket")

blob = bucket.blob('OPPE/ADANIPORTS__EQ__NSE__NSE__MINUTE.csv')

file = blob.open('r')

# file = open('ADANIPORTS__EQ__NSE__NSE__MINUTE.csv', 'r')

file.readline() 
for i in range(len(file.readlines())):
    for j in range(10):
        producer.send(topic, file.readline().encode())
    producer.flush()

    print(f"Published {i} message")
    sleep(10)

producer.close()
