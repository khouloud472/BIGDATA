from kafka import KafkaConsumer
from hdfs import InsecureClient
import json

consumer = KafkaConsumer(
    "news",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

hdfs = InsecureClient("http://192.168.168.113:50070", user="cloudera")

for msg in consumer:
    event = msg.value
    print("Saving:", event)

    hdfs.write(
        "/user/cloudera/news_kafka.json",
        data=json.dumps(event) + "\n",
        overwrite=False,
        append=True
    )
