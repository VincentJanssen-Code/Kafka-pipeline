import json
import os
import logging
from confluent_kafka import Producer 

KAFKA_CONFIG = {'bootstrap.servers': os.environ.get('DATAPUSHER_KAFKA_SERVER','kafka:9092')}
TOPIC = os.environ.get('DATAPUSHER_KAFKA_TOPIC',"DB")

class KafkaProducer:
    '''
    Handle the pushing of data into Kafka
    '''
    def __init__(self):
        self._producer = Producer(KAFKA_CONFIG)

    def _on_push(self, err, msg):
        '''
        Private methode that is called when a KafkaProduce attempt to push data. Mainly logging
        '''
        if err:
            logging.error(f"Kafka push FAILED with following error {err}")
            return
        
        logging.info(f"Kafka push SUCESSFUL to topic : {msg.topic()} | partition : {msg.partition()}|")

    def push(self,data:dict[str,str]):
        '''
        Push new data to Kafka

        Args:
            data (dict[str,str]): the data to push to Kafka. It must contain an image and label key/value pair.
        '''
        if(data is None):
            logging.error("Empty data please give value to push to Kafka")
            return;

        try:
            assert isinstance(data["image"],str);
            assert (data["label"] == "Person" or data["label"] == "NonPerson");
        except KeyError:
            logging.error("Data does not contain valid keys 'image' or/and 'label'")
            return;
        except AssertionError:
            logging.error(f"Data had invalid values| {data} of types img:{type(data['image'])} and label:{type(data['label'])}");
            return;

        clean_data = {

            "image" : data["image"],
            "label" : data["label"]

        }
        kafka_data = json.dumps(clean_data).encode("utf-8")

        self._producer.produce(topic=TOPIC,value=kafka_data,callback=self._on_push)
        self._producer.flush()
