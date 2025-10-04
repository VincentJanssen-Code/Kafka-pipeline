import json
import logging
import time
from typing import Callable
import os
from confluent_kafka import Consumer

KAFKA_CONFIG = {'bootstrap.servers': os.environ.get('DATAPULLER_KAFKA_SERVER','kafka:9092'),"group.id":os.environ.get('DATAPULLER_KAFKA_GROUP',"database"),"auto.offset.reset":"earliest"}

REST_TIME = 1;

class KafkaConsumer:
    '''
    Class that handles the push of data to Kafka
    '''
    def __init__(self):
        self._consumer = Consumer(KAFKA_CONFIG);
        self._count = 0

    def subsribe(self,topics:list[str],callback:list[Callable[[dict[str,str],int],None]]):
        '''
        Waits for Kafka events and executes all the callback functions for all events. **This function will block the curent thread**!!

        Args:
            topics (list[str]): List of all the topics 'KafkaConsumer' should look out for
            callback (list[Callable[[dict[str,str],int],None]]) : Callback functions to handle each event from Kafka.
        '''   
        self._consumer.subscribe(topics)
        
        try:
            while True:
                time.sleep(REST_TIME)
                msg = self._consumer.poll(1);

                if msg is None:
                    continue;
                if msg.error():
                    logging.error(f"Kafka Subscribe ERROR: {msg.error()}")
                    continue;

                json_data = json.loads(msg.value().decode("utf-8"))

                for call in callback:
                    call(json_data,self._count)
                
                logging.info(f"Kafka SUCESS : {self._count}_{json_data["label"]}.jpg")
                self._count += 1;

        except KeyboardInterrupt:
            logging.warning("Kafka subscriber was manually stopped")
        finally: 
            self._consumer.close()
