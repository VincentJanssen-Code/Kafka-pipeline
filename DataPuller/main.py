import FileSystemDownloader
import os
from KafkaConsumer import KafkaConsumer

TOPICS= [os.environ.get('DATAPULLER_KAFKA_TOPIC',"DB")]

def main():
    '''
    Entry point for the DataPuller Python application
    '''
    kafka = KafkaConsumer();
    kafka.subsribe(TOPICS,[FileSystemDownloader.download])

if (__name__ == "__main__"):
    main()