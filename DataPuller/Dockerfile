FROM python:3.13

COPY main.py FileSystemDownloader.py KafkaConsumer.py ./
RUN pip install confluent_kafka requests  
RUN mkdir Data
CMD ["python","./main.py"]
