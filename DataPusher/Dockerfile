FROM python:3.13

COPY DataPusher.py Config.py KafkaProducer.py PexelsAPI.py RequestLimiter.py ./
RUN pip install confluent_kafka requests  
CMD ["python","./DataPusher.py"]
