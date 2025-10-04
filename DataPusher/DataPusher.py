from RequestLimiter import RequestLimiter
from PexelsAPI import PexelsAPI;
from KafkaProducer import KafkaProducer as Kafka;

HOUR_LIMIT = 200
SEARCH_AMOUNT = 100
QUERY_LIST = ["person","child","car"]
LABEL_LIST = ["Person","Person","NonPerson"]



def main():
    '''
    Entry point to the DataPusher Python Applicaiton
    '''
    kafka = Kafka()
    req = RequestLimiter(HOUR_LIMIT);
    api = PexelsAPI(req,kafka);
    api.multi_query(QUERY_LIST,LABEL_LIST,SEARCH_AMOUNT);

if (__name__ == "__main__"):
    main()