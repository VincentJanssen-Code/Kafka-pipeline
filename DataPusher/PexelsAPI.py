import requests
import json
import base64
import Config
import logging
from KafkaProducer import KafkaProducer
from RequestLimiter import RequestLimiter

URL = "https://api.pexels.com/v1/search?"
MAX_PAGE_SIZE = 80

class PexelsAPI:
    '''
    Handles all comunications to Pexels.
    '''
    def __init__(self,req:RequestLimiter,kafka:KafkaProducer):
        self.req = req;
        self.kafka = kafka;

    def multi_query(self,query:list[str],label:list[str],amount:int):
        '''
        Get multiple images from Pexels from multiple querries

        Args:
            query (list[str]): List of all the queries for Pexels' images
            label (list[str]): List of all the labels for each query
            amount (int): Number of Pexel's images per query 
        '''
        if(query is None or len(query) == 0 or query[0] is not str or amount is None or amount <= 0):
            logging.error("Invalid parameters in multi_query");

        for id,q in enumerate(query):
            self.query_images(q,label[id],amount)

    def query_images(self,query:str,label:str,amount:int):
        '''
        Get multiple images from one Pexels query 

        Args:
            query (str): The query for the Pexels' images
            label (str): The label for the Pexels' images
            amount (int): Number of Pexel's images
        '''
        if(query is None or query == "" or amount <= 0):
            logging.error(f"Invalid values inside GetImages q:{query} a:{amount}")

        page_curent = 1
        while(amount > MAX_PAGE_SIZE):
            self.get_images(query,label,MAX_PAGE_SIZE,page_curent);
            page_curent +=1;
            amount -= MAX_PAGE_SIZE;

        if(amount > 0):
            self.get_images(query,label,amount,page_curent)

    def get_images(self,query:str,label:str,page_size:int,curent_page:int):
        '''
        Send one query to Pexels to get one page of images

        Args:
            query (str): The query for the Pexels' images
            label (str): The label for the Pexels' images
            page_size (int): The number of images per page (max.80)
            curent_page (int): the page offset 
        '''
        
        url_search = f"{URL}query={query}&per_page=80&page={curent_page}"
        header = {"Authorization": Config.API_KEY}
        response = self.req.request_get(url_search,headers=header)

        if(response.status_code == 401):
            logging.error("The API key is invalid, might need to try again later");
            return;

        if(response.status_code == 408):
            logging.error("Time out connection, internet connection might be down");
            return;

        if(response.status_code != 200):
            logging.error(f"Unkown error {response.status_code} tring to call Pexels {url_search}");
            return;

        json_ans = json.loads(response.content.decode("utf-8"))
        for i in range(page_size):
            response_img = requests.get(json_ans["photos"][i]["src"]["small"])

            if(response_img.status_code != 200):
                logging.error(f"Unknown error {response_img.status_code} for accessing the following image {json_ans["photos"][i]["src"]["small"]}")
                return;

            kafka_data = {"image":base64.b64encode(response_img.content).decode('utf-8'),"label":label}
            self.kafka.push(kafka_data)