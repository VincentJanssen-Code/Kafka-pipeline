import base64
import logging

def download(data:dict[str,str], id:int):
    '''
    Download the image from Kafka

    Args:
        data(dict[str,str]) : the Kafka event that containts the label under the 'label' key and the image under the 'image' key
        id(int) : an id to creat unique file names

    '''
    with open(f"Data/{id}_{data["label"]}.jpg",'wb') as file:
                    file.write(base64.b64decode(data["image"]));
                    logging.info(f"Image downloaded {id}")