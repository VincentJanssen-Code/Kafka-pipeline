import time
import requests

REST_TIME = 3600 #1h

class RequestLimiter :
    '''
    Wrapper around the request function to not hit REST API query limit
    '''
    def __init__(self,limit:int):
        self._limit = limit;
        self._last_time_stamp = time.time();
        self._request_count = 0;

    def request_get(self,request:str,headers)->requests.Response:
        '''
        Send request with pausses to not hit query limits on REST APIs. **These pauses will block the working thread** 

        Args:
            request (str): the URL to request
            header : the header for the request

        Returns:
            response (requests.Response): the response from the request
        '''
        self._request_count += 1;
        if(self._limit >= self._request_count):
            
            if(time.time()-self._last_time_stamp > REST_TIME):
                time.sleep(REST_TIME - (time.time()- self._last_time_stamp))
                self._last_time_stamp = time.time()

            self._request_count = 0;

        return requests.get(request,headers=headers)
