import redis
from redis.client import Redis



def get_redis_session(host:str, port:int) -> Redis:
    """
    
    """
    client = redis.Redis(host=host, port=port, decode_responses=True)
    return client


