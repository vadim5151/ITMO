# функция инциализирует все что должно быть, должна обращаться в redis и создовать их ключи
import redis
from redis.client import Redis



def init_redis(client:Redis) -> None:
    client.set('active_parser', 1)
