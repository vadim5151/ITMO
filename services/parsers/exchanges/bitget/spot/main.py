import os
import asyncio
import logging

from dotenv import load_dotenv
from database.session import get_redis_session
from database.init_redis import init_redis

from parser import BitgetParser
from configs.logging_config import setup_logging



load_dotenv()



async def main():
    setup_logging()
    try:
        client = get_redis_session(os.getenv('DB_HOST'), os.getenv('DB_PORT'))
    except:
        logging.exception('Ошибка при подключении к redis')
        exit()

    init_redis(client)
    
    try:
        bitget_parser = BitgetParser(
            url_wss="wss://ws.bitget.com/v2/ws/public",
            exchange_name= 'bitget',
            url_get_pairs="https://api.bitget.com/api/v3/market/tickers?category=spot",
            ping_delay=10,
            ping_format='ping',
            instance_number=os.getenv('NUMBER'),
        
        )
        
    except:
        logging.error(
            msg=f'Не удалось инициализировать объект класса Bitget_Parser'
        )
        return
    # bitget_parser.active = True
    await bitget_parser.start()

    
if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info('Работа парсера остановлена пользователем')
    except Exception as e:
        logging.error(f'Непредвиденная ошибка при запуске main{e}')


