import asyncio
import json
import logging
import traceback
from abc import abstractmethod

import requests
import websockets

from base.Parser import BaseParser
from base.exceptions import *



class ParserSubscribe(BaseParser):
    """Парсер для бирж, требующих подписки для получения торговых пар

    Сначала получает список доступных торговых пар, затем подписывается на них 

    Attributes:
        url_get_pairs (str): REST API URL для получения списка всех торговых пар
        ping_delay (int): Интервал между отправками ping-сообщений
        ping_format (any): Формат ping-сообщений для биржи
        symbols (dict): Отфармированный список торговых пар (тикеров) биржи
    """
    def __init__(
        self, 
        instance_number: int,
        url_wss: str, 
        exchange_name: str, 
        url_get_pairs: str, 
        ping_delay: int, 
        ping_format: any,
    ) -> None:
        super().__init__(url_wss, exchange_name, instance_number)
        self.url_get_pairs = url_get_pairs
        self.ping_delay = ping_delay
        self.ping_format = ping_format
        self.symbols = {}


    @abstractmethod
    async def process_data(self, data: dict) -> None:
        """
        Форматирует ответ от биржи и отправляет полученные данные в redis
        """
        pass


    @abstractmethod
    async def process_sub(self, data: dict) -> None:
        """
        Обрабатывает ответы на подписку/отписку
        """
        pass


    @abstractmethod
    async def process_ticker(self, data):
        """
        Обрабатывает ответ на тикеры
        """
        pass


    @abstractmethod
    def serialize_pairs(self, pairs: dict) -> list[str]:
        """
        Преобразует json-ответ от биржи в словарь тикеров
        return ['BTCUSDT', 'ETHUSDT', 'XRPUSDT', 'ETHBTC']
        """
        pass


    @abstractmethod
    def filter_pairs(self, pairs: dict) -> dict:
        """
        Филтрация сырых пар от биржи
        (Если в фильтрации нет необхдомости, то return pairs)
        """
        pass


    @abstractmethod
    async def first_subscribe_to_symbols(self, ws, batch_size=10) -> None:
        """
        Отправляет подписки на каждый тикер через ws-соединение при первом запуске
        """
        pass

    
    @abstractmethod
    async def subscribe_updating(self, ws) -> None:
        """
        Отправляет подписки на каждый тикер через ws-соединение
        """
        pass


    async def start(self):
        """
        Устанавливает соединение с биржей через WebSocket
        """
        # первое получение торговых пар
        self.fetch_market_symbols()
        while True:
            try:
                logging.info('Подключение к WebSocket')
                async with websockets.connect(self.url_wss, ping_interval=None) as ws: 
                    logging.info('Соединение установлено')
                
                    async with asyncio.TaskGroup() as tg:
                        tg.create_task(self._listen_socket(ws)) 
                        tg.create_task(self.send_ping(ws))
                        tg.create_task(self.first_subscribe_to_symbols(ws))
                        tg.create_task(self.symbols_updating()) 
                        tg.create_task(self.subscribe_updating(ws))

            except WebSocketTimeoutError:
                logging.error(f'Сервер перестал присылать данные, но не закрыл сокет корректно')
            except ConnectionClosedError:
                logging.error(f'соединение прервано')
            except Exception:
                logging.error(f'Непредвиденная ошибка {traceback.format_exc()}')


    async def _listen_socket(self, ws) -> None:
        """
        Внутренний цикл для чтения сообщений из WebSocket сокета
        """
        async for message in ws:
            # print(message)
            if message == 'pong':
                continue
            if message == 'ping' or message==self.ping_format:
                print('ping ot bitget')
           
            try:
                data = json.loads(message)
                await self.process_data(data)
            except Exception:
                logging.exception(f'Ошибка при обработке ответа сервера')
            

    async def symbols_updating(self):
        """
        Каждые 5 минут вызывает функцию get_market_symbols, для обновления словаря символов
        """
        try:
            while True:
                await asyncio.sleep(300)
                self.fetch_market_symbols()
                logging.info('Повторное обновление списка торговых пар')
        except Exception as e:
            logging.error(f'Непредвиденная ошибка в обновлении торговых пар {e}')

    
    def fetch_market_symbols(self):
        """
        Запрашивает список пар через REST API и вызывает сериализацию
        """   
        try:
            res = requests.get(self.url_get_pairs)
            res.raise_for_status()
            
            pairs = self.filter_pairs(res.json())
            current_tokens = self.serialize_pairs(pairs)
            logging.info(f'После фильтрации отсалось: {len(current_tokens)}')
            
            for symbol in current_tokens:
                if symbol not in self.symbols:
                    self.symbols[symbol] = {'trading': True, 'sub': False}
    
            for symbol in self.symbols:
                if symbol not in current_tokens:
                    self.symbols[symbol]['trading'] = False

            if not self.symbols:
                logging.error('Получен пустой список торговых пар')
            else:
                logging.info('Список торговых пар был получен')     
        except RequestError:
            logging.exception('Сетевая ошибка REST API')

    
    async def send_ping(self, ws) -> None:
        """
        Отправляет ping-сообщения с интервалов в ping_delay
        """
        logging.info('Запущена отправка ping-сообщений')
        try:
            while True:
                await asyncio.sleep(self.ping_delay)
                await ws.send(self.ping_format)
                logging.info('Отправлен ping')
        except SendPingError:
            logging.warning(f'Ошибка при отправке ping-сообщения')


    

