from alpaca.data import StockHistoricalDataClient
from alpaca.data.requests import StockLatestTradeRequest, StockTradesRequest
from alpaca.data.timeframe import TimeFrame

import os
from dotenv import load_dotenv
from datetime import datetime, timedelta, timezone

#   websocket-based trades data
import asyncio
import websockets
import json
import logging
from datetime import datetime, timezone

class TradingData:
    def __init__(self):
        load_dotenv()
        self.ALPACA_API_KEY = os.getenv("ALPACA_API_KEY")
        self.ALPACA_API_SECRET = os.getenv("ALPACA_API_SECRET")
        self.ALPACA_API_ENDPOINT = os.getenv("ALPACA_API_ENDPOINT")
        self.equities_client = StockHistoricalDataClient(self.ALPACA_API_KEY, self.ALPACA_API_SECRET)

    def print_stock_status(self, symbols):
        request = StockLatestTradeRequest(symbol_or_symbols=symbols)
        trades = self.equities_client.get_stock_latest_trade(request)
        print(trades)
        for symbol, trade in trades.items():
            print(f"Symbol: {symbol}, Price: {trade.price}, Timestamp: {trade.timestamp}")
    
    def get_last_n_trades(self, symbol, n):
        days_back = (n // 100) + 1  # Calculate how many days back we need to go to get n trades
        request = StockTradesRequest(
            symbol_or_symbols=symbol,
            start=datetime.now(timezone.utc) - timedelta(days=days_back),  # go back far enough
            limit=n
        )

        trades = self.equities_client.get_stock_trades(request)
        return trades
    
    #default is crypto feed becuase of 24-7 availability
    async def stream_trades(self, symbols, feed="crypto"):
        """
        feed options:
            "crypto"  - 24/7, free, use BTC/USD ETH/USD etc
            "iex"     - equities, market hours only, free
            "sip"     - equities + options + extended hours, paid
        """

        logging.basicConfig(
            filename=f"trades_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log",
            level=logging.INFO,
            format="%(asctime)s %(message)s"
        )
        logger = logging.getLogger("trades")
        console = logging.StreamHandler()
        console.setLevel(logging.INFO)
        logger.addHandler(console)

        uri_map = {
            "crypto": "wss://stream.data.alpaca.markets/v1beta3/crypto/us",
            "iex":    "wss://stream.data.alpaca.markets/v2/iex",
            "sip":    "wss://stream.data.alpaca.markets/v2/sip",
        }
        uri = uri_map.get(feed)
        if not uri:
            raise ValueError(f"Unknown feed '{feed}'. Choose from: {list(uri_map.keys())}")

        """
        Sometimes websocket connections can fail/drop.

        Because of this lets add a reconnect loop with a delay.
        """

        while True:
            try:
                async with websockets.connect(uri) as ws:
                    # step 1: wait for connected confirmation
                    connected = await ws.recv()
                    logger.info(f"CONNECTED: {json.loads(connected)}")

                    # step 2: authenticate
                    await ws.send(json.dumps({
                        "action": "auth",
                        "key": self.ALPACA_API_KEY,
                        "secret": self.ALPACA_API_SECRET
                    }))

                    # step 3: wait for auth confirmation
                    auth_response = await ws.recv()
                    auth_data = json.loads(auth_response)
                    logger.info(f"AUTH RESPONSE: {auth_data}")

                    # Add this to check connection error:
                    if auth_data[0].get("T") == "error" or auth_data[0].get("msg") != "authenticated":
                        raise ConnectionError(f"Auth failed: {auth_data}")

                    # step 4: subscribe
                    await ws.send(json.dumps({
                        "action": "subscribe",
                        "trades": symbols
                    }))

                    # step 5: wait for subscription confirmation
                    sub_response = await ws.recv()
                    logger.info(f"SUBSCRIPTION RESPONSE: {json.loads(sub_response)}")

                    # now stream
                    async for message in ws:
                        data = json.loads(message)
                        for event in data:
                            if event.get("T") == "t":
                                log_line = (
                                    f"TRADE | "
                                    f"Feed: {feed.upper()} | "
                                    f"Symbol: {event['S']} | "
                                    f"Price: {event['p']} | "
                                    f"Size: {event['s']} | "
                                    f"Exchange: {event.get('x', 'N/A')} | "
                                    f"Conditions: {event.get('c', [])} | "
                                    f"Timestamp: {event['t']}"
                                )
                                logger.info(log_line)

                            elif event.get("T") == "error":
                                logger.error(f"ERROR | {event}")
            except (websockets.exceptions.ConnectionClosed, Exception) as e:
                logger.warning(f"Connection lost: {e}. Reconnecting in 5s...")
                await asyncio.sleep(5)

