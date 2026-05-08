import trading_data as td
import asyncio

TradingData = td.TradingData()

asyncio.run(TradingData.stream_trades(["BTC/USD"], feed="crypto"))