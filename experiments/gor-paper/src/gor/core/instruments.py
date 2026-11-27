"""Explicit isolated Binance spot instrument scope; no discovery or order transport."""
from types import MappingProxyType

INSTRUMENTS = MappingProxyType({'BTCUSDT': ('BTC', 'USDT'), 'RLCUSDT': ('RLC', 'USDT')})

def instrument(symbol='BTCUSDT'):
    if type(symbol) is not str or symbol not in INSTRUMENTS:
        raise ValueError('UNSUPPORTED_PAPER_INSTRUMENT')
    base,quote=INSTRUMENTS[symbol]
    return dict(venue='binance',symbol=symbol,instrument_type='spot',base_asset=base,quote_asset=quote)

def stream_url(symbol='BTCUSDT'):
    instrument(symbol)
    return 'wss://data-stream.binance.vision/ws/'+symbol.lower()+'@depth@100ms'

def symbol_from_url(url):
    if type(url) is not str:
        raise ValueError('UNSUPPORTED_STREAM_URL')
    matches=[symbol for symbol in INSTRUMENTS if url==stream_url(symbol)]
    if len(matches)!=1:
        raise ValueError('UNSUPPORTED_STREAM_URL')
    return matches[0]

def stream_version(symbol='BTCUSDT'):
    instrument(symbol)
    return 'binance-stream-0.1.0' if symbol=='BTCUSDT' else 'binance-stream-rlc-0.1.0'
