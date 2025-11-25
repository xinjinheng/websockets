import asyncio
from websockets.legacy.protocol import WebSocketCommonProtocol

loop = asyncio.get_event_loop()
protocol = WebSocketCommonProtocol()
print('Success')
loop.close()