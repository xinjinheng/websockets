import asyncio
import pdb
from websockets.legacy.protocol import WebSocketCommonProtocol

# Create an event loop
loop = asyncio.get_event_loop()

# Try to initialize WebSocketCommonProtocol with debugger
try:
    pdb.set_trace()
    protocol = WebSocketCommonProtocol(
        logger=None,
        ping_interval=20,
        ping_timeout=20,
        close_timeout=10,
        max_size=2**20,
        max_queue=2**5,
        read_limit=2**16,
        write_limit=2**16,
    )
    print("WebSocketCommonProtocol initialized successfully")
except Exception as e:
    print(f"Error initializing WebSocketCommonProtocol: {e}")
    import traceback
    traceback.print_exc()

# Close the event loop
loop.close()