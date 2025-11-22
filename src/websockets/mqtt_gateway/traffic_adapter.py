"""Traffic adaptation mechanism for protocol conversion."""

import asyncio
import json
import logging
from typing import Dict, Any, List

logger = logging.getLogger("websockets.mqtt_gateway.traffic_adapter")


class TrafficAdapter:
    """
    Traffic adaptation mechanism that handles:
    1. Merging high-frequency small WebSocket messages into MQTT batch messages
    2. Splitting large MQTT messages into WebSocket fragment messages
    """
    
    def __init__(self):
        # Configuration
        self.batch_timeout = 0.1  # 100ms batch timeout
        self.max_batch_size = 1024 * 1024  # 1MB max batch size
        self.max_ws_fragment_size = 1024 * 1024  # 1MB max WebSocket fragment size
        self.fragment_send_delay = 0.01  # 10ms delay between fragments
        self.max_mqtt_message_size = 10 * 1024 * 1024  # 10MB max MQTT message size for splitting
        
        # WebSocket to MQTT batching
        self.ws_batches: Dict[str, List[Dict[str, Any]]] = {}  # session_id -> list of messages
        self.batch_timers: Dict[str, asyncio.TimerHandle] = {}  # session_id -> timer
    
    async def adapt_ws_to_mqtt(self, mqtt_msgs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Adapt WebSocket to MQTT traffic by merging high-frequency small messages.
        
        Args:
            mqtt_msgs: List of MQTT messages to adapt
            
        Returns:
            Adapted list of MQTT messages
        """
        adapted_msgs = []
        
        for mqtt_msg in mqtt_msgs:
            # For now, just return messages as-is (batch processing to be implemented)
            # TODO: Implement proper batching logic
            adapted_msgs.append(mqtt_msg)
        
        return adapted_msgs
    
    async def adapt_mqtt_to_ws(self, ws_msgs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Adapt MQTT to WebSocket traffic by splitting large messages.
        
        Args:
            ws_msgs: List of WebSocket messages to adapt
            
        Returns:
            Adapted list of WebSocket messages
        """
        adapted_msgs = []
        
        for ws_msg in ws_msgs:
            message = ws_msg["message"]
            session_ids = ws_msg["session_ids"]
            
            # Convert message to JSON string to check size
            msg_json = json.dumps(message)
            msg_size = len(msg_json)
            
            if msg_size <= self.max_ws_fragment_size:
                # Message is small enough, send as-is
                adapted_msgs.append(ws_msg)
            else:
                # Message is too large, split into fragments
                fragments = await self._split_message(message, msg_json, msg_size)
                
                # Create fragment messages
                for fragment in fragments:
                    adapted_msg = {
                        "session_ids": session_ids,
                        "message": fragment
                    }
                    adapted_msgs.append(adapted_msg)
        
        return adapted_msgs
    
    async def _split_message(self, message: Dict[str, Any], msg_json: str, msg_size: int) -> List[Dict[str, Any]]:
        """
        Split a large message into fragments.
        
        Args:
            message: Original message
            msg_json: JSON string of the message
            msg_size: Size of the JSON string
            
        Returns:
            List of fragment messages
        """
        fragments = []
        
        # Generate a unique message ID for fragment reassembly
        import uuid
        msg_id = str(uuid.uuid4())
        
        # Calculate number of fragments
        num_fragments = (msg_size + self.max_ws_fragment_size - 1) // self.max_ws_fragment_size
        
        for i in range(num_fragments):
            start = i * self.max_ws_fragment_size
            end = (i + 1) * self.max_ws_fragment_size
            fragment_data = msg_json[start:end]
            
            fragment = {
                "type": "fragment",
                "msg_id": msg_id,
                "fragment_num": i + 1,
                "total_fragments": num_fragments,
                "data": fragment_data,
                "is_last": (i + 1) == num_fragments
            }
            
            fragments.append(fragment)
        
        logger.info(f"Split message into {num_fragments} fragments (msg_id: {msg_id})")
        return fragments
    
    async def _merge_batch(self, session_id: str) -> None:
        """
        Merge messages in batch and send as single MQTT message.
        """
        if session_id not in self.ws_batches:
            return
        
        # Get batch messages
        batch = self.ws_batches[session_id]
        if not batch:
            return
        
        # Merge messages into a single batch message
        batch_msg = {
            "type": "batch",
            "messages": batch
        }
        
        # Convert to JSON and check size
        batch_json = json.dumps(batch_msg)
        
        if len(batch_json) > self.max_batch_size:
            # Batch is too large, split into multiple batches
            # TODO: Implement batch splitting
            logger.warning(f"Batch size exceeds limit: {len(batch_json)} bytes")
        
        # TODO: Send merged batch message
        
        # Clear batch and timer
        del self.ws_batches[session_id]
        if session_id in self.batch_timers:
            self.batch_timers[session_id].cancel()
            del self.batch_timers[session_id]
        
        logger.info(f"Merged {len(batch)} messages into batch (session: {session_id})")
    
    async def _add_to_batch(self, session_id: str, mqtt_msg: Dict[str, Any]) -> None:
        """
        Add message to batch and start timer if needed.
        """
        # Initialize batch if needed
        if session_id not in self.ws_batches:
            self.ws_batches[session_id] = []
        
        # Add message to batch
        self.ws_batches[session_id].append(mqtt_msg)
        
        # Restart timer if already running
        if session_id in self.batch_timers:
            self.batch_timers[session_id].cancel()
        
        # Start new timer
        loop = asyncio.get_event_loop()
        self.batch_timers[session_id] = loop.call_later(
            self.batch_timeout,
            lambda: asyncio.create_task(self._merge_batch(session_id))
        )
    
    def set_batch_timeout(self, timeout: float) -> None:
        """Set batch timeout."""
        self.batch_timeout = timeout
    
    def set_max_batch_size(self, size: int) -> None:
        """Set maximum batch size."""
        self.max_batch_size = size
    
    def set_max_ws_fragment_size(self, size: int) -> None:
        """Set maximum WebSocket fragment size."""
        self.max_ws_fragment_size = size
    
    def set_fragment_send_delay(self, delay: float) -> None:
        """Set fragment send delay."""
        self.fragment_send_delay = delay
