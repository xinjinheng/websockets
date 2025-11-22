"""Message broadcast implementation with fragmentation and reassembly."""

import json
import logging
import uuid
from typing import Dict, Any, List, Optional, Set
from collections import defaultdict

logger = logging.getLogger("websockets.cluster.message_broadcast")


class MessageBroadcaster:
    """
    Message broadcaster that handles large message fragmentation and reassembly.
    
    Args:
        cluster_node: Reference to the cluster node
        max_message_size: Maximum message size before fragmentation (default: 1MB)
    """
    
    def __init__(self, cluster_node: "ClusterNode", max_message_size: int = 1024 * 1024):  # type: ignore
        self.cluster_node = cluster_node
        self.max_message_size = max_message_size
        
        # Message reassembly state
        self.reassembly_buffers: Dict[str, Dict[str, Any]] = defaultdict(dict)  # msg_id -> {"fragments": [], "total": 0, "received": 0}
        
        # Message sequence tracking
        self.message_sequences: Dict[str, int] = defaultdict(int)  # node_id -> last message sequence
    
    def fragment_message(self, message: bytes, message_type: str = "binary") -> List[Dict[str, Any]]:
        """
        Fragment a large message into smaller frames.
        
        Args:
            message: Message to fragment
            message_type: Type of message ("text" or "binary")
            
        Returns:
            List of message fragments
        """
        # Generate a unique message ID
        msg_id = str(uuid.uuid4())
        
        # Calculate number of fragments needed
        message_length = len(message)
        num_fragments = (message_length + self.max_message_size - 1) // self.max_message_size
        
        fragments = []
        
        for i in range(num_fragments):
            start = i * self.max_message_size
            end = (i + 1) * self.max_message_size
            fragment_data = message[start:end]
            
            fragment = {
                "type": "broadcast_fragment",
                "msg_id": msg_id,
                "fragment_id": i,
                "total_fragments": num_fragments,
                "message_type": message_type,
                "data": fragment_data.hex(),  # Encode binary data as hex
                "sequence": self.message_sequences[self.cluster_node.node_id] + 1
            }
            
            fragments.append(fragment)
        
        # Update message sequence
        self.message_sequences[self.cluster_node.node_id] += 1
        
        return fragments
    
    async def broadcast_message(self, message: bytes, message_type: str = "binary") -> None:
        """
        Broadcast a message to all cluster nodes.
        
        Args:
            message: Message to broadcast
            message_type: Type of message ("text" or "binary")
        """
        # Check if message needs fragmentation
        if len(message) <= self.max_message_size:
            # Send as single message
            await self.send_single_message(message, message_type)
        else:
            # Fragment and send
            fragments = self.fragment_message(message, message_type)
            await self.send_message_fragments(fragments)
    
    async def send_single_message(self, message: bytes, message_type: str = "binary") -> None:
        """
        Send a single message to all cluster nodes.
        
        Args:
            message: Message to send
            message_type: Type of message ("text" or "binary")
        """
        msg_id = str(uuid.uuid4())
        
        message_data = {
            "type": "broadcast_message",
            "msg_id": msg_id,
            "message_type": message_type,
            "data": message.hex(),
            "sequence": self.message_sequences[self.cluster_node.node_id] + 1
        }
        
        # Update message sequence
        self.message_sequences[self.cluster_node.node_id] += 1
        
        # Send to all nodes
        await self.send_to_all_nodes(message_data)
    
    async def send_message_fragments(self, fragments: List[Dict[str, Any]]) -> None:
        """
        Send message fragments to all cluster nodes.
        
        Args:
            fragments: List of message fragments
        """
        for fragment in fragments:
            await self.send_to_all_nodes(fragment)
    
    async def send_to_all_nodes(self, message_data: Dict[str, Any]) -> None:
        """
        Send a message to all cluster nodes.
        
        Args:
            message_data: Message data to send
        """
        for node_id, conn in self.cluster_node.node_connections.items():
            try:
                await conn.send(json.dumps(message_data))
            except Exception as e:
                logger.error(f"Failed to send message to node {node_id}: {e}")
    
    async def handle_broadcast_message(self, message_data: Dict[str, Any]) -> None:
        """
        Handle a broadcast message or fragment.
        
        Args:
            message_data: Message data received from another node
        """
        if message_data["type"] == "broadcast_message":
            # Handle single message
            await self.process_single_message(message_data)
        elif message_data["type"] == "broadcast_fragment":
            # Handle message fragment
            await self.process_message_fragment(message_data)
    
    async def process_single_message(self, message_data: Dict[str, Any]) -> None:
        """
        Process a single broadcast message.
        
        Args:
            message_data: Message data
        """
        msg_id = message_data["msg_id"]
        message_type = message_data["message_type"]
        data_hex = message_data["data"]
        
        # Decode the message
        message = bytes.fromhex(data_hex)
        
        logger.debug(f"Received complete broadcast message {msg_id} of type {message_type}")
        
        # TODO: Pass the message to the application layer
        await self.deliver_message(message, message_type)
    
    async def process_message_fragment(self, fragment: Dict[str, Any]) -> None:
        """
        Process a message fragment and reassemble if complete.
        
        Args:
            fragment: Message fragment data
        """
        msg_id = fragment["msg_id"]
        fragment_id = fragment["fragment_id"]
        total_fragments = fragment["total_fragments"]
        message_type = fragment["message_type"]
        data_hex = fragment["data"]
        
        # Get or create reassembly buffer
        buffer = self.reassembly_buffers[msg_id]
        
        if "total" not in buffer:
            buffer["total"] = total_fragments
            buffer["fragments"] = [None] * total_fragments
            buffer["received"] = 0
        
        # Check if fragment is already received
        if buffer["fragments"][fragment_id] is not None:
            return  # Duplicate fragment, ignore
        
        # Store the fragment
        buffer["fragments"][fragment_id] = bytes.fromhex(data_hex)
        buffer["received"] += 1
        
        logger.debug(f"Received fragment {fragment_id + 1}/{total_fragments} for message {msg_id}")
        
        # Check if all fragments are received
        if buffer["received"] == total_fragments:
            # Reassemble the message
            message = b""
            for frag_data in buffer["fragments"]:
                message += frag_data
            
            logger.debug(f"Reassembled complete message {msg_id} ({len(message)} bytes)")
            
            # Deliver the message
            await self.deliver_message(message, message_type)
            
            # Clean up the buffer
            del self.reassembly_buffers[msg_id]
    
    async def deliver_message(self, message: bytes, message_type: str) -> None:
        """
        Deliver the reassembled message to the application layer.
        
        Args:
            message: Reassembled message
            message_type: Type of message ("text" or "binary")
        """
        # TODO: Implement application layer delivery
        logger.info(f"Delivering broadcast message: {message[:50]}... ({len(message)} bytes)")
    
    def clear_reassembly_buffers(self) -> None:
        """Clear all message reassembly buffers."""
        self.reassembly_buffers.clear()
