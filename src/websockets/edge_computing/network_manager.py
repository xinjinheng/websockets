"""Network manager for edge computing P2P network."""

import logging
import uuid
import asyncio
import json
from typing import Dict, Any, List, Optional, Set
from dataclasses import dataclass
from datetime import datetime

logger = logging.getLogger("websockets.edge_computing.network_manager")


@dataclass
class NodeInfo:
    """Edge node information."""
    node_id: str
    name: str
    location: Dict[str, float]
    endpoint: str
    status: str
    last_seen: float
    load: float


class NetworkManager:
    """
    Network manager that:
    1. Handles P2P network discovery
    2. Manages node connections
    3. Optimizes network topology based on location and quality
    4. Supports direct P2P communication and cloud relay
    """
    
    def __init__(self, edge_node):
        self.edge_node = edge_node
        self.node_id = edge_node.node_id
        self.nodes: Dict[str, NodeInfo] = {}  # node_id -> NodeInfo
        self.connections: Dict[str, Any] = {}  # node_id -> WebSocket connection
        self.discovery_interval = 60  # seconds
        self.ping_interval = 30  # seconds
        self.node_timeout = 120  # seconds
        self.max_connections = 10
        self.topology_optimization_interval = 300  # 5 minutes
    
    async def start(self) -> None:
        """
        Start the network manager.
        """
        logger.info(f"Starting network manager for node: {self.node_id}")
        
        # Start discovery loop
        asyncio.create_task(self._discovery_loop())
        
        # Start ping loop to maintain connections
        asyncio.create_task(self._ping_loop())
        
        # Start topology optimization loop
        asyncio.create_task(self._topology_optimization_loop())
    
    async def _discovery_loop(self) -> None:
        """
        Periodically discover other edge nodes.
        """
        while True:
            await asyncio.sleep(self.discovery_interval)
            
            try:
                # Discover nodes via cloud
                await self._discover_nodes_via_cloud()
                
                # Discover nodes via local network (multicast)
                await self._discover_nodes_via_multicast()
                
            except Exception as e:
                logger.error(f"Node discovery failed: {e}")
    
    async def _discover_nodes_via_cloud(self) -> None:
        """
        Discover nodes through the cloud server.
        """
        await self.edge_node._send_cloud_message({
            "type": "discover_nodes",
            "node_id": self.node_id,
            "timestamp": datetime.now().isoformat()
        })
    
    async def _discover_nodes_via_multicast(self) -> None:
        """
        Discover nodes through local network multicast.
        """
        # TODO: Implement multicast discovery
        pass
    
    async def _ping_loop(self) -> None:
        """
        Periodically ping connected nodes to maintain connections.
        """
        while True:
            await asyncio.sleep(self.ping_interval)
            
            for node_id, conn in list(self.connections.items()):
                try:
                    await conn.send(json.dumps({
                        "type": "ping",
                        "from": self.node_id,
                        "timestamp": datetime.now().isoformat()
                    }))
                except Exception as e:
                    logger.error(f"Failed to ping node {node_id}: {e}")
                    await self._disconnect_node(node_id)
    
    async def _topology_optimization_loop(self) -> None:
        """
        Periodically optimize network topology.
        """
        while True:
            await asyncio.sleep(self.topology_optimization_interval)
            
            try:
                await self._optimize_topology()
            except Exception as e:
                logger.error(f"Topology optimization failed: {e}")
    
    async def _optimize_topology(self) -> None:
        """
        Optimize network topology based on node location and load.
        """
        if not self.nodes:
            return
        
        # Get current node's location
        current_location = self.edge_node.location
        
        # Sort nodes by distance and load
        sorted_nodes = sorted(
            self.nodes.values(),
            key=lambda x: self._calculate_distance(current_location, x.location) + x.load * 100
        )
        
        # Keep only the closest and least loaded nodes
        desired_nodes = sorted_nodes[:self.max_connections]
        desired_node_ids = {node.node_id for node in desired_nodes}
        
        # Disconnect from nodes not in desired list
        for node_id in list(self.connections.keys()):
            if node_id not in desired_node_ids:
                await self._disconnect_node(node_id)
        
        # Connect to new desired nodes
        for node in desired_nodes:
            if node.node_id not in self.connections and node.node_id != self.node_id:
                await self._connect_to_node(node)
    
    def _calculate_distance(self, loc1: Dict[str, float], loc2: Dict[str, float]) -> float:
        """
        Calculate approximate distance between two locations (Haversine formula).
        
        Args:
            loc1: First location {"lat": float, "lon": float}
            loc2: Second location {"lat": float, "lon": float}
            
        Returns:
            Approximate distance in kilometers
        """
        import math
        
        lat1 = math.radians(loc1["lat"])
        lon1 = math.radians(loc1["lon"])
        lat2 = math.radians(loc2["lat"])
        lon2 = math.radians(loc2["lon"])
        
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        
        a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
        c = 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))
        
        return 6371 * c  # Earth radius in km
    
    async def _connect_to_node(self, node_info: NodeInfo) -> None:
        """
        Connect to another edge node.
        
        Args:
            node_info: Node information
        """
        import websockets
        
        try:
            conn = await websockets.connect(node_info.endpoint)
            self.connections[node_info.node_id] = conn
            
            # Send hello message
            await conn.send(json.dumps({
                "type": "hello",
                "node_id": self.node_id,
                "name": self.edge_node.name,
                "location": self.edge_node.location,
                "endpoint": "ws://localhost:0",  # TODO: Get actual endpoint
                "timestamp": datetime.now().isoformat()
            }))
            
            # Start message listener
            asyncio.create_task(self._node_message_listener(node_info.node_id, conn))
            
            logger.info(f"Connected to node: {node_info.node_id} at {node_info.endpoint}")
            
        except Exception as e:
            logger.error(f"Failed to connect to node {node_info.node_id}: {e}")
    
    async def _node_message_listener(self, node_id: str, conn: Any) -> None:
        """
        Listen for messages from a connected node.
        
        Args:
            node_id: Node ID
            conn: WebSocket connection
        """
        try:
            async for message in conn:
                await self._handle_node_message(node_id, message)
        except Exception as e:
            logger.error(f"Node message listener error for {node_id}: {e}")
            await self._disconnect_node(node_id)
    
    async def _handle_node_message(self, node_id: str, message: str) -> None:
        """
        Handle a message from a connected node.
        
        Args:
            node_id: Node ID
            message: Message string
        """
        try:
            data = json.loads(message)
            
            if data["type"] == "hello":
                await self._handle_hello_message(node_id, data)
            elif data["type"] == "ping":
                await self._handle_ping_message(node_id, data)
            elif data["type"] == "pong":
                await self._handle_pong_message(node_id, data)
            elif data["type"] == "task":
                await self.edge_node._handle_task(data)
            elif data["type"] == "task_result":
                await self._handle_task_result(data)
            
        except Exception as e:
            logger.error(f"Failed to handle node message from {node_id}: {e}")
    
    async def _handle_hello_message(self, node_id: str, data: Dict[str, Any]) -> None:
        """
        Handle a hello message from a new node.
        
        Args:
            node_id: Node ID
            data: Message data
        """
        node_info = NodeInfo(
            node_id=node_id,
            name=data["name"],
            location=data["location"],
            endpoint=data["endpoint"],
            status="online",
            last_seen=time.time(),
            load=0.0
        )
        
        self.nodes[node_id] = node_info
        
        # Send pong response
        await self._send_node_message(node_id, {
            "type": "pong",
            "from": self.node_id,
            "timestamp": datetime.now().isoformat()
        })
    
    async def _handle_ping_message(self, node_id: str, data: Dict[str, Any]) -> None:
        """
        Handle a ping message from a node.
        
        Args:
            node_id: Node ID
            data: Message data
        """
        await self._send_node_message(node_id, {
            "type": "pong",
            "from": self.node_id,
            "timestamp": datetime.now().isoformat()
        })
    
    async def _handle_pong_message(self, node_id: str, data: Dict[str, Any]) -> None:
        """
        Handle a pong message from a node.
        
        Args:
            node_id: Node ID
            data: Message data
        """
        if node_id in self.nodes:
            self.nodes[node_id].last_seen = time.time()
            self.nodes[node_id].status = "online"
    
    async def _handle_task_result(self, data: Dict[str, Any]) -> None:
        """
        Handle a task result from another node.
        
        Args:
            data: Task result data
        """
        # Forward result to cloud
        await self.edge_node._send_cloud_message(data)
    
    async def _send_node_message(self, node_id: str, message: Dict[str, Any]) -> None:
        """
        Send a message to a connected node.
        
        Args:
            node_id: Node ID
            message: Message data
        """
        if node_id in self.connections:
            try:
                await self.connections[node_id].send(json.dumps(message))
            except Exception as e:
                logger.error(f"Failed to send message to node {node_id}: {e}")
                await self._disconnect_node(node_id)
    
    async def _disconnect_node(self, node_id: str) -> None:
        """
        Disconnect from a node.
        
        Args:
            node_id: Node ID
        """
        if node_id in self.connections:
            try:
                await self.connections[node_id].close()
            except Exception as e:
                logger.error(f"Failed to close connection to node {node_id}: {e}")
            
            del self.connections[node_id]
            logger.info(f"Disconnected from node: {node_id}")
        
        if node_id in self.nodes:
            del self.nodes[node_id]
    
    def update_node_info(self, node_id: str, info: Dict[str, Any]) -> None:
        """
        Update information about a node.
        
        Args:
            node_id: Node ID
            info: Updated node information
        """
        if node_id in self.nodes:
            for key, value in info.items():
                if hasattr(self.nodes[node_id], key):
                    setattr(self.nodes[node_id], key, value)
    
    def get_node_info(self, node_id: str) -> Optional[NodeInfo]:
        """
        Get information about a node.
        
        Args:
            node_id: Node ID
            
        Returns:
            Node information or None
        """
        return self.nodes.get(node_id)
    
    def get_all_nodes(self) -> List[NodeInfo]:
        """
        Get information about all known nodes.
        
        Returns:
            List of node information
        """
        return list(self.nodes.values())
    
    def get_connected_nodes(self) -> List[str]:
        """
        Get IDs of all connected nodes.
        
        Returns:
            List of connected node IDs
        """
        return list(self.connections.keys())
    
    async def stop(self) -> None:
        """
        Stop the network manager.
        """
        logger.info(f"Stopping network manager for node: {self.node_id}")
        
        # Disconnect from all nodes
        for node_id in list(self.connections.keys()):
            await self._disconnect_node(node_id)
