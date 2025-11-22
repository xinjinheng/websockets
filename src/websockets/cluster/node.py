"""Cluster node implementation for WebSocket cluster."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Dict, Any, Set, Optional
from datetime import datetime

from websockets.asyncio.server import serve, ServerConnection
from websockets.asyncio.client import connect
from websockets.uri import parse_uri

logger = logging.getLogger("websockets.cluster.node")


class ClusterNode:
    """
    A cluster node that manages its state and communicates with other nodes.
    
    Args:
        node_id: Unique identifier for the node
        node_address: Address of this node (ws://host:port)
        cluster_seeds: List of seed nodes to join the cluster
        max_clients: Maximum number of clients this node can handle
    """
    
    def __init__(
        self,
        node_id: Optional[str] = None,
        node_address: str = "ws://localhost:8765",
        cluster_seeds: Optional[Set[str]] = None,
        max_clients: int = 1000
    ):
        self.node_id = node_id or str(uuid.uuid4())
        self.node_address = node_address
        self.cluster_seeds = cluster_seeds or set()
        self.max_clients = max_clients
        
        # Node state
        self.status = "online"
        self.client_count = 0
        self.connection_load = 0.0  # 0.0 to 1.0
        self.message_queue_length = 0
        self.last_updated = datetime.now()
        
        # Cluster state
        self.cluster_nodes: Dict[str, Dict[str, Any]] = {}
        self.node_connections: Dict[str, ServerConnection] = {}
        
        # Server and client tasks
        self.server_task: Optional[asyncio.Task] = None
        self.discovery_task: Optional[asyncio.Task] = None
        
        # Cluster components
        self.raft_node: Optional["RaftNode"] = None
        self.load_balancer: Optional["LoadBalancer"] = None
        self.message_broadcaster: Optional["MessageBroadcaster"] = None
        self.failover_manager: Optional["FailoverManager"] = None
        self.traffic_controller: Optional["TrafficController"] = None
        
    def get_state(self) -> Dict[str, Any]:
        """Get the current state of this node."""
        return {
            "node_id": self.node_id,
            "node_address": self.node_address,
            "status": self.status,
            "client_count": self.client_count,
            "connection_load": self.connection_load,
            "message_queue_length": self.message_queue_length,
            "max_clients": self.max_clients,
            "last_updated": self.last_updated.isoformat()
        }
        
    def update_state(self, **kwargs) -> None:
        """Update the node state with given parameters."""
        for key, value in kwargs.items():
            if hasattr(self, key):
                setattr(self, key, value)
        self.last_updated = datetime.now()
        
    async def handle_node_connection(self, websocket: ServerConnection) -> None:
        """Handle incoming connection from another cluster node."""
        try:
            # Receive node ID
            message = await websocket.recv()
            data = json.loads(message)
            
            if data["type"] == "join":
                remote_node_id = data["node_id"]
                remote_address = data["node_address"]
                
                # Store the connection
                self.node_connections[remote_node_id] = websocket
                
                # Send current cluster state to the new node
                await websocket.send(json.dumps({
                    "type": "cluster_state",
                    "nodes": self.cluster_nodes
                }))
                
                # Update cluster state with new node
                self.cluster_nodes[remote_node_id] = data["state"]
                
                # Broadcast new node to all existing nodes
                await self.broadcast_node_join(data["state"])
                
                logger.info(f"Node {remote_node_id} joined the cluster from {remote_address}")
                
            # Handle ongoing messages
            async for message in websocket:
                await self.handle_node_message(message)
                
        except Exception as e:
            logger.error(f"Error handling node connection: {e}")
        finally:
            # Clean up
            for node_id, conn in self.node_connections.items():
                if conn == websocket:
                    del self.node_connections[node_id]
                    if node_id in self.cluster_nodes:
                        del self.cluster_nodes[node_id]
                    logger.info(f"Node {node_id} disconnected")
                    break
                    
    async def handle_node_message(self, message: str) -> None:
        """Handle message from another cluster node."""
        data = json.loads(message)
        
        if data["type"] == "state_update":
            node_id = data["node_id"]
            state = data["state"]
            self.cluster_nodes[node_id] = state
            logger.debug(f"Updated state for node {node_id}")
            
        elif data["type"] == "broadcast":
            # Handle broadcast message
            await self.handle_broadcast_message(data)
            
        # Raft protocol messages
        elif data["type"] == "raft_request_vote":
            if hasattr(self, "raft_node"):
                await self.raft_node.handle_request_vote(data)
                
        elif data["type"] == "raft_request_vote_response":
            if hasattr(self, "raft_node"):
                await self.raft_node.handle_request_vote_response(data)
                
        elif data["type"] == "raft_append_entries":
            if hasattr(self, "raft_node"):
                await self.raft_node.handle_append_entries(data)
                
        elif data["type"] == "raft_append_entries_response":
            if hasattr(self, "raft_node"):
                await self.raft_node.handle_append_entries_response(data)
                
        # Traffic control messages
        elif data["type"] == "traffic_control":
            if hasattr(self, "traffic_controller"):
                await self.traffic_controller.handle_traffic_control_message(data)
                
        # Client migration messages
        elif data["type"] == "client_migration":
            if hasattr(self, "failover_manager"):
                # TODO: Handle client migration request
                pass
            
    async def broadcast_node_join(self, node_state: Dict[str, Any]) -> None:
        """Broadcast new node join to all existing nodes."""
        message = json.dumps({
            "type": "node_join",
            "node_state": node_state
        })
        
        for node_id, conn in self.node_connections.items():
            try:
                await conn.send(message)
            except Exception as e:
                logger.error(f"Failed to broadcast to node {node_id}: {e}")
                
    async def broadcast_state_update(self) -> None:
        """Broadcast current node state to all cluster nodes."""
        state = self.get_state()
        message = json.dumps({
            "type": "state_update",
            "node_id": self.node_id,
            "state": state
        })
        
        for node_id, conn in self.node_connections.items():
            try:
                await conn.send(message)
            except Exception as e:
                logger.error(f"Failed to broadcast state to node {node_id}: {e}")
                
    async def join_cluster(self) -> None:
        """Join the cluster by connecting to seed nodes."""
        for seed in self.cluster_seeds:
            try:
                async with connect(seed) as websocket:
                    # Send join request
                    await websocket.send(json.dumps({
                        "type": "join",
                        "node_id": self.node_id,
                        "node_address": self.node_address,
                        "state": self.get_state()
                    }))
                    
                    # Receive cluster state
                    response = await websocket.recv()
                    data = json.loads(response)
                    
                    if data["type"] == "cluster_state":
                        self.cluster_nodes = data["nodes"]
                        logger.info(f"Joined cluster with {len(self.cluster_nodes)} nodes")
                        
                    # Keep the connection open
                    await self.handle_node_connection(websocket)
                    
            except Exception as e:
                logger.error(f"Failed to connect to seed node {seed}: {e}")
                continue
        
    async def start(self) -> None:
        """Start the cluster node."""
        # Parse node address to get host and port
        uri = parse_uri(self.node_address)
        if uri.port is None:
            uri.port = 8765
        
        # Start the node server
        self.server_task = asyncio.create_task(
            serve(self.handle_node_connection, uri.host, uri.port)
        )
        
        logger.info(f"Cluster node {self.node_id} started at {self.node_address}")
        
        # Join the cluster if there are seed nodes
        if self.cluster_seeds:
            self.discovery_task = asyncio.create_task(self.join_cluster())
            
    async def stop(self) -> None:
        """Stop the cluster node."""
        if self.server_task:
            self.server_task.cancel()
            try:
                await self.server_task
            except asyncio.CancelledError:
                pass
        
        if self.discovery_task:
            self.discovery_task.cancel()
            try:
                await self.discovery_task
            except asyncio.CancelledError:
                pass
        
        # Close all node connections
        for node_id, conn in self.node_connections.items():
            await conn.close()
        
        logger.info(f"Cluster node {self.node_id} stopped")
