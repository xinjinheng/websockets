"""Edge node implementation for WebSocket-based edge computing framework."""

import logging
import uuid
import asyncio
import json
from typing import Dict, Any, List, Optional, Callable
from dataclasses import dataclass
from datetime import datetime

logger = logging.getLogger("websockets.edge_computing.edge_node")


@dataclass
class EdgeNodeConfig:
    """Edge node configuration."""
    node_id: Optional[str] = None
    name: str = "edge-node"
    location: Dict[str, float] = None  # {"lat": 0.0, "lon": 0.0}
    cloud_endpoint: str = "ws://localhost:8765"
    max_local_tasks: int = 10
    heartbeat_interval: int = 30  # seconds
    reconnect_interval: int = 5  # seconds
    use_p2p: bool = True


@dataclass
class NodeStatus:
    """Edge node status information."""
    node_id: str
    name: str
    status: str  # online, offline, connecting, error
    location: Dict[str, float]
    cpu_usage: float
    memory_usage: float
    disk_usage: float
    network_usage: float
    task_count: int
    timestamp: float


class EdgeNode:
    """
    Edge node that:
    1. Manages WebSocket connections to cloud and other edge nodes
    2. Executes local and distributed tasks
    3. Handles data processing with local priority
    4. Supports offline operation and reconnection
    5. Maintains node status and health monitoring
    """
    
    def __init__(self, config: EdgeNodeConfig):
        self.config = config
        self.node_id = config.node_id or str(uuid.uuid4())
        self.name = config.name
        self.location = config.location or {"lat": 0.0, "lon": 0.0}
        self.cloud_endpoint = config.cloud_endpoint
        self.max_local_tasks = config.max_local_tasks
        self.heartbeat_interval = config.heartbeat_interval
        self.reconnect_interval = config.reconnect_interval
        self.use_p2p = config.use_p2p
        
        # Node state
        self.status = "initializing"
        self.cloud_connection = None
        self.p2p_connections = {}  # node_id -> WebSocket connection
        self.running_tasks = {}  # task_id -> asyncio.Task
        self.task_queue = asyncio.Queue()
        self.data_cache = []  # Cached data for offline operation
        self.cache_size_limit = 10000
        
        # Event handlers
        self.on_message = None
        self.on_task_received = None
        self.on_task_completed = None
        self.on_connected = None
        self.on_disconnected = None
    
    async def start(self) -> None:
        """
        Start the edge node.
        """
        logger.info(f"Starting edge node: {self.node_id}")
        self.status = "connecting"
        
        try:
            # Start cloud connection
            await self._connect_to_cloud()
            
            # Start P2P network if enabled
            if self.use_p2p:
                await self._start_p2p_network()
            
            # Start heartbeat task
            asyncio.create_task(self._heartbeat_loop())
            
            # Start task processing loop
            asyncio.create_task(self._task_processing_loop())
            
            self.status = "online"
            logger.info(f"Edge node started successfully: {self.node_id}")
            
            if self.on_connected:
                await self.on_connected()
                
        except Exception as e:
            self.status = "error"
            logger.error(f"Failed to start edge node: {e}")
            raise
    
    async def _connect_to_cloud(self) -> None:
        """
        Connect to the cloud server.
        """
        import websockets
        
        while True:
            try:
                self.cloud_connection = await websockets.connect(self.cloud_endpoint)
                logger.info(f"Connected to cloud: {self.cloud_endpoint}")
                
                # Send node registration
                await self._send_cloud_message({
                    "type": "register",
                    "node_id": self.node_id,
                    "name": self.name,
                    "location": self.location,
                    "timestamp": datetime.now().isoformat()
                })
                
                # Start cloud message listener
                asyncio.create_task(self._cloud_message_listener())
                break
                
            except Exception as e:
                logger.error(f"Failed to connect to cloud: {e}")
                await asyncio.sleep(self.reconnect_interval)
    
    async def _cloud_message_listener(self) -> None:
        """
        Listen for messages from the cloud.
        """
        try:
            async for message in self.cloud_connection:
                await self._handle_cloud_message(message)
        except Exception as e:
            logger.error(f"Cloud message listener error: {e}")
            await self._handle_cloud_disconnect()
    
    async def _handle_cloud_message(self, message: str) -> None:
        """
        Handle a message from the cloud.
        
        Args:
            message: Message from cloud
        """
        try:
            data = json.loads(message)
            
            if data["type"] == "task":
                await self._handle_task(data)
            elif data["type"] == "command":
                await self._handle_command(data)
            elif data["type"] == "sync":
                await self._handle_sync(data)
            
            if self.on_message:
                await self.on_message(data)
                
        except Exception as e:
            logger.error(f"Failed to handle cloud message: {e}")
    
    async def _handle_task(self, task_data: Dict[str, Any]) -> None:
        """
        Handle a task from the cloud.
        
        Args:
            task_data: Task data
        """
        task_id = task_data.get("task_id", str(uuid.uuid4()))
        
        if self.on_task_received:
            await self.on_task_received(task_data)
        
        # Check if task should be executed locally
        if self._should_execute_locally(task_data):
            await self._execute_task(task_id, task_data)
        else:
            # Forward to appropriate edge node
            await self._forward_task(task_data)
    
    async def _execute_task(self, task_id: str, task_data: Dict[str, Any]) -> None:
        """
        Execute a task locally.
        
        Args:
            task_id: Task ID
            task_data: Task data
        """
        if len(self.running_tasks) >= self.max_local_tasks:
            await self.task_queue.put((task_id, task_data))
            return
        
        async def task_executor():
            try:
                result = None
                
                if self.on_task_completed:
                    result = await self.on_task_completed(task_id, task_data)
                
                # Send result back to cloud
                await self._send_cloud_message({
                    "type": "task_result",
                    "task_id": task_id,
                    "node_id": self.node_id,
                    "result": result,
                    "timestamp": datetime.now().isoformat()
                })
                
            except Exception as e:
                logger.error(f"Task execution failed: {task_id} - {e}")
                # Send error back to cloud
                await self._send_cloud_message({
                    "type": "task_error",
                    "task_id": task_id,
                    "node_id": self.node_id,
                    "error": str(e),
                    "timestamp": datetime.now().isoformat()
                })
            finally:
                if task_id in self.running_tasks:
                    del self.running_tasks[task_id]
        
        task = asyncio.create_task(task_executor())
        self.running_tasks[task_id] = task
    
    async def _task_processing_loop(self) -> None:
        """
        Process tasks from the queue.
        """
        while True:
            task_id, task_data = await self.task_queue.get()
            await self._execute_task(task_id, task_data)
    
    def _should_execute_locally(self, task_data: Dict[str, Any]) -> bool:
        """
        Determine if a task should be executed locally.
        
        Args:
            task_data: Task data
            
        Returns:
            True if task should be executed locally
        """
        # Simple heuristic: execute locally if task priority is high or data is local
        return task_data.get("priority", "normal") == "high" or task_data.get("data_source") == self.node_id
    
    async def _forward_task(self, task_data: Dict[str, Any]) -> None:
        """
        Forward a task to another edge node.
        
        Args:
            task_data: Task data
        """
        # Simple heuristic: forward to first available P2P node
        if self.p2p_connections:
            target_node_id = next(iter(self.p2p_connections.keys()))
            await self._send_p2p_message(target_node_id, task_data)
    
    async def _handle_command(self, command_data: Dict[str, Any]) -> None:
        """
        Handle a command from the cloud.
        
        Args:
            command_data: Command data
        """
        command = command_data.get("command")
        
        if command == "ping":
            await self._send_cloud_message({
                "type": "pong",
                "node_id": self.node_id,
                "timestamp": datetime.now().isoformat()
            })
        elif command == "status":
            await self._send_status()
        elif command == "clear_cache":
            self.data_cache.clear()
    
    async def _handle_sync(self, sync_data: Dict[str, Any]) -> None:
        """
        Handle a sync request from the cloud.
        
        Args:
            sync_data: Sync data
        """
        # Send cached data to cloud
        if self.data_cache:
            await self._send_cloud_message({
                "type": "sync_data",
                "node_id": self.node_id,
                "data": self.data_cache,
                "timestamp": datetime.now().isoformat()
            })
            # Clear cache after successful sync
            self.data_cache.clear()
    
    async def _send_cloud_message(self, message: Dict[str, Any]) -> None:
        """
        Send a message to the cloud.
        
        Args:
            message: Message to send
        """
        if self.cloud_connection and self.cloud_connection.open:
            try:
                await self.cloud_connection.send(json.dumps(message))
            except Exception as e:
                logger.error(f"Failed to send cloud message: {e}")
                await self._handle_cloud_disconnect()
    
    async def _handle_cloud_disconnect(self) -> None:
        """
        Handle cloud disconnection.
        """
        logger.warning(f"Disconnected from cloud: {self.cloud_endpoint}")
        self.status = "connecting"
        
        if self.on_disconnected:
            await self.on_disconnected()
        
        # Attempt to reconnect
        await self._connect_to_cloud()
    
    async def _start_p2p_network(self) -> None:
        """
        Start the P2P network.
        """
        # TODO: Implement P2P network discovery and connection
        logger.info("P2P network enabled but not fully implemented")
    
    async def _send_p2p_message(self, node_id: str, message: Dict[str, Any]) -> None:
        """
        Send a message to another edge node via P2P.
        
        Args:
            node_id: Target node ID
            message: Message to send
        """
        if node_id in self.p2p_connections:
            conn = self.p2p_connections[node_id]
            try:
                await conn.send(json.dumps(message))
            except Exception as e:
                logger.error(f"Failed to send P2P message to {node_id}: {e}")
                del self.p2p_connections[node_id]
    
    async def _heartbeat_loop(self) -> None:
        """
        Send periodic heartbeats to the cloud.
        """
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            await self._send_status()
    
    async def _send_status(self) -> None:
        """
        Send node status to the cloud.
        """
        # Get system metrics
        import psutil
        
        cpu_usage = psutil.cpu_percent()
        memory = psutil.virtual_memory()
        disk = psutil.disk_usage("/")
        network = psutil.net_io_counters()
        
        status = NodeStatus(
            node_id=self.node_id,
            name=self.name,
            status=self.status,
            location=self.location,
            cpu_usage=cpu_usage,
            memory_usage=memory.percent,
            disk_usage=disk.percent,
            network_usage=network.bytes_sent + network.bytes_recv,
            task_count=len(self.running_tasks),
            timestamp=time.time()
        )
        
        await self._send_cloud_message({
            "type": "status",
            "status": status.__dict__
        })
    
    def cache_data(self, data: Any) -> None:
        """
        Cache data for offline operation.
        
        Args:
            data: Data to cache
        """
        if len(self.data_cache) >= self.cache_size_limit:
            self.data_cache.pop(0)  # Remove oldest data
        
        self.data_cache.append({
            "data": data,
            "timestamp": datetime.now().isoformat(),
            "node_id": self.node_id
        })
    
    async def stop(self) -> None:
        """
        Stop the edge node.
        """
        logger.info(f"Stopping edge node: {self.node_id}")
        
        # Cancel all running tasks
        for task_id, task in self.running_tasks.items():
            task.cancel()
        
        # Close cloud connection
        if self.cloud_connection:
            await self.cloud_connection.close()
        
        # Close P2P connections
        for node_id, conn in self.p2p_connections.items():
            await conn.close()
        
        self.status = "offline"
        logger.info(f"Edge node stopped: {self.node_id}")
    
    def get_status(self) -> Dict[str, Any]:
        """
        Get current node status.
        
        Returns:
            Node status information
        """
        return {
            "node_id": self.node_id,
            "name": self.name,
            "status": self.status,
            "location": self.location,
            "cloud_endpoint": self.cloud_endpoint,
            "use_p2p": self.use_p2p,
            "running_tasks": len(self.running_tasks),
            "queued_tasks": self.task_queue.qsize(),
            "cached_data_count": len(self.data_cache)
        }
