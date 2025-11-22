"""Failover manager implementation for WebSocket cluster."""

import json
import logging
import asyncio
from typing import Dict, Any, List, Optional, Set
from collections import defaultdict

logger = logging.getLogger("websockets.cluster.failover")


class FailoverManager:
    """
    Failover manager that handles node failures and client connection migration.
    
    Args:
        cluster_node: Reference to the cluster node
        load_balancer: Reference to the load balancer
    """
    
    def __init__(self, cluster_node: "ClusterNode", load_balancer: LoadBalancer):  # type: ignore
        self.cluster_node = cluster_node
        self.load_balancer = load_balancer
        
        # Client migration state
        self.migrating_clients: Dict[str, Dict[str, Any]] = {}  # client_id -> migration info
        self.client_sessions: Dict[str, Dict[str, Any]] = {}  # client_id -> session data
        
        # Message cache for failed nodes
        self.message_cache: Dict[str, List[Dict[str, Any]]] = defaultdict(list)  # node_id -> messages
        
        # Failure detection
        self.failed_nodes: Set[str] = set()
        self.failure_detection_task: Optional[asyncio.Task] = None
        
    async def start_failure_detection(self, check_interval: float = 1.0) -> None:
        """
        Start the failure detection task.
        
        Args:
            check_interval: Interval between failure checks in seconds
        """
        self.failure_detection_task = asyncio.create_task(self.detect_failures(check_interval))
    
    async def detect_failures(self, check_interval: float) -> None:
        """
        Detect failed nodes in the cluster.
        
        Args:
            check_interval: Interval between failure checks in seconds
        """
        while True:
            try:
                await asyncio.sleep(check_interval)
                
                # Check all cluster nodes
                for node_id, node_state in self.cluster_node.cluster_nodes.items():
                    if node_id in self.failed_nodes:
                        continue
                    
                    # Simple failure detection based on connection
                    if node_id not in self.cluster_node.node_connections:
                        logger.warning(f"Node {node_id} is unreachable - marking as failed")
                        self.failed_nodes.add(node_id)
                        await self.handle_node_failure(node_id)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in failure detection: {e}")
    
    async def handle_node_failure(self, failed_node_id: str) -> None:
        """
        Handle a node failure.
        
        Args:
            failed_node_id: ID of the failed node
        """
        logger.info(f"Handling failure of node {failed_node_id}")
        
        # Get all clients connected to the failed node
        # TODO: This information should be obtained from cluster state
        failed_clients = []
        
        # Migrate each client to a new node
        for client_id in failed_clients:
            await self.migrate_client(client_id, failed_node_id)
        
        # Clean up message cache for the failed node
        if failed_node_id in self.message_cache:
            del self.message_cache[failed_node_id]
    
    async def migrate_client(self, client_id: str, failed_node_id: str) -> None:
        """
        Migrate a client from a failed node to a new node.
        
        Args:
            client_id: ID of the client to migrate
            failed_node_id: ID of the failed node
        """
        logger.info(f"Migrating client {client_id} from failed node {failed_node_id}")
        
        # Select a new node for the client
        # TODO: Get actual client IP and headers for better routing
        new_node_id = self.load_balancer.select_node("127.0.0.1", {})
        
        if not new_node_id:
            logger.error(f"No available nodes to migrate client {client_id}")
            return
        
        # Mark client as migrating
        self.migrating_clients[client_id] = {
            "from_node": failed_node_id,
            "to_node": new_node_id,
            "status": "migrating",
            "start_time": asyncio.get_event_loop().time()
        }
        
        try:
            # Get client session data
            session_data = self.client_sessions.get(client_id, {})
            
            # Notify the new node to accept the migrated client
            await self.notify_new_node(client_id, new_node_id, session_data)
            
            # Update load balancer affinity
            self.load_balancer.update_affinity(client_id, new_node_id)
            
            # Mark migration as complete
            self.migrating_clients[client_id]["status"] = "completed"
            logger.info(f"Successfully migrated client {client_id} to node {new_node_id}")
            
        except Exception as e:
            logger.error(f"Failed to migrate client {client_id}: {e}")
            self.migrating_clients[client_id]["status"] = "failed"
            self.migrating_clients[client_id]["error"] = str(e)
        
        # Clean up migration state after some time
        await asyncio.sleep(30)
        if client_id in self.migrating_clients:
            del self.migrating_clients[client_id]
    
    async def notify_new_node(self, client_id: str, new_node_id: str, session_data: Dict[str, Any]) -> None:
        """
        Notify the new node to accept a migrated client.
        
        Args:
            client_id: ID of the client
            new_node_id: ID of the new node
            session_data: Client session data
        """
        if new_node_id not in self.cluster_node.node_connections:
            raise Exception(f"Node {new_node_id} is not reachable")
        
        conn = self.cluster_node.node_connections[new_node_id]
        
        await conn.send(json.dumps({
            "type": "client_migration",
            "client_id": client_id,
            "session_data": session_data,
            "from_node": self.cluster_node.node_id  # Acting as coordinator
        }))
    
    async def cache_message(self, node_id: str, message: Dict[str, Any]) -> None:
        """
        Cache a message for a node that might be failing.
        
        Args:
            node_id: ID of the node
            message: Message to cache
        """
        self.message_cache[node_id].append(message)
        
        # Limit cache size
        if len(self.message_cache[node_id]) > 1000:
            self.message_cache[node_id] = self.message_cache[node_id][-500:]
    
    async def resend_cached_messages(self, node_id: str) -> None:
        """
        Resend cached messages to a node that has recovered.
        
        Args:
            node_id: ID of the recovered node
        """
        if node_id not in self.message_cache:
            return
        
        if node_id not in self.cluster_node.node_connections:
            raise Exception(f"Node {node_id} is not reachable")
        
        conn = self.cluster_node.node_connections[node_id]
        
        # Resend all cached messages
        for message in self.message_cache[node_id]:
            try:
                await conn.send(json.dumps(message))
            except Exception as e:
                logger.error(f"Failed to resend cached message to node {node_id}: {e}")
        
        # Clear the cache
        del self.message_cache[node_id]
    
    async def handle_node_recovery(self, node_id: str) -> None:
        """
        Handle a node recovery.
        
        Args:
            node_id: ID of the recovered node
        """
        logger.info(f"Handling recovery of node {node_id}")
        
        # Remove from failed nodes
        if node_id in self.failed_nodes:
            self.failed_nodes.remove(node_id)
        
        # Resend cached messages
        await self.resend_cached_messages(node_id)
    
    def get_migration_status(self, client_id: str) -> Optional[Dict[str, Any]]:
        """
        Get the migration status for a client.
        
        Args:
            client_id: ID of the client
            
        Returns:
            Migration status information, or None if not migrating
        """
        return self.migrating_clients.get(client_id)
    
    async def stop(self) -> None:
        """
        Stop the failover manager.
        """
        if self.failure_detection_task:
            self.failure_detection_task.cancel()
            try:
                await self.failure_detection_task
            except asyncio.CancelledError:
                pass
        
        # Clear migration state
        self.migrating_clients.clear()
        self.failed_nodes.clear()
