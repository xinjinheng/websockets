"""Traffic controller implementation for WebSocket cluster."""

import json
import logging
import asyncio
from typing import Dict, Any, List, Optional
from collections import defaultdict

logger = logging.getLogger("websockets.cluster.traffic_control")


class TrafficController:
    """
    Traffic controller that dynamically adjusts message processing rates based on cluster load.
    
    Args:
        cluster_node: Reference to the cluster node
        max_message_rate: Maximum message rate per node (messages/second)
    """
    
    def __init__(self, cluster_node: "ClusterNode", max_message_rate: int = 1000):  # type: ignore
        self.cluster_node = cluster_node
        self.max_message_rate = max_message_rate
        
        # Node message rates
        self.node_message_rates: Dict[str, int] = defaultdict(int)  # node_id -> messages/second
        self.node_message_buckets: Dict[str, int] = defaultdict(int)  # node_id -> message count in current window
        
        # Traffic shaping state
        self.traffic_shaping_enabled = True
        self.load_threshold = 0.8  # Cluster load threshold to enable traffic shaping
        
        # Task for rate monitoring
        self.monitoring_task: Optional[asyncio.Task] = None
        self.monitoring_interval = 1.0  # seconds
    
    async def start_monitoring(self) -> None:
        """Start the traffic monitoring task."""
        self.monitoring_task = asyncio.create_task(self.monitor_traffic())
    
    async def monitor_traffic(self) -> None:
        """Monitor cluster traffic and adjust message rates."""
        while True:
            try:
                await asyncio.sleep(self.monitoring_interval)
                
                # Calculate cluster load
                cluster_load = await self.calculate_cluster_load()
                
                # Check if traffic shaping is needed
                if cluster_load > self.load_threshold:
                    if not self.traffic_shaping_enabled:
                        self.traffic_shaping_enabled = True
                        logger.info(f"Enabling traffic shaping - cluster load: {cluster_load:.3f}")
                    
                    # Adjust message rates based on load
                    await self.adjust_message_rates(cluster_load)
                else:
                    if self.traffic_shaping_enabled:
                        self.traffic_shaping_enabled = False
                        logger.info(f"Disabling traffic shaping - cluster load: {cluster_load:.3f}")
                
                # Reset message buckets for next interval
                self.node_message_buckets.clear()
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in traffic monitoring: {e}")
    
    async def calculate_cluster_load(self) -> float:
        """
        Calculate the overall cluster load.
        
        Returns:
            Cluster load (0.0 to 1.0)
        """
        total_clients = 0
        total_max_clients = 0
        
        # Include current node
        total_clients += self.cluster_node.client_count
        total_max_clients += self.cluster_node.max_clients
        
        # Include all cluster nodes
        for node_id, node_state in self.cluster_node.cluster_nodes.items():
            total_clients += node_state["client_count"]
            total_max_clients += node_state["max_clients"]
        
        if total_max_clients == 0:
            return 0.0
        
        return min(total_clients / total_max_clients, 1.0)
    
    async def adjust_message_rates(self, cluster_load: float) -> None:
        """
        Adjust message rates for all nodes based on cluster load.
        
        Args:
            cluster_load: Current cluster load (0.0 to 1.0)
        """
        # Calculate target message rate for each node
        # As load increases, decrease message rate
        target_rate_factor = 1.0 - (cluster_load - self.load_threshold) / (1.0 - self.load_threshold)
        target_rate_factor = max(target_rate_factor, 0.1)  # Minimum 10% of max rate
        
        target_rate = int(self.max_message_rate * target_rate_factor)
        
        logger.info(f"Adjusting message rate to {target_rate} messages/second (load: {cluster_load:.3f})")
        
        # Notify all nodes of the new message rate
        await self.notify_message_rate_change(target_rate)
    
    async def notify_message_rate_change(self, new_rate: int) -> None:
        """
        Notify all cluster nodes of a message rate change.
        
        Args:
            new_rate: New message rate (messages/second)
        """
        message = {
            "type": "traffic_control",
            "message_rate": new_rate,
            "timestamp": asyncio.get_event_loop().time()
        }
        
        for node_id, conn in self.cluster_node.node_connections.items():
            try:
                await conn.send(json.dumps(message))
            except Exception as e:
                logger.error(f"Failed to send traffic control message to node {node_id}: {e}")
    
    def record_message(self, node_id: str) -> bool:
        """
        Record a message for a node and check if it's within the rate limit.
        
        Args:
            node_id: ID of the node
            
        Returns:
            True if message is allowed, False if rate limit exceeded
        """
        if not self.traffic_shaping_enabled:
            return True
        
        # Get current message rate for the node
        current_rate = self.node_message_buckets[node_id]
        
        # Check if rate limit is exceeded
        if current_rate >= self.node_message_rates.get(node_id, self.max_message_rate):
            logger.warning(f"Message rate limit exceeded for node {node_id}: {current_rate} messages/second")
            return False
        
        # Increment message count
        self.node_message_buckets[node_id] += 1
        return True
    
    def set_message_rate(self, node_id: str, rate: int) -> None:
        """
        Set the message rate for a node.
        
        Args:
            node_id: ID of the node
            rate: Message rate (messages/second)
        """
        self.node_message_rates[node_id] = rate
    
    def get_message_rate(self, node_id: str) -> int:
        """
        Get the message rate for a node.
        
        Args:
            node_id: ID of the node
            
        Returns:
            Message rate (messages/second)
        """
        return self.node_message_rates.get(node_id, self.max_message_rate)
    
    async def handle_traffic_control_message(self, message_data: Dict[str, Any]) -> None:
        """
        Handle a traffic control message from another node.
        
        Args:
            message_data: Traffic control message data
        """
        new_rate = message_data["message_rate"]
        
        # Update the message rate for the current node
        self.node_message_rates[self.cluster_node.node_id] = new_rate
        
        logger.info(f"Updated message rate to {new_rate} messages/second")
    
    async def stop(self) -> None:
        """
        Stop the traffic controller.
        """
        if self.monitoring_task:
            self.monitoring_task.cancel()
            try:
                await self.monitoring_task
            except asyncio.CancelledError:
                pass
        
        # Clear state
        self.node_message_rates.clear()
        self.node_message_buckets.clear()
