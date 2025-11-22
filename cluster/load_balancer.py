"""Load balancer implementation for WebSocket cluster."""

import json
import logging
import hashlib
from typing import Dict, Any, Optional, Tuple
from collections import defaultdict

logger = logging.getLogger("websockets.cluster.load_balancer")


class LoadBalancer:
    """
    Load balancer that routes client connections to cluster nodes based on:
    1. Node load (client count, connection load)
    2. Client geolocation (based on IP)
    3. Historical connection affinity
    
    Args:
        cluster_node: Reference to the cluster node
    """
    
    def __init__(self, cluster_node: "ClusterNode"):  # type: ignore
        self.cluster_node = cluster_node
        self.connection_affinity: Dict[str, str] = {}  # client_id -> node_id
        self.ip_geolocation_cache: Dict[str, Dict[str, Any]] = {}  # ip -> geo info
    
    def get_client_identifier(self, client_ip: str, client_headers: Dict[str, str]) -> str:
        """
        Generate a unique client identifier based on IP and headers (e.g., cookie).
        
        Args:
            client_ip: Client IP address
            client_headers: Client HTTP headers
            
        Returns:
            Unique client identifier
        """
        # Use IP and any session cookie for affinity
        cookie = client_headers.get("cookie", "")
        identifier = f"{client_ip}:{cookie}"
        # Hash to get a fixed-length identifier
        return hashlib.md5(identifier.encode()).hexdigest()
    
    def get_geolocation(self, client_ip: str) -> Dict[str, Any]:
        """
        Get geolocation information for a client IP address.
        
        Args:
            client_ip: Client IP address
            
        Returns:
            Geolocation information (country, region, city, etc.)
        """
        if client_ip in self.ip_geolocation_cache:
            return self.ip_geolocation_cache[client_ip]
        
        # Simple mock implementation - replace with real geolocation service
        geo_info = {
            "ip": client_ip,
            "country": "Unknown",
            "region": "Unknown",
            "city": "Unknown",
            "latitude": 0.0,
            "longitude": 0.0
        }
        
        # Cache the result
        self.ip_geolocation_cache[client_ip] = geo_info
        return geo_info
    
    def calculate_node_score(self, node_id: str, client_ip: str, client_geo: Dict[str, Any]) -> float:
        """
        Calculate a score for a node based on various factors.
        
        Args:
            node_id: Node ID
            client_ip: Client IP address
            client_geo: Client geolocation information
            
        Returns:
            Score (higher = better)
        """
        node_state = self.cluster_node.cluster_nodes.get(node_id)
        if not node_state:
            return 0.0
        
        # Base score on node capacity
        client_count = node_state["client_count"]
        max_clients = node_state["max_clients"]
        connection_load = node_state["connection_load"]
        message_queue = node_state["message_queue_length"]
        
        # Calculate load factor (0.0 = idle, 1.0 = full)
        load_factor = min(client_count / max_clients if max_clients > 0 else 1.0, 1.0)
        
        # Adjust for connection load and message queue
        load_factor = (load_factor + connection_load) / 2
        load_factor = min(load_factor + (message_queue / 1000), 1.0)  # Normalize queue length
        
        # Prefer nodes with lower load
        load_score = 1.0 - load_factor
        
        # Geolocation score (mock - prefer same region)
        geo_score = 0.8  # Default to 0.8
        
        # Affinity score (if client has connected before)
        affinity_score = 0.0
        client_id = self.get_client_identifier(client_ip, {})
        if client_id in self.connection_affinity and self.connection_affinity[client_id] == node_id:
            affinity_score = 0.2
        
        # Total score
        total_score = (load_score * 0.6) + (geo_score * 0.2) + (affinity_score * 0.2)
        
        return total_score
    
    def select_node(self, client_ip: str, client_headers: Dict[str, str]) -> Optional[str]:
        """
        Select the best node for a client connection.
        
        Args:
            client_ip: Client IP address
            client_headers: Client HTTP headers
            
        Returns:
            Node ID of the selected node, or None if no nodes available
        """
        # Get all available nodes
        available_nodes = [
            node_id for node_id, state in self.cluster_node.cluster_nodes.items()
            if state["status"] == "online"
        ]
        
        if not available_nodes:
            logger.warning("No available nodes in the cluster")
            return None
        
        # Check for affinity first
        client_id = self.get_client_identifier(client_ip, client_headers)
        if client_id in self.connection_affinity:
            affinity_node = self.connection_affinity[client_id]
            if affinity_node in available_nodes:
                logger.info(f"Routing client {client_id} to node {affinity_node} based on affinity")
                return affinity_node
        
        # Get client geolocation
        client_geo = self.get_geolocation(client_ip)
        
        # Calculate scores for all nodes
        node_scores = {}
        for node_id in available_nodes:
            score = self.calculate_node_score(node_id, client_ip, client_geo)
            node_scores[node_id] = score
        
        # Select the node with the highest score
        best_node = max(node_scores.items(), key=lambda x: x[1])[0]
        
        # Store affinity
        self.connection_affinity[client_id] = best_node
        
        logger.info(f"Routing client {client_id} to node {best_node} with score {node_scores[best_node]:.3f}")
        return best_node
    
    def update_affinity(self, client_id: str, node_id: str) -> None:
        """
        Update connection affinity for a client.
        
        Args:
            client_id: Client identifier
            node_id: Node ID
        """
        self.connection_affinity[client_id] = node_id
    
    def remove_affinity(self, client_id: str) -> None:
        """
        Remove connection affinity for a client.
        
        Args:
            client_id: Client identifier
        """
        if client_id in self.connection_affinity:
            del self.connection_affinity[client_id]
    
    def clear_affinity(self) -> None:
        """Clear all connection affinity mappings."""
        self.connection_affinity.clear()
    
    def get_affinity(self, client_id: str) -> Optional[str]:
        """
        Get the node ID for a client based on affinity.
        
        Args:
            client_id: Client identifier
            
        Returns:
            Node ID if affinity exists, otherwise None
        """
        return self.connection_affinity.get(client_id)
