"""Example WebSocket cluster server."""

import asyncio
import logging
import sys

# Add src to path
sys.path.insert(0, "../..")

from websockets.cluster.node import ClusterNode
from websockets.cluster.raft import RaftNode
from websockets.cluster.load_balancer import LoadBalancer
from websockets.cluster.message_broadcast import MessageBroadcaster
from websockets.cluster.failover import FailoverManager
from websockets.cluster.traffic_control import TrafficController


async def main():
    """Main function to start the cluster server."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    
    # Parse command line arguments
    import argparse
    parser = argparse.ArgumentParser(description="WebSocket Cluster Server")
    parser.add_argument("--node-id", type=str, help="Node ID")
    parser.add_argument("--address", type=str, default="ws://localhost:8765", help="Node address")
    parser.add_argument("--seeds", type=str, nargs="*", help="Seed nodes")
    args = parser.parse_args()
    
    # Create cluster node
    cluster_node = ClusterNode(
        node_id=args.node_id,
        node_address=args.address,
        cluster_seeds=set(args.seeds),
        max_clients=1000
    )
    
    # Create cluster components
    raft_node = RaftNode(cluster_node.node_id, cluster_node)
    load_balancer = LoadBalancer(cluster_node)
    message_broadcaster = MessageBroadcaster(cluster_node)
    failover_manager = FailoverManager(cluster_node, load_balancer)
    traffic_controller = TrafficController(cluster_node)
    
    try:
        # Start all components
        await cluster_node.start()
        await raft_node.start()
        await failover_manager.start_failure_detection()
        await traffic_controller.start_monitoring()
        
        logging.info(f"Cluster server {args.node_id} started successfully")
        
        # Keep the server running
        while True:
            await asyncio.sleep(3600)
            
    except KeyboardInterrupt:
        logging.info("Shutting down cluster server...")
    finally:
        # Stop all components
        await traffic_controller.stop()
        await failover_manager.stop()
        await raft_node.stop()
        await cluster_node.stop()
        
        logging.info("Cluster server stopped")


if __name__ == "__main__":
    asyncio.run(main())
