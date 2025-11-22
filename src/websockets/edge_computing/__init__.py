"""WebSocket-based edge computing node real-time collaboration framework."""

from .edge_node import EdgeNode
from .network_manager import NetworkManager
from .data_processor import DataProcessor
from .task_scheduler import TaskScheduler
from .resource_manager import ResourceManager

__all__ = [
    "EdgeNode",
    "NetworkManager",
    "DataProcessor",
    "TaskScheduler",
    "ResourceManager",
]
