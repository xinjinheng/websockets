"""Data processor for edge computing nodes."""

import logging
import asyncio
import json
import gzip
import base64
import uuid
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
from datetime import datetime

logger = logging.getLogger("websockets.edge_computing.data_processor")


@dataclass
class DataRecord:
    """Data record with metadata."""
    data_id: str
    type: str
    content: Dict[str, Any]
    timestamp: float
    priority: int  # 0-10, higher = more important
    processed_locally: bool = False
    synced_to_cloud: bool = False


@dataclass  
class ProcessingResult:
    """Result of data processing."""
    data_id: str
    success: bool
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None


class DataProcessor:
    """
    Data processor that:
    1. Manages data processing tasks with priority
    2. Handles local processing for low-latency requirements
    3. Caches data for cloud synchronization
    4. Supports data compression and batch processing
    5. Resolves data conflicts during synchronization
    """
    
    def __init__(self, edge_node):
        self.edge_node = edge_node
        self.data_cache: Dict[str, DataRecord] = {}  # data_id -> DataRecord
        self.processing_queue = asyncio.Queue()
        self.sync_interval = 60  # seconds
        self.batch_size = 100
        self.max_cache_size = 10000
        self.compression_enabled = True
        self.priority_rules = {
            "sensor": {"priority": 8, "local_processing": True},
            "log": {"priority": 3, "local_processing": False},
            "command": {"priority": 10, "local_processing": True},
            "status": {"priority": 5, "local_processing": False}
        }
        self.running = False
    
    async def start(self) -> None:
        """
        Start the data processor.
        """
        logger.info(f"Starting data processor for node: {self.edge_node.node_id}")
        self.running = True
        asyncio.create_task(self._processing_loop())
        asyncio.create_task(self._sync_loop())
    
    async def stop(self) -> None:
        """
        Stop the data processor.
        """
        logger.info(f"Stopping data processor for node: {self.edge_node.node_id}")
        self.running = False
        # Clear queues and cache
        self.data_cache.clear()
        while not self.processing_queue.empty():
            await self.processing_queue.get()
    
    async def process_data(self, data: Dict[str, Any]) -> ProcessingResult:
        """
        Process incoming data.
        
        Args:
            data: Data to process
            
        Returns:
            Processing result
        """
        data_id = data.get("id", str(uuid.uuid4()))
        data_type = data.get("type", "unknown")
        
        # Prioritize data
        priority = self._prioritize_data(data_type)
        local_processing = self.priority_rules.get(data_type, {}).get("local_processing", False)
        
        # Create data record
        record = DataRecord(
            data_id=data_id,
            type=data_type,
            content=data,
            timestamp=datetime.now().timestamp(),
            priority=priority,
            processed_locally=False,
            synced_to_cloud=False
        )
        
        # Add to processing queue
        await self.processing_queue.put(record)
        
        return ProcessingResult(
            data_id=data_id,
            success=True,
            result={"message": "Data added to processing queue"}
        )
    
    def _prioritize_data(self, data_type: str) -> int:
        """
        Determine data priority based on type.
        
        Args:
            data_type: Type of data
            
        Returns:
            Priority level (0-10)
        """
        return self.priority_rules.get(data_type, {}).get("priority", 5)
    
    async def _processing_loop(self) -> None:
        """
        Process data from the queue.
        """
        while self.running:
            try:
                record = await self.processing_queue.get()
                
                # Process locally if needed
                if self.priority_rules.get(record.type, {}).get("local_processing", False):
                    await self._process_locally(record)
                
                # Cache data
                await self._cache_data(record)
                
                # Sync high-priority data immediately
                if record.priority >= 8:
                    await self._sync_with_cloud([record])
                
                self.processing_queue.task_done()
                
            except Exception as e:
                logger.error(f"Data processing loop error: {e}")
    
    async def _process_locally(self, record: DataRecord) -> None:
        """
        Process data locally.
        
        Args:
            record: Data record to process
        """
        try:
            if record.type == "sensor":
                # Example: Filter out noise
                filtered_data = self._filter_sensor_data(record.content)
                record.content = filtered_data
                record.processed_locally = True
                logger.info(f"Processed sensor data locally: {record.data_id}")
                
            elif record.type == "command":
                # Example: Execute local command
                result = await self.edge_node._execute_local_task(record.content)
                record.content["result"] = result
                record.processed_locally = True
                logger.info(f"Executed command locally: {record.data_id}")
                
        except Exception as e:
            logger.error(f"Local data processing failed for {record.data_id}: {e}")
    
    def _filter_sensor_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Filter sensor data to remove noise.
        
        Args:
            data: Raw sensor data
            
        Returns:
            Filtered sensor data
        """
        value = data.get("value", 0)
        if abs(value) < 0.1:
            value = 0.0
        data["value"] = value
        data["filtered"] = True
        return data
    
    async def _cache_data(self, record: DataRecord) -> None:
        """
        Cache data for later synchronization.
        
        Args:
            record: Data record to cache
        """
        # Cache data
        self.data_cache[record.data_id] = record
        
        # Limit cache size
        if len(self.data_cache) > self.max_cache_size:
            # Remove oldest records
            sorted_records = sorted(self.data_cache.values(), key=lambda r: r.timestamp)
            for old_record in sorted_records[:len(self.data_cache) - self.max_cache_size]:
                del self.data_cache[old_record.data_id]
    
    async def _sync_loop(self) -> None:
        """
        Periodically sync cached data to cloud.
        """
        while self.running:
            await asyncio.sleep(self.sync_interval)
            await self._sync_pending_data()
    
    async def _sync_pending_data(self) -> None:
        """
        Sync unsynced data to cloud.
        """
        # Get unsynced data
        unsynced_records = [r for r in self.data_cache.values() if not r.synced_to_cloud]
        
        if not unsynced_records:
            return
        
        # Sort by priority and timestamp
        unsynced_records.sort(key=lambda r: (-r.priority, r.timestamp))
        
        # Process in batches
        for i in range(0, len(unsynced_records), self.batch_size):
            batch = unsynced_records[i:i+self.batch_size]
            await self._sync_with_cloud(batch)
    
    async def _sync_with_cloud(self, records: List[DataRecord]) -> None:
        """
        Sync data records to cloud.
        
        Args:
            records: List of data records to sync
        """
        try:
            # Prepare data for sync
            sync_data = []
            for record in records:
                data = {
                    "data_id": record.data_id,
                    "type": record.type,
                    "content": record.content,
                    "timestamp": record.timestamp,
                    "priority": record.priority,
                    "processed_locally": record.processed_locally
                }
                sync_data.append(data)
            
            # Compress data if enabled
            if self.compression_enabled:
                json_str = json.dumps(sync_data)
                compressed = gzip.compress(json_str.encode("utf-8"))
                sync_payload = {
                    "type": "data_sync",
                    "node_id": self.edge_node.node_id,
                    "data": base64.b64encode(compressed).decode("utf-8"),
                    "compressed": True,
                    "timestamp": datetime.now().timestamp()
                }
            else:
                sync_payload = {
                    "type": "data_sync",
                    "node_id": self.edge_node.node_id,
                    "data": sync_data,
                    "compressed": False,
                    "timestamp": datetime.now().timestamp()
                }
            
            # Send to cloud
            await self.edge_node._send_cloud_message(sync_payload)
            
            # Mark as synced
            for record in records:
                record.synced_to_cloud = True
                self.data_cache[record.data_id] = record
            
            logger.info(f"Synced {len(records)} data records to cloud")
            
        except Exception as e:
            logger.error(f"Data sync to cloud failed: {e}")
    
    async def _resolve_conflicts(self, conflicts: List[Dict[str, Any]]) -> None:
        """
        Resolve data conflicts during synchronization.
        
        Args:
            conflicts: List of conflict data
        """
        for conflict in conflicts:
            local_data = conflict.get("local")
            cloud_data = conflict.get("cloud")
            
            if not local_data or not cloud_data:
                continue
                
            # Simple conflict resolution: newer data wins
            if local_data["timestamp"] > cloud_data["timestamp"]:
                logger.info(f"Resolved conflict: keeping local data (newer)")
            else:
                logger.info(f"Resolved conflict: using cloud data (newer)")
                data_id = cloud_data["data_id"]
                if data_id in self.data_cache:
                    # Update local cache with cloud data
                    self.data_cache[data_id].content = cloud_data["content"]
                    self.data_cache[data_id].synced_to_cloud = True
