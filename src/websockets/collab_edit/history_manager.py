"""History manager for collaborative editing operations."""

import logging
import gzip
import json
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime, timedelta
from dataclasses import dataclass

logger = logging.getLogger("websockets.collab_edit.history_manager")


@dataclass
class HistoryEntry:
    """Single entry in the operation history."""
    operation: Any
    timestamp: datetime
    user_id: str
    document_id: str
    version: int


class HistoryManager:
    """
    History manager that handles:
    1. Recording all edit operations
    2. Operation history compression
    3. Time-based and user-based history playback
    """
    
    def __init__(self):
        self.history: Dict[str, List[HistoryEntry]] = {}  # document_id -> list of entries
        self.compression_threshold = 1000  # Compress after 1000 operations
        self.compression_window = timedelta(minutes=5)  # Compress operations within 5 minutes
    
    def add_operation(self, document_id: str, operation: Any, user_id: str, version: int) -> None:
        """
        Add an operation to the history.
        
        Args:
            document_id: Document ID
            operation: Operation to record
            user_id: User ID
            version: Document version
        """
        if document_id not in self.history:
            self.history[document_id] = []
        
        entry = HistoryEntry(
            operation=operation,
            timestamp=datetime.now(),
            user_id=user_id,
            document_id=document_id,
            version=version
        )
        
        self.history[document_id].append(entry)
        
        # Check if compression is needed
        if len(self.history[document_id]) > self.compression_threshold:
            asyncio.create_task(self._compress_history(document_id))
        
        logger.info(f"Recorded operation in history: document={document_id}, user={user_id}, version={version}")
    
    def get_history(self, document_id: str, start_time: Optional[datetime] = None, end_time: Optional[datetime] = None, user_id: Optional[str] = None) -> List[HistoryEntry]:
        """
        Get operation history for a document.
        
        Args:
            document_id: Document ID
            start_time: Start time filter
            end_time: End time filter
            user_id: User ID filter
            
        Returns:
            List of history entries matching the filters
        """
        if document_id not in self.history:
            return []
        
        filtered = []
        for entry in self.history[document_id]:
            match = True
            
            if start_time and entry.timestamp < start_time:
                match = False
            if end_time and entry.timestamp > end_time:
                match = False
            if user_id and entry.user_id != user_id:
                match = False
            
            if match:
                filtered.append(entry)
        
        return filtered
    
    def get_history_since_version(self, document_id: str, version: int) -> List[HistoryEntry]:
        """
        Get all operations since a specific version.
        
        Args:
            document_id: Document ID
            version: Version number
            
        Returns:
            List of history entries since the specified version
        """
        if document_id not in self.history:
            return []
        
        filtered = []
        for entry in self.history[document_id]:
            if entry.version > version:
                filtered.append(entry)
        
        return filtered
    
    async def _compress_history(self, document_id: str) -> None:
        """
        Compress operation history to save storage space.
        
        Args:
            document_id: Document ID
        """
        if document_id not in self.history:
            return
        
        entries = self.history[document_id]
        if len(entries) < 2:
            return
        
        logger.info(f"Compressing history for document {document_id}...")
        
        # Simplified compression: merge consecutive insert operations from the same user
        compressed = []
        prev_entry = None
        
        for entry in entries:
            if prev_entry is None:
                compressed.append(entry)
                prev_entry = entry
                continue
            
            # Check if we can merge with previous entry
            can_merge = (
                entry.user_id == prev_entry.user_id and
                entry.operation.type == "insert" and
                prev_entry.operation.type == "insert" and
                entry.operation.content_type == prev_entry.operation.content_type and
                (entry.timestamp - prev_entry.timestamp) < self.compression_window
            )
            
            if can_merge and entry.operation.content_type == "text":
                # Merge text insert operations
                merged_op = entry.operation.copy()
                merged_op.position = prev_entry.operation.position
                merged_op.content = prev_entry.operation.content + entry.operation.content
                
                # Update the previous entry
                compressed[-1] = HistoryEntry(
                    operation=merged_op,
                    timestamp=prev_entry.timestamp,
                    user_id=prev_entry.user_id,
                    document_id=prev_entry.document_id,
                    version=prev_entry.version
                )
            else:
                compressed.append(entry)
                prev_entry = entry
        
        # Update the history with compressed entries
        self.history[document_id] = compressed
        
        logger.info(f"History compression complete: {len(entries)} -> {len(compressed)} entries")
    
    def export_history(self, document_id: str, format: str = "json") -> bytes:
        """
        Export operation history.
        
        Args:
            document_id: Document ID
            format: Export format (json, gzip)
            
        Returns:
            Exported history data
        """
        if document_id not in self.history:
            return b""
        
        entries = self.history[document_id]
        
        # Convert to serializable format
        serializable = []
        for entry in entries:
            serializable.append({
                "operation": entry.operation.__dict__,
                "timestamp": entry.timestamp.isoformat(),
                "user_id": entry.user_id,
                "document_id": entry.document_id,
                "version": entry.version
            })
        
        if format == "json":
            return json.dumps(serializable, indent=2).encode("utf-8")
        elif format == "gzip":
            json_data = json.dumps(serializable).encode("utf-8")
            return gzip.compress(json_data)
        
        return b""
    
    def import_history(self, document_id: str, data: bytes, format: str = "json") -> None:
        """
        Import operation history.
        
        Args:
            document_id: Document ID
            data: Import data
            format: Import format (json, gzip)
        """
        if format == "gzip":
            data = gzip.decompress(data)
        
        entries = json.loads(data.decode("utf-8"))
        
        self.history[document_id] = []
        for entry in entries:
            # Recreate HistoryEntry objects
            op = type('Operation', (), entry['operation'])()
            self.history[document_id].append(HistoryEntry(
                operation=op,
                timestamp=datetime.fromisoformat(entry['timestamp']),
                user_id=entry['user_id'],
                document_id=entry['document_id'],
                version=entry['version']
            ))
        
        logger.info(f"Imported {len(entries)} history entries for document {document_id}")
    
    def clear_history(self, document_id: str) -> None:
        """
        Clear operation history for a document.
        
        Args:
            document_id: Document ID
        """
        if document_id in self.history:
            del self.history[document_id]
        
        logger.info(f"Cleared history for document {document_id}")
    
    def get_version_at_time(self, document_id: str, timestamp: datetime) -> int:
        """
        Get document version at a specific time.
        
        Args:
            document_id: Document ID
            timestamp: Timestamp
            
        Returns:
            Document version at the specified time
        """
        if document_id not in self.history:
            return 0
        
        version = 0
        for entry in self.history[document_id]:
            if entry.timestamp <= timestamp:
                version = entry.version
            else:
                break
        
        return version
