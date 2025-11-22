"""Offline editing manager for collaborative editing."""

import logging
import uuid
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass
from datetime import datetime

logger = logging.getLogger("websockets.collab_edit.offline_manager")


@dataclass
class OfflineOperation:
    """Represents an operation performed while offline."""
    operation: Any
    timestamp: datetime
    client_id: str
    document_id: str
    operation_id: str = str(uuid.uuid4())


@dataclass
class SyncProgress:
    """Represents synchronization progress."""
    total_operations: int
    processed_operations: int
    status: str  # pending, syncing, resolving_conflicts, complete
    conflicts: int


class OfflineManager:
    """
    Offline editing manager that handles:
    1. Caching offline operations
    2. Reconnection synchronization
    3. Conflict resolution for offline operations
    4. Sync progress tracking
    """
    
    def __init__(self):
        self.offline_operations: Dict[str, Dict[str, List[OfflineOperation]]] = {}  # document_id -> client_id -> list of operations
        self.sync_in_progress: Dict[str, Dict[str, bool]] = {}  # document_id -> client_id -> bool
        self.conflict_resolution_strategy = "client_first"  # client_first, server_first, manual
    
    def cache_offline_operation(self, document_id: str, client_id: str, operation: Any) -> None:
        """
        Cache an operation performed while offline.
        
        Args:
            document_id: Document ID
            client_id: Client ID
            operation: Operation to cache
        """
        if document_id not in self.offline_operations:
            self.offline_operations[document_id] = {}
        
        if client_id not in self.offline_operations[document_id]:
            self.offline_operations[document_id][client_id] = []
        
        offline_op = OfflineOperation(
            operation=operation,
            timestamp=datetime.now(),
            client_id=client_id,
            document_id=document_id
        )
        
        self.offline_operations[document_id][client_id].append(offline_op)
        
        logger.info(f"Cached offline operation: document={document_id}, client={client_id}, op={operation.type}")
    
    def get_offline_operations(self, document_id: str, client_id: str) -> List[OfflineOperation]:
        """
        Get all cached offline operations for a client and document.
        
        Args:
            document_id: Document ID
            client_id: Client ID
            
        Returns:
            List of offline operations
        """
        if document_id not in self.offline_operations:
            return []
        
        if client_id not in self.offline_operations[document_id]:
            return []
        
        return self.offline_operations[document_id][client_id]
    
    async def sync_offline_operations(self, document_id: str, client_id: str, ot_engine: Any, sync_manager: Any) -> Tuple[SyncProgress, List[Any]]:
        """
        Synchronize offline operations with the server.
        
        Args:
            document_id: Document ID
            client_id: Client ID
            ot_engine: OT engine instance
            sync_manager: Sync manager instance
            
        Returns:
            Tuple of sync progress and resolved operations
        """
        if document_id not in self.offline_operations or client_id not in self.offline_operations[document_id]:
            return SyncProgress(0, 0, "complete", 0), []
        
        # Mark sync as in progress
        if document_id not in self.sync_in_progress:
            self.sync_in_progress[document_id] = {}
        self.sync_in_progress[document_id][client_id] = True
        
        offline_ops = self.offline_operations[document_id][client_id]
        total_ops = len(offline_ops)
        processed = 0
        conflicts = 0
        resolved_ops = []
        
        try:
            # Get server operations since last sync
            client_sync_state = sync_manager.get_client_sync_state(document_id, client_id)
            if client_sync_state:
                server_ops = sync_manager.get_operations_since(document_id, client_sync_state.version)
            else:
                server_ops = sync_manager.get_operations_since(document_id, 0)
            
            progress = SyncProgress(total_ops, 0, "syncing", 0)
            
            # Process each offline operation
            for offline_op in offline_ops:
                processed += 1
                progress.processed_operations = processed
                
                # Transform offline operation against all server operations
                transformed_op = offline_op.operation
                conflict_found = False
                
                for server_op in server_ops:
                    if transformed_op.type == "no-op":
                        break
                    
                    try:
                        transformed_op, _ = ot_engine.transform(transformed_op, server_op)
                    except Exception as e:
                        conflict_found = True
                        conflicts += 1
                        logger.error(f"Conflict found during sync: {e}")
                        break
                
                if conflict_found:
                    # Resolve conflict based on strategy
                    resolved_op = await self._resolve_conflict(transformed_op, server_ops[-1] if server_ops else None)
                    if resolved_op.type != "no-op":
                        resolved_ops.append(resolved_op)
                elif transformed_op.type != "no-op":
                    resolved_ops.append(transformed_op)
            
            # Apply resolved operations to the document
            for op in resolved_ops:
                sync_manager.add_operation(document_id, op)
            
            # Clear offline operations after successful sync
            del self.offline_operations[document_id][client_id]
            
            progress.status = "complete"
            progress.conflicts = conflicts
            
            logger.info(f"Offline sync completed: document={document_id}, client={client_id}, processed={processed}, conflicts={conflicts}")
            
            return progress, resolved_ops
            
        finally:
            # Mark sync as complete
            if document_id in self.sync_in_progress and client_id in self.sync_in_progress[document_id]:
                del self.sync_in_progress[document_id][client_id]
            
            if document_id in self.sync_in_progress and not self.sync_in_progress[document_id]:
                del self.sync_in_progress[document_id]
    
    async def _resolve_conflict(self, client_op: Any, server_op: Optional[Any]) -> Any:
        """
        Resolve a conflict between client and server operations.
        
        Args:
            client_op: Client operation
            server_op: Server operation
            
        Returns:
            Resolved operation
        """
        if self.conflict_resolution_strategy == "client_first":
            # Client operation takes precedence
            return client_op
        elif self.conflict_resolution_strategy == "server_first":
            # Server operation takes precedence (discard client op)
            return type('Operation', (), {'type': 'no-op'})()
        else:
            # Manual resolution needed (simplified - return client op)
            return client_op
    
    def set_conflict_resolution_strategy(self, strategy: str) -> None:
        """
        Set conflict resolution strategy.
        
        Args:
            strategy: Resolution strategy (client_first, server_first, manual)
        """
        if strategy in ["client_first", "server_first", "manual"]:
            self.conflict_resolution_strategy = strategy
            logger.info(f"Set conflict resolution strategy to: {strategy}")
        else:
            logger.warning(f"Invalid conflict resolution strategy: {strategy}")
    
    def is_sync_in_progress(self, document_id: str, client_id: str) -> bool:
        """
        Check if synchronization is in progress for a client.
        
        Args:
            document_id: Document ID
            client_id: Client ID
            
        Returns:
            True if sync is in progress, False otherwise
        """
        return document_id in self.sync_in_progress and client_id in self.sync_in_progress[document_id]
    
    def clear_offline_operations(self, document_id: str, client_id: str) -> None:
        """
        Clear all cached offline operations for a client and document.
        
        Args:
            document_id: Document ID
            client_id: Client ID
        """
        if document_id in self.offline_operations and client_id in self.offline_operations[document_id]:
            del self.offline_operations[document_id][client_id]
            logger.info(f"Cleared offline operations: document={document_id}, client={client_id}")
