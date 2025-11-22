"""Synchronization manager for collaborative editing."""

import logging
import json
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

logger = logging.getLogger("websockets.collab_edit.sync_manager")


@dataclass
class SyncState:
    """Synchronization state for a client."""
    client_id: str
    document_id: str
    version: int
    last_operation_id: str
    last_sync_time: float


class SyncManager:
    """
    Synchronization manager that handles:
    1. Incremental synchronization
    2. Differential transmission
    3. Operation ordering
    """
    
    def __init__(self):
        self.document_states: Dict[str, Any] = {}  # document_id -> current state
        self.document_versions: Dict[str, int] = {}  # document_id -> version
        self.operation_logs: Dict[str, List[Any]] = {}  # document_id -> list of operations
        self.client_sync_states: Dict[str, Dict[str, SyncState]] = {}  # document_id -> client_id -> SyncState
    
    def create_document(self, document_id: str, initial_state: Any) -> None:
        """
        Create a new document.
        
        Args:
            document_id: Document ID
            initial_state: Initial document state
        """
        self.document_states[document_id] = initial_state
        self.document_versions[document_id] = 0
        self.operation_logs[document_id] = []
        self.client_sync_states[document_id] = {}
        
        logger.info(f"Created new document: {document_id}")
    
    def get_document_state(self, document_id: str) -> Optional[Any]:
        """
        Get current document state.
        
        Args:
            document_id: Document ID
            
        Returns:
            Current document state or None if not found
        """
        return self.document_states.get(document_id)
    
    def get_document_version(self, document_id: str) -> int:
        """
        Get current document version.
        
        Args:
            document_id: Document ID
            
        Returns:
            Current document version
        """
        return self.document_versions.get(document_id, 0)
    
    def add_operation(self, document_id: str, operation: Any) -> None:
        """
        Add an operation to the document's operation log.
        
        Args:
            document_id: Document ID
            operation: Operation to add
        """
        if document_id not in self.operation_logs:
            self.operation_logs[document_id] = []
        
        self.operation_logs[document_id].append(operation)
        
        # Update document version
        self.document_versions[document_id] = self.document_versions.get(document_id, 0) + 1
        
        logger.info(f"Added operation to document {document_id}: {operation.type} at {operation.position}")
    
    def get_operations_since(self, document_id: str, version: int) -> List[Any]:
        """
        Get all operations since a specific version.
        
        Args:
            document_id: Document ID
            version: Version number
            
        Returns:
            List of operations since the specified version
        """
        if document_id not in self.operation_logs:
            return []
        
        current_version = self.document_versions.get(document_id, 0)
        if version >= current_version:
            return []
        
        # Calculate the index of the first operation to return
        start_index = version
        return self.operation_logs[document_id][start_index:]
    
    def update_client_sync_state(self, document_id: str, client_id: str, sync_state: SyncState) -> None:
        """
        Update client synchronization state.
        
        Args:
            document_id: Document ID
            client_id: Client ID
            sync_state: New synchronization state
        """
        if document_id not in self.client_sync_states:
            self.client_sync_states[document_id] = {}
        
        self.client_sync_states[document_id][client_id] = sync_state
    
    def get_client_sync_state(self, document_id: str, client_id: str) -> Optional[SyncState]:
        """
        Get client synchronization state.
        
        Args:
            document_id: Document ID
            client_id: Client ID
            
        Returns:
            Client synchronization state or None if not found
        """
        if document_id not in self.client_sync_states:
            return None
        
        return self.client_sync_states[document_id].get(client_id)
    
    def compute_diff(self, old_state: Any, new_state: Any, content_type: str = "text") -> Any:
        """
        Compute the difference between two document states.
        
        Args:
            old_state: Old document state
            new_state: New document state
            content_type: Content type
            
        Returns:
            Difference object
        """
        if content_type == "text":
            return self._compute_text_diff(old_state, new_state)
        elif content_type == "table":
            return self._compute_table_diff(old_state, new_state)
        elif content_type == "vector":
            return self._compute_vector_diff(old_state, new_state)
        
        return {"type": "full", "content": new_state}
    
    def _compute_text_diff(self, old_text: str, new_text: str) -> Dict[str, Any]:
        """
        Compute text difference using Myers algorithm (simplified).
        
        Args:
            old_text: Old text
            new_text: New text
            
        Returns:
            Text difference object
        """
        # Simplified diff implementation
        # TODO: Implement proper Myers algorithm for text diff
        if old_text == new_text:
            return {"type": "no-change"}
        
        # For simplicity, return full content if there are differences
        # In production, this should return a proper diff
        return {"type": "full", "content": new_text}
    
    def _compute_table_diff(self, old_table: List[List[Any]], new_table: List[List[Any]]) -> Dict[str, Any]:
        """
        Compute table difference.
        
        Args:
            old_table: Old table
            new_table: New table
            
        Returns:
            Table difference object
        """
        # Simplified table diff implementation
        diffs = []
        
        # Check rows
        max_rows = max(len(old_table), len(new_table))
        for row in range(max_rows):
            if row >= len(old_table):
                # New row added
                diffs.append({"type": "insert-row", "row": row, "content": new_table[row]})
            elif row >= len(new_table):
                # Row deleted
                diffs.append({"type": "delete-row", "row": row})
            else:
                # Check columns
                max_cols = max(len(old_table[row]), len(new_table[row]))
                for col in range(max_cols):
                    if col >= len(old_table[row]):
                        # New column added
                        diffs.append({"type": "insert-col", "row": row, "col": col, "content": new_table[row][col]})
                    elif col >= len(new_table[row]):
                        # Column deleted
                        diffs.append({"type": "delete-col", "row": row, "col": col})
                    elif old_table[row][col] != new_table[row][col]:
                        # Cell updated
                        diffs.append({"type": "update-cell", "row": row, "col": col, "content": new_table[row][col]})
        
        return {"type": "table-diff", "diffs": diffs}
    
    def _compute_vector_diff(self, old_shapes: List[Dict[str, Any]], new_shapes: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Compute vector graphics difference.
        
        Args:
            old_shapes: Old shapes
            new_shapes: New shapes
            
        Returns:
            Vector graphics difference object
        """
        # Simplified vector diff implementation
        diffs = []
        
        # Create ID maps
        old_shape_map = {shape["id"]: shape for shape in old_shapes}
        new_shape_map = {shape["id"]: shape for shape in new_shapes}
        
        # Check for deleted shapes
        for shape_id in old_shape_map:
            if shape_id not in new_shape_map:
                diffs.append({"type": "delete-shape", "id": shape_id})
        
        # Check for added or updated shapes
        for shape_id in new_shape_map:
            new_shape = new_shape_map[shape_id]
            if shape_id not in old_shape_map:
                diffs.append({"type": "add-shape", "content": new_shape})
            else:
                old_shape = old_shape_map[shape_id]
                if old_shape != new_shape:
                    diffs.append({"type": "update-shape", "id": shape_id, "content": new_shape})
        
        return {"type": "vector-diff", "diffs": diffs}
    
    def apply_diff(self, document: Any, diff: Dict[str, Any], content_type: str = "text") -> Any:
        """
        Apply a difference to a document state.
        
        Args:
            document: Current document state
            diff: Difference object
            content_type: Content type
            
        Returns:
            Updated document state
        """
        if diff["type"] == "full":
            return diff["content"]
        
        if content_type == "text":
            return document
        
        elif content_type == "table":
            return self._apply_table_diff(document, diff)
        
        elif content_type == "vector":
            return self._apply_vector_diff(document, diff)
        
        return document
    
    def _apply_table_diff(self, table: List[List[Any]], diff: Dict[str, Any]) -> List[List[Any]]:
        """
        Apply table difference.
        
        Args:
            table: Current table state
            diff: Table difference object
            
        Returns:
            Updated table state
        """
        new_table = [row.copy() for row in table]
        
        for d in diff["diffs"]:
            if d["type"] == "insert-row":
                new_table.insert(d["row"], d["content"])
            elif d["type"] == "delete-row":
                if d["row"] < len(new_table):
                    del new_table[d["row"]]
            elif d["type"] == "insert-col":
                if d["row"] < len(new_table):
                    new_table[d["row"]].insert(d["col"], d["content"])
            elif d["type"] == "delete-col":
                if d["row"] < len(new_table) and d["col"] < len(new_table[d["row"]]):
                    del new_table[d["row"]][d["col"]]
            elif d["type"] == "update-cell":
                if d["row"] < len(new_table) and d["col"] < len(new_table[d["row"]]):
                    new_table[d["row"]][d["col"]] = d["content"]
        
        return new_table
    
    def _apply_vector_diff(self, shapes: List[Dict[str, Any]], diff: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Apply vector graphics difference.
        
        Args:
            shapes: Current shapes state
            diff: Vector graphics difference object
            
        Returns:
            Updated shapes state
        """
        new_shapes = [shape.copy() for shape in shapes]
        
        for d in diff["diffs"]:
            if d["type"] == "add-shape":
                new_shapes.append(d["content"])
            elif d["type"] == "delete-shape":
                new_shapes = [shape for shape in new_shapes if shape["id"] != d["id"]]
            elif d["type"] == "update-shape":
                for i, shape in enumerate(new_shapes):
                    if shape["id"] == d["id"]:
                        new_shapes[i] = d["content"]
                        break
        
        return new_shapes
