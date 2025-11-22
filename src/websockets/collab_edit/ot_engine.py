"""Operation Transformation (OT) engine for real-time collaborative editing."""

import uuid
import logging
from dataclasses import dataclass, field
from typing import Any, Tuple, Dict, List, Callable, Optional
from abc import ABC, abstractmethod

logger = logging.getLogger("websockets.collab_edit.ot_engine")


@dataclass
class Operation:
    """
    Represents a single editing operation.
    
    Args:
        type: Operation type (insert, delete, update)
        content_type: Type of content (text, table, vector)
        position: Position where the operation is applied
        content: Content to insert/update
        user_id: ID of the user who performed the operation
        timestamp: Time when the operation was performed
        document_id: ID of the document being edited
        operation_id: Unique ID for the operation
    """
    type: str  # insert, delete, update
    content_type: str  # text, table, vector
    position: Any  # Depends on content type (int for text, tuple for table)
    content: Any  # Content to insert/update
    user_id: str
    timestamp: float
    document_id: str
    operation_id: str = field(default_factory=lambda: str(uuid.uuid4()))


class OTStrategy(ABC):
    """Abstract base class for OT strategies."""
    
    @abstractmethod
    def transform(self, op1: Operation, op2: Operation) -> Tuple[Operation, Operation]:
        """
        Transform two concurrent operations to resolve conflicts.
        
        Args:
            op1: First operation
            op2: Second operation
            
        Returns:
            Tuple of transformed operations
        """
        pass
    
    @abstractmethod
    def compose(self, op1: Operation, op2: Operation) -> Operation:
        """
        Compose two consecutive operations into a single operation.
        
        Args:
            op1: First operation
            op2: Second operation
            
        Returns:
            Composed operation
        """
        pass


class TextOTStrategy(OTStrategy):
    """OT strategy for text content."""
    
    def transform(self, op1: Operation, op2: Operation) -> Tuple[Operation, Operation]:
        """Transform text operations."""
        if op1.content_type != "text" or op2.content_type != "text":
            raise ValueError("Both operations must be text operations")
        
        new_op1 = op1.copy()
        new_op2 = op2.copy()
        
        if op1.type == "insert" and op2.type == "insert":
            # Both insert operations
            if op1.position < op2.position:
                # op1 happens first, op2's position increases by 1
                new_op2.position += 1
            elif op1.position > op2.position:
                # op2 happens first, op1's position increases by 1
                new_op1.position += 1
            else:
                # Same position, use user_id as tiebreaker
                if op1.user_id < op2.user_id:
                    new_op2.position += 1
                else:
                    new_op1.position += 1
        
        elif op1.type == "delete" and op2.type == "delete":
            # Both delete operations
            if op1.position < op2.position:
                new_op2.position -= 1
            elif op1.position > op2.position:
                new_op1.position -= 1
            else:
                # Same position, both deletes cancel each other
                new_op1.type = "no-op"
                new_op2.type = "no-op"
        
        elif op1.type == "insert" and op2.type == "delete":
            # Insert and delete
            if op1.position <= op2.position:
                new_op2.position += 1
        
        elif op1.type == "delete" and op2.type == "insert":
            # Delete and insert
            if op1.position < op2.position:
                new_op2.position -= 1
        
        return new_op1, new_op2
    
    def compose(self, op1: Operation, op2: Operation) -> Operation:
        """Compose text operations."""
        if op1.content_type != "text" or op2.content_type != "text":
            raise ValueError("Both operations must be text operations")
        
        if op1.type == "insert" and op2.type == "insert":
            # Compose two inserts
            if op1.position <= op2.position:
                new_position = op1.position
                new_content = op1.content + op2.content
            else:
                new_position = op2.position
                new_content = op2.content + op1.content
            
            return Operation(
                type="insert",
                content_type="text",
                position=new_position,
                content=new_content,
                user_id=op2.user_id,
                timestamp=op2.timestamp,
                document_id=op2.document_id
            )
        
        elif op1.type == "delete" and op2.type == "delete":
            # Compose two deletes
            if op1.position < op2.position:
                new_position = op1.position
            else:
                new_position = op2.position
            
            return Operation(
                type="delete",
                content_type="text",
                position=new_position,
                content="",
                user_id=op2.user_id,
                timestamp=op2.timestamp,
                document_id=op2.document_id
            )
        
        # For other cases, return op2 as is (simplified)
        return op2


class TableOTStrategy(OTStrategy):
    """OT strategy for table content."""
    
    def transform(self, op1: Operation, op2: Operation) -> Tuple[Operation, Operation]:
        """Transform table operations."""
        # Simplified table OT implementation
        # TODO: Implement proper table OT logic
        return op1, op2
    
    def compose(self, op1: Operation, op2: Operation) -> Operation:
        """Compose table operations."""
        # Simplified table OT implementation
        # TODO: Implement proper table OT logic
        return op2


class VectorGraphicsOTStrategy(OTStrategy):
    """OT strategy for vector graphics content."""
    
    def transform(self, op1: Operation, op2: Operation) -> Tuple[Operation, Operation]:
        """Transform vector graphics operations."""
        # Simplified vector graphics OT implementation
        # TODO: Implement proper vector graphics OT logic
        return op1, op2
    
    def compose(self, op1: Operation, op2: Operation) -> Operation:
        """Compose vector graphics operations."""
        # Simplified vector graphics OT implementation
        # TODO: Implement proper vector graphics OT logic
        return op2


class OTEngine:
    """
    OT engine that manages different OT strategies for various content types.
    """
    
    def __init__(self):
        self.strategies: Dict[str, OTStrategy] = {
            "text": TextOTStrategy(),
            "table": TableOTStrategy(),
            "vector": VectorGraphicsOTStrategy()
        }
    
    def register_strategy(self, content_type: str, strategy: OTStrategy) -> None:
        """
        Register a new OT strategy for a content type.
        
        Args:
            content_type: Content type identifier
            strategy: OT strategy implementation
        """
        self.strategies[content_type] = strategy
    
    def transform(self, op1: Operation, op2: Operation) -> Tuple[Operation, Operation]:
        """
        Transform two concurrent operations using the appropriate strategy.
        
        Args:
            op1: First operation
            op2: Second operation
            
        Returns:
            Tuple of transformed operations
        """
        if op1.content_type != op2.content_type:
            raise ValueError("Both operations must have the same content type")
        
        content_type = op1.content_type
        if content_type not in self.strategies:
            raise ValueError(f"Unsupported content type: {content_type}")
        
        return self.strategies[content_type].transform(op1, op2)
    
    def compose(self, op1: Operation, op2: Operation) -> Operation:
        """
        Compose two consecutive operations using the appropriate strategy.
        
        Args:
            op1: First operation
            op2: Second operation
            
        Returns:
            Composed operation
        """
        if op1.content_type != op2.content_type:
            raise ValueError("Both operations must have the same content type")
        
        content_type = op1.content_type
        if content_type not in self.strategies:
            raise ValueError(f"Unsupported content type: {content_type}")
        
        return self.strategies[content_type].compose(op1, op2)
    
    def apply_operation(self, document: Any, op: Operation) -> Any:
        """
        Apply an operation to a document.
        
        Args:
            document: Current document state
            op: Operation to apply
            
        Returns:
            Updated document state
        """
        content_type = op.content_type
        
        if content_type == "text":
            # Apply text operation
            if op.type == "insert":
                return document[:op.position] + op.content + document[op.position:]
            elif op.type == "delete":
                return document[:op.position] + document[op.position + 1:]
            elif op.type == "update":
                return document[:op.position] + op.content + document[op.position + 1:]
        
        elif content_type == "table":
            # Apply table operation (simplified)
            if isinstance(op.position, tuple) and len(op.position) == 2:
                row, col = op.position
                if op.type == "update":
                    new_table = [row.copy() for row in document]
                    new_table[row][col] = op.content
                    return new_table
        
        elif content_type == "vector":
            # Apply vector graphics operation (simplified)
            if op.type == "update":
                new_shapes = document.copy()
                for shape in new_shapes:
                    if shape["id"] == op.position:
                        shape.update(op.content)
                        break
                return new_shapes
        
        return document
