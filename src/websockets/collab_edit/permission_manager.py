"""Permission manager for collaborative editing."""

import logging
import uuid
from typing import Dict, Any, List, Optional, Callable
from dataclasses import dataclass, field
from collections import defaultdict
from datetime import datetime

logger = logging.getLogger("websockets.collab_edit.permission_manager")


@dataclass
class Role:
    """Represents a role with default permissions."""
    name: str
    permissions: List[Any]  # List of Permission objects
    description: str = ""


@dataclass
class Permission:
    """Represents a permission for a resource."""
    resource: str  # e.g., "document:123", "document:123:table:456:column:789"
    action: str    # e.g., "read", "write", "approve", "delete"
    role: Optional[str] = None  # Role name (mutually exclusive with user_id)
    user_id: Optional[str] = None  # Specific user ID (mutually exclusive with role)
    constraints: Dict[str, Any] = field(default_factory=dict)  # Fine-grained constraints
    permission_id: str = field(default_factory=lambda: str(uuid.uuid4()))


class PermissionManager:
    """
    Permission manager that handles:
    1. Role-based permission management
    2. Fine-grained resource permissions
    3. Permission checking with context constraints
    4. Real-time permission change broadcasting
    """
    
    def __init__(self):
        self.roles = self._initialize_default_roles()
        self.permissions = defaultdict(lambda: defaultdict(list))  # document_id -> resource -> List[Permission]
    
    def _initialize_default_roles(self) -> Dict[str, Role]:
        """Initialize default roles with predefined permissions."""
        return {
            "read-only": Role(
                name="read-only",
                permissions=[
                    Permission(resource="*", action="read"),
                ],
                description="Can only read the document"
            ),
            "edit": Role(
                name="edit",
                permissions=[
                    Permission(resource="*", action="read"),
                    Permission(resource="*", action="write"),
                ],
                description="Can read and edit the document"
            ),
            "approve": Role(
                name="approve",
                permissions=[
                    Permission(resource="*", action="read"),
                    Permission(resource="*", action="write"),
                    Permission(resource="*", action="approve"),
                ],
                description="Can read, edit, and approve changes"
            ),
            "owner": Role(
                name="owner",
                permissions=[
                    Permission(resource="*", action="*"),
                ],
                description="Full control over the document"
            ),
        }
    
    def add_role(self, role: Role) -> None:
        """
        Add a new role.
        
        Args:
            role: Role object to add
        """
        self.roles[role.name] = role
        logger.info(f"Added role: {role.name}")
    
    def remove_role(self, role_name: str) -> None:
        """
        Remove an existing role.
        
        Args:
            role_name: Name of the role to remove
        """
        if role_name in self.roles:
            del self.roles[role_name]
            logger.info(f"Removed role: {role_name}")
    
    def add_permission(self, document_id: str, permission: Permission) -> None:
        """
        Add a permission for a document resource.
        
        Args:
            document_id: Document ID
            permission: Permission object to add
        """
        # Validate permission
        if not permission.role and not permission.user_id:
            raise ValueError("Either role or user_id must be set for a permission")
        
        self.permissions[document_id][permission.resource].append(permission)
        logger.info(f"Added permission: document={document_id}, resource={permission.resource}, action={permission.action}")
    
    def remove_permission(self, document_id: str, permission_id: str) -> None:
        """
        Remove a permission by ID.
        
        Args:
            document_id: Document ID
            permission_id: Permission ID to remove
        """
        for resource in self.permissions[document_id]:
            for i, perm in enumerate(self.permissions[document_id][resource]):
                if perm.permission_id == permission_id:
                    del self.permissions[document_id][resource][i]
                    logger.info(f"Removed permission: document={document_id}, id={permission_id}")
                    return
    
    def check_permission(self, document_id: str, user_id: str, action: str, resource: str, context: Optional[Dict[str, Any]] = None) -> bool:
        """
        Check if a user has permission to perform an action on a resource.
        
        Args:
            document_id: Document ID
            user_id: User ID
            action: Action to perform (read, write, approve, etc.)
            resource: Resource to access
            context: Additional context for constraint checking
            
        Returns:
            True if permission is granted, False otherwise
        """
        # TODO: Integrate with user management system to get user roles
        # For now, assume all users have "edit" role by default
        user_roles = ["edit"]
        
        # Check direct user permissions first
        direct_perms = self._get_user_permissions(document_id, user_id, resource)
        for perm in direct_perms:
            if self._matches_action(perm.action, action) and self._matches_constraints(perm.constraints, context):
                return True
        
        # Check role-based permissions
        for role_name in user_roles:
            if role_name in self.roles:
                role = self.roles[role_name]
                for role_perm in role.permissions:
                    if self._matches_resource(role_perm.resource, resource) and self._matches_action(role_perm.action, action):
                        return True
        
        return False
    
    def _get_user_permissions(self, document_id: str, user_id: str, resource: str) -> List[Permission]:
        """
        Get all direct permissions for a user on a resource.
        
        Args:
            document_id: Document ID
            user_id: User ID
            resource: Resource to check
            
        Returns:
            List of matching permissions
        """
        permissions = []
        for res, perms in self.permissions[document_id].items():
            if self._matches_resource(res, resource):
                for perm in perms:
                    if perm.user_id == user_id:
                        permissions.append(perm)
        return permissions
    
    def _matches_resource(self, perm_resource: str, req_resource: str) -> bool:
        """
        Check if a permission resource matches the requested resource.
        Supports wildcard matching (e.g., "document:123:*" matches "document:123:table:456").
        
        Args:
            perm_resource: Permission resource pattern
            req_resource: Requested resource
            
        Returns:
            True if matches, False otherwise
        """
        perm_parts = perm_resource.split(":")
        req_parts = req_resource.split(":")
        
        for perm_part, req_part in zip(perm_parts, req_parts):
            if perm_part == "*":
                return True
            if perm_part != req_part:
                return False
        
        return len(perm_parts) == len(req_parts)
    
    def _matches_action(self, perm_action: str, req_action: str) -> bool:
        """
        Check if a permission action matches the requested action.
        Supports wildcard action ("*" matches all actions).
        
        Args:
            perm_action: Permission action
            req_action: Requested action
            
        Returns:
            True if matches, False otherwise
        """
        return perm_action == "*" or perm_action == req_action
    
    def _matches_constraints(self, constraints: Dict[str, Any], context: Optional[Dict[str, Any]]) -> bool:
        """
        Check if context matches all permission constraints.
        
        Args:
            constraints: Permission constraints
            context: Request context
            
        Returns:
            True if all constraints are satisfied, False otherwise
        """
        if not constraints or not context:
            return True
        
        for key, value in constraints.items():
            if key not in context:
                return False
            
            ctx_value = context[key]
            if isinstance(value, list):
                if ctx_value not in value:
                    return False
            else:
                if ctx_value != value:
                    return False
        
        return True
    
    def update_permission(self, document_id: str, permission_id: str, updates: Dict[str, Any]) -> Optional[Permission]:
        """
        Update an existing permission.
        
        Args:
            document_id: Document ID
            permission_id: Permission ID to update
            updates: Dictionary of updates
            
        Returns:
            Updated permission or None if not found
        """
        for resource in self.permissions[document_id]:
            for perm in self.permissions[document_id][resource]:
                if perm.permission_id == permission_id:
                    # Update permission fields
                    for key, value in updates.items():
                        if hasattr(perm, key):
                            setattr(perm, key, value)
                    logger.info(f"Updated permission: document={document_id}, id={permission_id}, updates={updates}")
                    return perm
        return None
    
    def get_permissions(self, document_id: str, resource: Optional[str] = None, user_id: Optional[str] = None) -> List[Permission]:
        """
        Get all permissions for a document, optionally filtered by resource or user.
        
        Args:
            document_id: Document ID
            resource: Optional resource filter
            user_id: Optional user ID filter
            
        Returns:
            List of matching permissions
        """
        permissions = []
        for res, perms in self.permissions[document_id].items():
            if resource and not self._matches_resource(res, resource):
                continue
            for perm in perms:
                if user_id and perm.user_id != user_id:
                    continue
                permissions.append(perm)
        return permissions
    
    async def broadcast_permission_change(self, document_id: str, permission: Permission, message_sender: Callable) -> None:
        """
        Broadcast permission change to all document collaborators.
        
        Args:
            document_id: Document ID
            permission: Updated permission
            message_sender: Function to send WebSocket messages to collaborators
        """
        message = {
            "type": "permission_change",
            "document_id": document_id,
            "permission": permission.__dict__,
            "timestamp": datetime.now().isoformat(),
        }
        await message_sender(document_id, message)
        logger.info(f"Broadcasted permission change: document={document_id}, permission={permission.permission_id}")
