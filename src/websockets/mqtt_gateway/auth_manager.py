"""Authentication and authorization manager for protocol gateway."""

import logging
import jwt
from typing import Dict, Any, Optional
from datetime import datetime, timedelta

logger = logging.getLogger("websockets.mqtt_gateway.auth_manager")


class AuthManager:
    """
    Authentication and authorization manager that handles:
    1. JWT token validation
    2. Subscription permission checks
    3. Publish permission checks
    """
    
    def __init__(self):
        self.secret_key = "default_secret_key"  # Should be set from environment variable
        self.algorithm = "HS256"
        self.token_expiry = timedelta(hours=24)
        
        # Permission store
        self.permissions: Dict[str, Dict[str, Any]] = {}  # user_id -> permissions
    
    def set_secret_key(self, secret_key: str) -> None:
        """Set JWT secret key."""
        self.secret_key = secret_key
    
    def set_algorithm(self, algorithm: str) -> None:
        """Set JWT algorithm."""
        self.algorithm = algorithm
    
    def generate_token(self, user_id: str, permissions: Dict[str, Any]) -> str:
        """
        Generate JWT token for user.
        
        Args:
            user_id: User ID
            permissions: User permissions
            
        Returns:
            JWT token string
        """
        # Store permissions
        self.permissions[user_id] = permissions
        
        # Create token payload
        payload = {
            "user_id": user_id,
            "permissions": permissions,
            "exp": datetime.utcnow() + self.token_expiry,
            "iat": datetime.utcnow()
        }
        
        # Generate token
        token = jwt.encode(payload, self.secret_key, algorithm=self.algorithm)
        
        logger.info(f"Generated token for user: {user_id}")
        return token
    
    def validate_token(self, token: str) -> Optional[Dict[str, Any]]:
        """
        Validate JWT token and return payload.
        
        Args:
            token: JWT token string
            
        Returns:
            Token payload if valid, None otherwise
        """
        try:
            payload = jwt.decode(token, self.secret_key, algorithms=[self.algorithm])
            return payload
        except jwt.ExpiredSignatureError:
            logger.error("Token has expired")
            return None
        except jwt.InvalidTokenError:
            logger.error("Invalid token")
            return None
        except Exception as e:
            logger.error(f"Token validation error: {e}")
            return None
    
    def check_subscribe_permission(self, user_id: str, topic: str) -> bool:
        """
        Check if user has permission to subscribe to topic.
        
        Args:
            user_id: User ID
            topic: MQTT topic
            
        Returns:
            True if permission granted, False otherwise
        """
        if user_id not in self.permissions:
            logger.warning(f"User {user_id} not found in permissions store")
            return False
        
        permissions = self.permissions[user_id]
        
        # Check if user has subscribe permission
        if "subscribe" not in permissions:
            return False
        
        # Check if topic is allowed
        allowed_topics = permissions["subscribe"]
        if "*" in allowed_topics:  # Wildcard permission
            return True
        
        # Check exact match and wildcard matches
        for allowed_topic in allowed_topics:
            if self._match_topic(topic, allowed_topic):
                return True
        
        logger.warning(f"User {user_id} does not have permission to subscribe to topic: {topic}")
        return False
    
    def check_publish_permission(self, user_id: str, topic: str) -> bool:
        """
        Check if user has permission to publish to topic.
        
        Args:
            user_id: User ID
            topic: MQTT topic
            
        Returns:
            True if permission granted, False otherwise
        """
        if user_id not in self.permissions:
            logger.warning(f"User {user_id} not found in permissions store")
            return False
        
        permissions = self.permissions[user_id]
        
        # Check if user has publish permission
        if "publish" not in permissions:
            return False
        
        # Check if topic is allowed
        allowed_topics = permissions["publish"]
        if "*" in allowed_topics:  # Wildcard permission
            return True
        
        # Check exact match and wildcard matches
        for allowed_topic in allowed_topics:
            if self._match_topic(topic, allowed_topic):
                return True
        
        logger.warning(f"User {user_id} does not have permission to publish to topic: {topic}")
        return False
    
    def _match_topic(self, topic: str, allowed_topic: str) -> bool:
        """
        Match topic against allowed topic pattern with wildcards.
        
        Args:
            topic: Actual topic
            allowed_topic: Allowed topic pattern
            
        Returns:
            True if topic matches pattern, False otherwise
        """
        # Basic wildcard support
        if allowed_topic.endswith("#"):
            # Match all subtopics
            prefix = allowed_topic[:-1]
            return topic.startswith(prefix)
        elif "+" in allowed_topic:
            # Match single level wildcard
            topic_parts = topic.split("/")
            allowed_parts = allowed_topic.split("/")
            
            if len(topic_parts) != len(allowed_parts):
                return False
            
            for t_part, a_part in zip(topic_parts, allowed_parts):
                if a_part != "+" and t_part != a_part:
                    return False
            
            return True
        else:
            # Exact match
            return topic == allowed_topic
    
    def add_permissions(self, user_id: str, permissions: Dict[str, Any]) -> None:
        """
        Add or update user permissions.
        
        Args:
            user_id: User ID
            permissions: User permissions
        """
        self.permissions[user_id] = permissions
        logger.info(f"Updated permissions for user: {user_id}")
    
    def remove_permissions(self, user_id: str) -> None:
        """
        Remove user permissions.
        
        Args:
            user_id: User ID
        """
        if user_id in self.permissions:
            del self.permissions[user_id]
            logger.info(f"Removed permissions for user: {user_id}")
    
    def get_permissions(self, user_id: str) -> Optional[Dict[str, Any]]:
        """
        Get user permissions.
        
        Args:
            user_id: User ID
            
        Returns:
            User permissions if found, None otherwise
        """
        return self.permissions.get(user_id)
