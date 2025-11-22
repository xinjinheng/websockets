"""Session state management for cross-protocol connections."""

import uuid
import logging
from typing import Dict, Any, Optional, List
from datetime import datetime, timedelta

logger = logging.getLogger("websockets.mqtt_gateway.session_manager")


class SessionManager:
    """
    Manages session state for cross-protocol connections.
    Tracks message ID mappings, QoS confirmations, and reconnection positions.
    """
    
    def __init__(self):
        self.sessions: Dict[str, Dict[str, Any]] = {}  # session_id -> session_data
        self.message_id_mappings: Dict[str, Dict[int, int]] = {}  # session_id -> (ws_msg_id -> mqtt_msg_id)
        self.qos_confirmations: Dict[str, Dict[int, Dict[str, Any]]] = {}  # session_id -> (msg_id -> confirmation_data)
        self.reconnection_data: Dict[str, Dict[str, Any]] = {}  # session_id -> reconnection_info
        
        # Configuration
        self.session_timeout = timedelta(minutes=30)
        self.max_message_cache = 1000  # Maximum number of messages to cache for reconnection
    
    def create_session(self) -> str:
        """Create a new session."""
        session_id = str(uuid.uuid4())
        
        self.sessions[session_id] = {
            "created_at": datetime.now(),
            "last_activity": datetime.now(),
            "ws_connected": True,
            "mqtt_subscriptions": [],  # List of MQTT topics subscribed
            "message_cache": [],  # Cached messages for reconnection
            "next_ws_msg_id": 1,
            "next_mqtt_msg_id": 1
        }
        
        self.message_id_mappings[session_id] = {}
        self.qos_confirmations[session_id] = {}
        self.reconnection_data[session_id] = {
            "last_msg_id": 0,
            "reconnect_time": None
        }
        
        logger.info(f"Created new session: {session_id}")
        return session_id
    
    def get_session(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get session data by session ID."""
        if session_id not in self.sessions:
            return None
        
        # Update last activity
        self.sessions[session_id]["last_activity"] = datetime.now()
        return self.sessions[session_id]
    
    async def cleanup_session(self, session_id: str) -> None:
        """Clean up session resources."""
        if session_id in self.sessions:
            del self.sessions[session_id]
        
        if session_id in self.message_id_mappings:
            del self.message_id_mappings[session_id]
        
        if session_id in self.qos_confirmations:
            del self.qos_confirmations[session_id]
        
        if session_id in self.reconnection_data:
            del self.reconnection_data[session_id]
        
        logger.info(f"Cleaned up session: {session_id}")
    
    def map_message_ids(self, session_id: str, ws_msg_id: int, mqtt_msg_id: int) -> None:
        """Map WebSocket message ID to MQTT message ID."""
        if session_id not in self.message_id_mappings:
            return
        
        self.message_id_mappings[session_id][ws_msg_id] = mqtt_msg_id
    
    def get_mqtt_msg_id(self, session_id: str, ws_msg_id: int) -> Optional[int]:
        """Get MQTT message ID from WebSocket message ID."""
        if session_id not in self.message_id_mappings:
            return None
        
        return self.message_id_mappings[session_id].get(ws_msg_id)
    
    def get_ws_msg_id(self, session_id: str, mqtt_msg_id: int) -> Optional[int]:
        """Get WebSocket message ID from MQTT message ID."""
        if session_id not in self.message_id_mappings:
            return None
        
        for ws_id, mqtt_id in self.message_id_mappings[session_id].items():
            if mqtt_id == mqtt_msg_id:
                return ws_id
        
        return None
    
    def add_qos_confirmation(self, session_id: str, msg_id: int, msg_type: str, data: Any) -> None:
        """Add QoS confirmation entry."""
        if session_id not in self.qos_confirmations:
            return
        
        self.qos_confirmations[session_id][msg_id] = {
            "msg_type": msg_type,
            "data": data,
            "timestamp": datetime.now()
        }
    
    def confirm_message(self, session_id: str, msg_id: int) -> Optional[Dict[str, Any]]:
        """Confirm message delivery and remove from confirmation list."""
        if session_id not in self.qos_confirmations:
            return None
        
        if msg_id not in self.qos_confirmations[session_id]:
            return None
        
        confirmed_msg = self.qos_confirmations[session_id][msg_id]
        del self.qos_confirmations[session_id][msg_id]
        return confirmed_msg
    
    def cache_message(self, session_id: str, msg: Any) -> None:
        """Cache message for reconnection."""
        if session_id not in self.sessions:
            return
        
        session = self.sessions[session_id]
        
        # Add message to cache with timestamp
        session["message_cache"].append({
            "timestamp": datetime.now(),
            "message": msg
        })
        
        # Limit cache size
        if len(session["message_cache"]) > self.max_message_cache:
            session["message_cache"].pop(0)
    
    def get_cached_messages(self, session_id: str, since_msg_id: int = 0) -> List[Any]:
        """Get cached messages for reconnection."""
        if session_id not in self.sessions:
            return []
        
        session = self.sessions[session_id]
        return [msg["message"] for msg in session["message_cache"]]
    
    def update_reconnection_info(self, session_id: str, last_msg_id: int) -> None:
        """Update reconnection information."""
        if session_id not in self.reconnection_data:
            return
        
        self.reconnection_data[session_id] = {
            "last_msg_id": last_msg_id,
            "reconnect_time": datetime.now()
        }
    
    def get_reconnection_info(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get reconnection information."""
        return self.reconnection_data.get(session_id)
    
    def subscribe_to_topic(self, session_id: str, topic: str) -> None:
        """Subscribe session to MQTT topic."""
        if session_id not in self.sessions:
            return
        
        session = self.sessions[session_id]
        if topic not in session["mqtt_subscriptions"]:
            session["mqtt_subscriptions"].append(topic)
            logger.info(f"Session {session_id} subscribed to topic: {topic}")
    
    def unsubscribe_from_topic(self, session_id: str, topic: str) -> None:
        """Unsubscribe session from MQTT topic."""
        if session_id not in self.sessions:
            return
        
        session = self.sessions[session_id]
        if topic in session["mqtt_subscriptions"]:
            session["mqtt_subscriptions"].remove(topic)
            logger.info(f"Session {session_id} unsubscribed from topic: {topic}")
    
    def get_subscriptions(self, session_id: str) -> List[str]:
        """Get session's MQTT subscriptions."""
        if session_id not in self.sessions:
            return []
        
        return self.sessions[session_id]["mqtt_subscriptions"]
