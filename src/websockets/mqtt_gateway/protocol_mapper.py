"""Protocol mapping rule engine for WebSocket to MQTT conversion."""

import json
import logging
import os
from typing import Dict, Any, List

logger = logging.getLogger("websockets.mqtt_gateway.protocol_mapper")


class ProtocolMapper:
    """
    Protocol mapping rule engine that maps WebSocket messages to MQTT messages and vice versa.
    
    Args:
        config_file: Path to protocol mapping configuration file
    """
    
    def __init__(self, config_file: str):
        self.config_file = config_file
        self.config: Dict[str, Any] = {
            "ws_to_mqtt": [],
            "mqtt_to_ws": [],
            "default_qos": 0,
            "default_retain": False
        }
        
    async def load_config(self) -> None:
        """Load protocol mapping configuration from file."""
        if os.path.exists(self.config_file):
            try:
                with open(self.config_file, "r") as f:
                    self.config = json.load(f)
                logger.info(f"Loaded protocol mapping configuration from {self.config_file}")
            except json.JSONDecodeError as e:
                logger.error(f"Failed to parse configuration file: {e}")
                # Use default configuration
        else:
            logger.warning(f"Configuration file {self.config_file} not found, using default configuration")
    
    async def save_config(self) -> None:
        """Save protocol mapping configuration to file."""
        try:
            with open(self.config_file, "w") as f:
                json.dump(self.config, f, indent=2)
            logger.info(f"Saved protocol mapping configuration to {self.config_file}")
        except Exception as e:
            logger.error(f"Failed to save configuration file: {e}")
    
    async def update_config(self, new_config: Dict[str, Any]) -> None:
        """Update protocol mapping configuration."""
        self.config.update(new_config)
        await self.save_config()
    
    async def ws_to_mqtt(self, ws_msg: Dict[str, Any], session_id: str) -> List[Dict[str, Any]]:
        """
        Map WebSocket message to MQTT messages based on configured rules.
        
        Args:
            ws_msg: WebSocket message
            session_id: Session ID
            
        Returns:
            List of MQTT messages
        """
        mqtt_messages = []
        
        # Find matching WebSocket to MQTT rules
        for rule in self.config.get("ws_to_mqtt", []):
            if await self._match_ws_rule(ws_msg, rule):
                mqtt_msg = await self._apply_ws_to_mqtt_rule(ws_msg, rule, session_id)
                mqtt_messages.append(mqtt_msg)
        
        # If no rules match, use default mapping
        if not mqtt_messages:
            mqtt_msg = await self._default_ws_to_mqtt(ws_msg, session_id)
            mqtt_messages.append(mqtt_msg)
        
        return mqtt_messages
    
    async def mqtt_to_ws(self, mqtt_msg: Any) -> List[Dict[str, Any]]:
        """
        Map MQTT message to WebSocket messages based on configured rules.
        
        Args:
            mqtt_msg: MQTT message
            
        Returns:
            List of WebSocket messages
        """
        ws_messages = []
        
        # Find matching MQTT to WebSocket rules
        for rule in self.config.get("mqtt_to_ws", []):
            if await self._match_mqtt_rule(mqtt_msg, rule):
                ws_msg = await self._apply_mqtt_to_ws_rule(mqtt_msg, rule)
                ws_messages.append(ws_msg)
        
        # If no rules match, use default mapping
        if not ws_messages:
            ws_msg = await self._default_mqtt_to_ws(mqtt_msg)
            ws_messages.append(ws_msg)
        
        return ws_messages
    
    async def _match_ws_rule(self, ws_msg: Dict[str, Any], rule: Dict[str, Any]) -> bool:
        """Check if WebSocket message matches a rule."""
        # Simple matching based on message type
        if "message_type" in rule:
            return ws_msg.get("type") == rule["message_type"]
        return True
    
    async def _apply_ws_to_mqtt_rule(self, ws_msg: Dict[str, Any], rule: Dict[str, Any], session_id: str) -> Dict[str, Any]:
        """Apply WebSocket to MQTT mapping rule."""
        topic = rule["mqtt_topic"].format(session_id=session_id, **ws_msg)
        payload = json.dumps(ws_msg)
        
        return {
            "topic": topic,
            "payload": payload,
            "qos": rule.get("qos", self.config.get("default_qos", 0)),
            "retain": rule.get("retain", self.config.get("default_retain", False))
        }
    
    async def _default_ws_to_mqtt(self, ws_msg: Dict[str, Any], session_id: str) -> Dict[str, Any]:
        """Default WebSocket to MQTT mapping."""
        # Default topic format: ws/{session_id}/{message_type}
        message_type = ws_msg.get("type", "unknown")
        topic = f"ws/{session_id}/{message_type}"
        
        return {
            "topic": topic,
            "payload": json.dumps(ws_msg),
            "qos": self.config.get("default_qos", 0),
            "retain": self.config.get("default_retain", False)
        }
    
    async def _match_mqtt_rule(self, mqtt_msg: Any, rule: Dict[str, Any]) -> bool:
        """Check if MQTT message matches a rule."""
        # Simple topic matching
        if "mqtt_topic" in rule:
            # Basic wildcard support (only # at the end)
            rule_topic = rule["mqtt_topic"]
            if rule_topic.endswith("#"):
                prefix = rule_topic[:-1]
                return mqtt_msg.topic.startswith(prefix)
            else:
                return mqtt_msg.topic == rule_topic
        return True
    
    async def _apply_mqtt_to_ws_rule(self, mqtt_msg: Any, rule: Dict[str, Any]) -> Dict[str, Any]:
        """Apply MQTT to WebSocket mapping rule."""
        # Extract session ID from topic if possible
        session_id = ""
        if "/" in mqtt_msg.topic:
            parts = mqtt_msg.topic.split("/")
            if len(parts) >= 2 and parts[0] == "ws":
                session_id = parts[1]
        
        try:
            payload = json.loads(mqtt_msg.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = mqtt_msg.payload.decode("utf-8", errors="replace")
        
        return {
            "session_ids": [session_id] if session_id else [],
            "message": {
                "type": "mqtt_message",
                "topic": mqtt_msg.topic,
                "payload": payload,
                "qos": mqtt_msg.qos,
                "retain": mqtt_msg.retain
            }
        }
    
    async def _default_mqtt_to_ws(self, mqtt_msg: Any) -> Dict[str, Any]:
        """Default MQTT to WebSocket mapping."""
        try:
            payload = json.loads(mqtt_msg.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = mqtt_msg.payload.decode("utf-8", errors="replace")
        
        return {
            "session_ids": [],  # Broadcast to all sessions by default
            "message": {
                "type": "mqtt_message",
                "topic": mqtt_msg.topic,
                "payload": payload,
                "qos": mqtt_msg.qos,
                "retain": mqtt_msg.retain
            }
        }
