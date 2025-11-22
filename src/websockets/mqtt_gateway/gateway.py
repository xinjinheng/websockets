"""MQTT gateway core implementation."""

import asyncio
import logging
import json
from typing import Dict, Any, Optional, Set

import paho.mqtt.client as mqtt

from websockets.asyncio.server import serve, ServerConnection
from websockets.uri import parse_uri

from .protocol_mapper import ProtocolMapper
from .session_manager import SessionManager
from .traffic_adapter import TrafficAdapter
from .auth_manager import AuthManager
from .monitoring import MonitoringManager

logger = logging.getLogger("websockets.mqtt_gateway")


class MQTTGateway:
    """
    WebSocket to MQTT protocol conversion gateway.
    
    Args:
        ws_address: WebSocket server address
        mqtt_broker: MQTT broker address
        mqtt_port: MQTT broker port
        config_file: Path to protocol mapping configuration file
    """
    
    def __init__(
        self,
        ws_address: str = "ws://localhost:8080",
        mqtt_broker: str = "localhost",
        mqtt_port: int = 1883,
        config_file: str = "mqtt_gateway_config.json"
    ):
        self.ws_address = ws_address
        self.mqtt_broker = mqtt_broker
        self.mqtt_port = mqtt_port
        self.config_file = config_file
        
        # Gateway components
        self.protocol_mapper = ProtocolMapper(config_file)
        self.session_manager = SessionManager()
        self.traffic_adapter = TrafficAdapter()
        self.auth_manager = AuthManager()
        self.monitoring = MonitoringManager()
        
        # WebSocket server
        self.ws_server_task: Optional[asyncio.Task] = None
        self.ws_connections: Set[ServerConnection] = set()
        
        # MQTT client
        self.mqtt_client: Optional[mqtt.Client] = None
        self.mqtt_connected = False
        
        # Session mapping
        self.ws_to_session: Dict[ServerConnection, str] = {}  # ws_conn -> session_id
        self.session_to_ws: Dict[str, ServerConnection] = {}  # session_id -> ws_conn
        
    async def start(self) -> None:
        """Start the MQTT gateway."""
        logger.info("Starting MQTT gateway...")
        
        # Load protocol mapping configuration
        await self.protocol_mapper.load_config()
        
        # Start WebSocket server
        uri = parse_uri(self.ws_address)
        if uri.port is None:
            uri.port = 8080
        
        self.ws_server_task = asyncio.create_task(
            serve(self.handle_ws_connection, uri.host, uri.port)
        )
        
        # Start MQTT client
        await self.start_mqtt_client()
        
        # Start monitoring
        await self.monitoring.start()
        
        logger.info(f"MQTT gateway started successfully - WebSocket: {self.ws_address}, MQTT: {self.mqtt_broker}:{self.mqtt_port}")
    
    async def start_mqtt_client(self) -> None:
        """Start the MQTT client and connect to broker."""
        def on_connect(client, userdata, flags, rc):
            if rc == 0:
                self.mqtt_connected = True
                logger.info(f"Connected to MQTT broker {self.mqtt_broker}:{self.mqtt_port}")
                # Subscribe to all relevant topics
                # TODO: Implement dynamic subscription based on sessions
            else:
                logger.error(f"Failed to connect to MQTT broker, return code {rc}")
        
        def on_message(client, userdata, msg):
            # Handle incoming MQTT messages
            asyncio.create_task(self.handle_mqtt_message(msg))
        
        def on_disconnect(client, userdata, rc):
            self.mqtt_connected = False
            logger.warning(f"Disconnected from MQTT broker, return code {rc}")
        
        # Create MQTT client
        self.mqtt_client = mqtt.Client()
        self.mqtt_client.on_connect = on_connect
        self.mqtt_client.on_message = on_message
        self.mqtt_client.on_disconnect = on_disconnect
        
        # Connect to MQTT broker
        try:
            self.mqtt_client.connect(self.mqtt_broker, self.mqtt_port, 60)
            self.mqtt_client.loop_start()
        except Exception as e:
            logger.error(f"Failed to connect to MQTT broker: {e}")
            raise
    
    async def handle_ws_connection(self, ws_conn: ServerConnection) -> None:
        """Handle incoming WebSocket connection."""
        logger.info(f"New WebSocket connection from {ws_conn.remote_address}")
        
        # Add to connections set
        self.ws_connections.add(ws_conn)
        
        try:
            # Authenticate WebSocket client
            # TODO: Implement WebSocket authentication
            session_id = self.session_manager.create_session()
            
            # Map WebSocket connection to session
            self.ws_to_session[ws_conn] = session_id
            self.session_to_ws[session_id] = ws_conn
            
            logger.info(f"Created session {session_id} for WebSocket connection")
            
            # Handle WebSocket messages
            async for message in ws_conn:
                await self.handle_ws_message(ws_conn, message)
                
        except Exception as e:
            logger.error(f"Error handling WebSocket connection: {e}")
        finally:
            # Clean up
            await self.cleanup_ws_connection(ws_conn)
    
    async def handle_ws_message(self, ws_conn: ServerConnection, message: str) -> None:
        """Handle incoming WebSocket message."""
        session_id = self.ws_to_session.get(ws_conn)
        if not session_id:
            logger.error("Received message from unknown WebSocket connection")
            return
        
        # Record message for monitoring
        self.monitoring.record_ws_message(len(message))
        
        try:
            # Parse WebSocket message
            ws_msg = json.loads(message)
            
            # Map WebSocket message to MQTT
            mqtt_msgs = await self.protocol_mapper.ws_to_mqtt(ws_msg, session_id)
            
            # Apply traffic adaptation (batch messages if needed)
            adapted_mqtt_msgs = await self.traffic_adapter.adapt_ws_to_mqtt(mqtt_msgs)
            
            # Publish MQTT messages
            for mqtt_msg in adapted_mqtt_msgs:
                await self.publish_mqtt_message(mqtt_msg)
                
            # Record successful conversion
            self.monitoring.record_conversion_success()
            
        except json.JSONDecodeError:
            logger.error("Failed to parse WebSocket message as JSON")
            self.monitoring.record_conversion_error("json_decode_error")
        except Exception as e:
            logger.error(f"Failed to process WebSocket message: {e}")
            self.monitoring.record_conversion_error("processing_error")
    
    async def handle_mqtt_message(self, mqtt_msg: mqtt.MQTTMessage) -> None:
        """Handle incoming MQTT message."""
        # Record message for monitoring
        self.monitoring.record_mqtt_message(len(mqtt_msg.payload))
        
        try:
            # Map MQTT message to WebSocket
            ws_msgs = await self.protocol_mapper.mqtt_to_ws(mqtt_msg)
            
            # Apply traffic adaptation (split large messages if needed)
            adapted_ws_msgs = await self.traffic_adapter.adapt_mqtt_to_ws(ws_msgs)
            
            # Send WebSocket messages to relevant clients
            for ws_msg in adapted_ws_msgs:
                await self.send_ws_message(ws_msg)
                
            # Record successful conversion
            self.monitoring.record_conversion_success()
            
        except Exception as e:
            logger.error(f"Failed to process MQTT message: {e}")
            self.monitoring.record_conversion_error("processing_error")
    
    async def publish_mqtt_message(self, mqtt_msg: Dict[str, Any]) -> None:
        """Publish MQTT message to broker."""
        if not self.mqtt_client or not self.mqtt_connected:
            logger.error("MQTT client not connected, cannot publish message")
            return
        
        topic = mqtt_msg["topic"]
        payload = mqtt_msg["payload"]
        qos = mqtt_msg.get("qos", 0)
        retain = mqtt_msg.get("retain", False)
        
        try:
            self.mqtt_client.publish(topic, payload, qos, retain)
        except Exception as e:
            logger.error(f"Failed to publish MQTT message: {e}")
    
    async def send_ws_message(self, ws_msg: Dict[str, Any]) -> None:
        """Send WebSocket message to clients."""
        # Get target session IDs from message
        session_ids = ws_msg.get("session_ids", [])
        
        for session_id in session_ids:
            if session_id not in self.session_to_ws:
                continue
            
            ws_conn = self.session_to_ws[session_id]
            
            try:
                await ws_conn.send(json.dumps(ws_msg["message"]))
            except Exception as e:
                logger.error(f"Failed to send WebSocket message: {e}")
    
    async def cleanup_ws_connection(self, ws_conn: ServerConnection) -> None:
        """Clean up WebSocket connection resources."""
        # Remove from connections set
        if ws_conn in self.ws_connections:
            self.ws_connections.remove(ws_conn)
        
        # Get session ID
        session_id = self.ws_to_session.get(ws_conn)
        if session_id:
            # Clean up session
            await self.session_manager.cleanup_session(session_id)
            
            # Remove mappings
            del self.ws_to_session[ws_conn]
            if session_id in self.session_to_ws:
                del self.session_to_ws[session_id]
            
            logger.info(f"Cleaned up session {session_id} for WebSocket connection")
    
    async def stop(self) -> None:
        """Stop the MQTT gateway."""
        logger.info("Stopping MQTT gateway...")
        
        # Stop WebSocket server
        if self.ws_server_task:
            self.ws_server_task.cancel()
            try:
                await self.ws_server_task
            except asyncio.CancelledError:
                pass
        
        # Stop MQTT client
        if self.mqtt_client:
            self.mqtt_client.loop_stop()
            self.mqtt_client.disconnect()
        
        # Stop monitoring
        await self.monitoring.stop()
        
        # Clean up all sessions
        for session_id in list(self.session_to_ws.keys()):
            await self.session_manager.cleanup_session(session_id)
        
        logger.info("MQTT gateway stopped successfully")
