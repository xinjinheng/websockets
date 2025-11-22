"""Trace manager for WebSocket traffic."""

import logging
import uuid
import time
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

logger = logging.getLogger("websockets.traffic_cleaning.trace_manager")


@dataclass
class TraceEvent:
    """Represents a trace event in a connection's lifecycle."""
    event_id: str
    trace_id: str
    event_type: str  # connect, message, error, close
    timestamp: float
    data: Dict[str, Any]


class TraceManager:
    """
    Trace manager that:
    1. Generates unique trace IDs for each connection
    2. Records connection lifecycle events
    3. Supports distributed tracing integration
    4. Enables anomaly溯源 by IP, user ID, or message features
    """
    
    def __init__(self):
        self.traces: Dict[str, List[TraceEvent]] = {}  # trace_id -> list of events
        self.connection_to_trace: Dict[str, str] = {}  # connection_id -> trace_id
        self.ip_to_traces: Dict[str, List[str]] = {}  # ip -> list of trace_ids
        self.user_to_traces: Dict[str, List[str]] = {}  # user_id -> list of trace_ids
        self.max_events_per_trace = 1000  # Limit number of events per trace
        self.max_trace_age = 3600  # 1 hour - remove old traces
    
    def generate_trace_id(self) -> str:
        """
        Generate a unique trace ID.
        
        Returns:
            Unique trace ID
        """
        return str(uuid.uuid4())
    
    def associate_connection(self, connection_id: str, trace_id: Optional[str] = None, ip: Optional[str] = None, user_id: Optional[str] = None) -> str:
        """
        Associate a connection with a trace ID.
        
        Args:
            connection_id: Connection ID
            trace_id: Optional trace ID (generates new if None)
            ip: Client IP address
            user_id: User ID
            
        Returns:
            Trace ID
        """
        trace_id = trace_id or self.generate_trace_id()
        
        # Store connection to trace mapping
        self.connection_to_trace[connection_id] = trace_id
        
        # Store IP to trace mapping
        if ip:
            if ip not in self.ip_to_traces:
                self.ip_to_traces[ip] = []
            self.ip_to_traces[ip].append(trace_id)
        
        # Store user to trace mapping
        if user_id:
            if user_id not in self.user_to_traces:
                self.user_to_traces[user_id] = []
            self.user_to_traces[user_id].append(trace_id)
        
        logger.info(f"Associated connection: connection_id={connection_id}, trace_id={trace_id}, ip={ip}, user_id={user_id}")
        
        return trace_id
    
    def record_event(self, connection_id: str, event_type: str, data: Dict[str, Any], trace_id: Optional[str] = None) -> None:
        """
        Record an event in a connection's trace.
        
        Args:
            connection_id: Connection ID
            event_type: Event type (connect, message, error, close)
            data: Event data
            trace_id: Optional trace ID (uses connection's trace ID if None)
        """
        trace_id = trace_id or self.connection_to_trace.get(connection_id)
        
        if not trace_id:
            logger.warning(f"No trace ID found for connection: {connection_id}")
            return
        
        event = TraceEvent(
            event_id=str(uuid.uuid4()),
            trace_id=trace_id,
            event_type=event_type,
            timestamp=time.time(),
            data=data
        )
        
        # Store the event
        if trace_id not in self.traces:
            self.traces[trace_id] = []
        
        self.traces[trace_id].append(event)
        
        # Limit number of events per trace
        if len(self.traces[trace_id]) > self.max_events_per_trace:
            self.traces[trace_id].pop(0)
        
        logger.debug(f"Recorded trace event: trace_id={trace_id}, event_type={event_type}, data={data}")
    
    def get_trace(self, trace_id: str) -> Optional[List[TraceEvent]]:
        """
        Get all events for a trace ID.
        
        Args:
            trace_id: Trace ID
            
        Returns:
            List of trace events or None
        """
        return self.traces.get(trace_id)
    
    def get_traces_by_ip(self, ip: str) -> List[List[TraceEvent]]:
        """
        Get all traces for an IP address.
        
        Args:
            ip: Client IP address
            
        Returns:
            List of traces
        """
        traces = []
        if ip in self.ip_to_traces:
            for trace_id in self.ip_to_traces[ip]:
                if trace_id in self.traces:
                    traces.append(self.traces[trace_id])
        return traces
    
    def get_traces_by_user(self, user_id: str) -> List[List[TraceEvent]]:
        """
        Get all traces for a user ID.
        
        Args:
            user_id: User ID
            
        Returns:
            List of traces
        """
        traces = []
        if user_id in self.user_to_traces:
            for trace_id in self.user_to_traces[user_id]:
                if trace_id in self.traces:
                    traces.append(self.traces[trace_id])
        return traces
    
    def disassociate_connection(self, connection_id: str) -> None:
        """
        Disassociate a connection from its trace.
        
        Args:
            connection_id: Connection ID
        """
        if connection_id in self.connection_to_trace:
            trace_id = self.connection_to_trace[connection_id]
            del self.connection_to_trace[connection_id]
            logger.info(f"Disassociated connection: connection_id={connection_id}, trace_id={trace_id}")
    
    def cleanup_old_traces(self) -> None:
        """
        Clean up old traces.
        """
        now = time.time()
        old_trace_ids = []
        
        for trace_id, events in self.traces.items():
            if events:
                oldest_event_time = events[0].timestamp
                if now - oldest_event_time > self.max_trace_age:
                    old_trace_ids.append(trace_id)
        
        for trace_id in old_trace_ids:
            del self.traces[trace_id]
            logger.debug(f"Cleaned up old trace: trace_id={trace_id}")
        
        # Clean up IP mappings
        for ip in list(self.ip_to_traces.keys()):
            self.ip_to_traces[ip] = [tid for tid in self.ip_to_traces[ip] if tid in self.traces]
            if not self.ip_to_traces[ip]:
                del self.ip_to_traces[ip]
        
        # Clean up user mappings
        for user_id in list(self.user_to_traces.keys()):
            self.user_to_traces[user_id] = [tid for tid in self.user_to_traces[user_id] if tid in self.traces]
            if not self.user_to_traces[user_id]:
                del self.user_to_traces[user_id]
    
    def get_trace_stats(self) -> Dict[str, Any]:
        """
        Get trace statistics.
        
        Returns:
            Trace statistics
        """
        total_traces = len(self.traces)
        total_events = sum(len(events) for events in self.traces.values())
        
        # Count by event type
        event_counts = {"connect": 0, "message": 0, "error": 0, "close": 0}
        for events in self.traces.values():
            for event in events:
                if event.event_type in event_counts:
                    event_counts[event.event_type] += 1
        
        return {
            "total_traces": total_traces,
            "total_events": total_events,
            "event_counts": event_counts,
            "active_connections": len(self.connection_to_trace),
            "max_events_per_trace": self.max_events_per_trace,
            "max_trace_age": self.max_trace_age
        }
    
    def export_trace(self, trace_id: str, format: str = "json") -> Optional[Dict[str, Any]]:
        """
        Export a trace in the specified format.
        
        Args:
            trace_id: Trace ID
            format: Export format (json)
            
        Returns:
            Exported trace data or None
        """
        if trace_id not in self.traces:
            return None
        
        trace = self.traces[trace_id]
        
        if format == "json":
            return {
                "trace_id": trace_id,
                "events": [event.__dict__ for event in trace]
            }
        
        return None
