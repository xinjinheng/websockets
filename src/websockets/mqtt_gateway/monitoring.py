"""Monitoring and circuit breaker for protocol gateway."""

import asyncio
import logging
import statistics
from typing import Dict, Any, List
from datetime import datetime, timedelta

logger = logging.getLogger("websockets.mqtt_gateway.monitoring")


class MonitoringManager:
    """
    Monitoring and circuit breaker that tracks:
    1. Protocol conversion success rate
    2. Message latency
    3. Error types and rates
    4. Traffic statistics
    
    Implements circuit breaker pattern to avoid cascading failures.
    """
    
    def __init__(self):
        # Statistics
        self.success_count = 0
        self.error_count = 0
        self.ws_message_count = 0
        self.mqtt_message_count = 0
        self.ws_message_bytes = 0
        self.mqtt_message_bytes = 0
        
        # Latency tracking
        self.latencies: List[float] = []  # milliseconds
        self.max_latency_history = 1000
        
        # Error tracking
        self.error_types: Dict[str, int] = {}  # error_type -> count
        
        # Circuit breaker
        self.circuit_breaker_enabled = True
        self.error_rate_threshold = 0.5  # 50% error rate threshold
        self.min_requests = 100  # Minimum requests before checking threshold
        self.circuit_open_time = timedelta(seconds=30)  # Time to keep circuit open
        self.circuit_state = "closed"  # closed, open, half-open
        self.last_circuit_change = datetime.now()
        
        # Monitoring task
        self.monitoring_task: Optional[asyncio.Task] = None
        self.monitoring_interval = timedelta(seconds=60)  # Report every 60 seconds
    
    async def start(self) -> None:
        """Start monitoring task."""
        self.monitoring_task = asyncio.create_task(self._monitoring_loop())
        logger.info("Monitoring started")
    
    async def stop(self) -> None:
        """Stop monitoring task."""
        if self.monitoring_task:
            self.monitoring_task.cancel()
            try:
                await self.monitoring_task
            except asyncio.CancelledError:
                pass
        logger.info("Monitoring stopped")
    
    async def _monitoring_loop(self) -> None:
        """Periodic monitoring loop."""
        while True:
            await asyncio.sleep(self.monitoring_interval.total_seconds())
            await self._report_statistics()
    
    async def _report_statistics(self) -> None:
        """Generate and log monitoring report."""
        total_requests = self.success_count + self.error_count
        success_rate = 0.0
        if total_requests > 0:
            success_rate = self.success_count / total_requests * 100
        
        avg_latency = 0.0
        if self.latencies:
            avg_latency = statistics.mean(self.latencies)
        
        report = {
            "timestamp": datetime.now().isoformat(),
            "total_requests": total_requests,
            "success_count": self.success_count,
            "error_count": self.error_count,
            "success_rate": success_rate,
            "avg_latency_ms": avg_latency,
            "ws_message_count": self.ws_message_count,
            "mqtt_message_count": self.mqtt_message_count,
            "ws_message_bytes": self.ws_message_bytes,
            "mqtt_message_bytes": self.mqtt_message_bytes,
            "error_types": self.error_types.copy(),
            "circuit_state": self.circuit_state
        }
        
        logger.info(f"Monitoring Report: {report}")
        
        # Check circuit breaker status
        await self._check_circuit_breaker()
    
    async def _check_circuit_breaker(self) -> None:
        """Check and update circuit breaker state."""
        if not self.circuit_breaker_enabled:
            return
        
        total_requests = self.success_count + self.error_count
        
        if self.circuit_state == "closed":
            # Check if we need to open the circuit
            if total_requests >= self.min_requests:
                error_rate = self.error_count / total_requests
                if error_rate >= self.error_rate_threshold:
                    self.circuit_state = "open"
                    self.last_circuit_change = datetime.now()
                    logger.warning(f"Circuit breaker opened - error rate: {error_rate:.2f}")
        
        elif self.circuit_state == "open":
            # Check if we can transition to half-open
            if datetime.now() - self.last_circuit_change >= self.circuit_open_time:
                self.circuit_state = "half-open"
                self.last_circuit_change = datetime.now()
                logger.info("Circuit breaker transitioned to half-open")
        
        elif self.circuit_state == "half-open":
            # Check if we can close the circuit
            if total_requests >= self.min_requests:
                error_rate = self.error_count / total_requests
                if error_rate < self.error_rate_threshold:
                    self.circuit_state = "closed"
                    self.last_circuit_change = datetime.now()
                    logger.info(f"Circuit breaker closed - error rate: {error_rate:.2f}")
                else:
                    self.circuit_state = "open"
                    self.last_circuit_change = datetime.now()
                    logger.warning(f"Circuit breaker re-opened - error rate: {error_rate:.2f}")
    
    def record_ws_message(self, size: int) -> None:
        """Record WebSocket message."""
        self.ws_message_count += 1
        self.ws_message_bytes += size
    
    def record_mqtt_message(self, size: int) -> None:
        """Record MQTT message."""
        self.mqtt_message_count += 1
        self.mqtt_message_bytes += size
    
    def record_conversion_success(self) -> None:
        """Record successful conversion."""
        self.success_count += 1
    
    def record_conversion_error(self, error_type: str) -> None:
        """Record conversion error."""
        self.error_count += 1
        self.error_types[error_type] = self.error_types.get(error_type, 0) + 1
    
    def record_latency(self, latency_ms: float) -> None:
        """Record message latency."""
        self.latencies.append(latency_ms)
        # Keep only recent latencies
        if len(self.latencies) > self.max_latency_history:
            self.latencies.pop(0)
    
    def is_circuit_open(self) -> bool:
        """Check if circuit breaker is open."""
        return self.circuit_state == "open"
    
    def is_circuit_half_open(self) -> bool:
        """Check if circuit breaker is half-open."""
        return self.circuit_state == "half-open"
    
    def reset_statistics(self) -> None:
        """Reset monitoring statistics."""
        self.success_count = 0
        self.error_count = 0
        self.latencies.clear()
        self.error_types.clear()
        logger.info("Monitoring statistics reset")
    
    def set_error_rate_threshold(self, threshold: float) -> None:
        """Set error rate threshold for circuit breaker."""
        self.error_rate_threshold = threshold
    
    def set_min_requests(self, min_requests: int) -> None:
        """Set minimum requests for circuit breaker."""
        self.min_requests = min_requests
    
    def set_circuit_open_time(self, open_time: timedelta) -> None:
        """Set circuit open time."""
        self.circuit_open_time = open_time
    
    def enable_circuit_breaker(self) -> None:
        """Enable circuit breaker."""
        self.circuit_breaker_enabled = True
    
    def disable_circuit_breaker(self) -> None:
        """Disable circuit breaker."""
        self.circuit_breaker_enabled = False
        self.circuit_state = "closed"
