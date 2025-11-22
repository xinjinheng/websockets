"""Protection policy engine for WebSocket traffic."""

import logging
import time
import datetime
from typing import Dict, Any, List, Optional
from dataclasses import dataclass

logger = logging.getLogger("websockets.traffic_cleaning.protection_policy_engine")


@dataclass
class PolicyAction:
    """Represents an action to take for an anomaly."""
    action_type: str  # warn, throttle, temp_ban, perm_ban
    duration: Optional[int] = None  # seconds, only for temp_ban
    message: Optional[str] = None
    parameters: Dict[str, Any] = None


@dataclass
class PenaltyRecord:
    """Represents a penalty record for an IP address."""
    ip: str
    action: str
    start_time: float
    end_time: Optional[float] = None
    reason: str
    count: int = 1  # Number of times this action has been applied


class ProtectionPolicyEngine:
    """
    Protection policy engine that:
    1. Defines分级处理策略 (warning, throttling, temporary ban, permanent ban)
    2. Tracks penalty records
    3. Applies appropriate actions based on anomaly severity
    4. Supports dynamic policy adjustment
    """
    
    def __init__(self):
        self.penalty_records: Dict[str, List[PenaltyRecord]] = {}  # ip -> list of penalty records
        self.policies = self._initialize_default_policies()
        self.time_window = 600  # 10 minutes for policy evaluation
    
    def _initialize_default_policies(self) -> Dict[str, Any]:
        """Initialize default protection policies."""
        return {
            "warning": {
                "threshold": 1.0,
                "conditions": ["high_connection_frequency", "high_message_frequency"],
                "action": PolicyAction(action_type="warn", message="Anomalous activity detected")
            },
            "throttle": {
                "threshold": 3.0,
                "conditions": ["high_message_frequency", "large_message_size"],
                "action": PolicyAction(action_type="throttle", parameters={"max_rate": 10})  # messages per second
            },
            "temp_ban": {
                "threshold": 5.0,
                "conditions": ["high_duplicate_messages", "high_fragment_count"],
                "action": PolicyAction(action_type="temp_ban", duration=3600, message="Temporarily banned for suspicious activity")  # 1 hour
            },
            "perm_ban": {
                "threshold": 10.0,
                "conditions": ["multiple_anomalies"],
                "action": PolicyAction(action_type="perm_ban", message="Permanently banned for malicious activity")
            }
        }
    
    def evaluate_policy(self, ip: str, anomaly_result: Any) -> Optional[PolicyAction]:
        """
        Evaluate policies for an IP address based on anomaly detection result.
        
        Args:
            ip: Client IP address
            anomaly_result: Anomaly detection result
            
        Returns:
            Policy action to take or None
        """
        if not anomaly_result.is_anomaly:
            return None
        
        # Get recent penalty records for this IP
        recent_records = self._get_recent_penalty_records(ip)
        
        # Calculate total penalty score
        total_score = anomaly_result.score
        for record in recent_records:
            total_score += 0.5  # Add weight for previous violations
        
        # Determine appropriate action based on score
        for policy_name in ["perm_ban", "temp_ban", "throttle", "warning"]:
            policy = self.policies[policy_name]
            if total_score >= policy["threshold"]:
                action = policy["action"]
                self._record_penalty(ip, action.action_type, anomaly_result.reason)
                logger.info(f"Applied {policy_name} to {ip}: score={total_score}, reason={anomaly_result.reason}")
                return action
        
        return None
    
    def _get_recent_penalty_records(self, ip: str) -> List[PenaltyRecord]:
        """
        Get recent penalty records for an IP address.
        
        Args:
            ip: Client IP address
            
        Returns:
            List of recent penalty records
        """
        if ip not in self.penalty_records:
            return []
        
        now = time.time()
        recent_records = []
        
        for record in self.penalty_records[ip]:
            if record.end_time is None or now < record.end_time:
                recent_records.append(record)
        
        return recent_records
    
    def _record_penalty(self, ip: str, action_type: str, reason: str) -> None:
        """
        Record a penalty for an IP address.
        
        Args:
            ip: Client IP address
            action_type: Type of action
            reason: Reason for the action
        """
        now = time.time()
        end_time = None
        
        # Determine end time for temporary bans
        if action_type == "temp_ban":
            end_time = now + self.policies["temp_ban"]["action"].duration
        
        # Check if there's an existing active penalty of the same type
        if ip in self.penalty_records:
            for record in self.penalty_records[ip]:
                if record.action == action_type and (record.end_time is None or now < record.end_time):
                    # Update existing record
                    record.count += 1
                    if end_time is not None:
                        record.end_time = end_time  # Extend the ban
                    return
        
        # Create new penalty record
        record = PenaltyRecord(
            ip=ip,
            action=action_type,
            start_time=now,
            end_time=end_time,
            reason=reason
        )
        
        if ip not in self.penalty_records:
            self.penalty_records[ip] = []
        
        self.penalty_records[ip].append(record)
        
        # Clean up old records
        self._cleanup_old_records()
    
    def _cleanup_old_records(self) -> None:
        """Clean up expired penalty records."""
        now = time.time()
        for ip in list(self.penalty_records.keys()):
            active_records = []
            for record in self.penalty_records[ip]:
                if record.end_time is None or now < record.end_time:
                    active_records.append(record)
            
            if active_records:
                self.penalty_records[ip] = active_records
            else:
                del self.penalty_records[ip]
    
    def is_banned(self, ip: str) -> bool:
        """
        Check if an IP address is banned.
        
        Args:
            ip: Client IP address
            
        Returns:
            True if banned, False otherwise
        """
        recent_records = self._get_recent_penalty_records(ip)
        for record in recent_records:
            if record.action in ["temp_ban", "perm_ban"]:
                return True
        return False
    
    def is_throttled(self, ip: str) -> Optional[Dict[str, Any]]:
        """
        Check if an IP address is throttled.
        
        Args:
            ip: Client IP address
            
        Returns:
            Throttle parameters if throttled, None otherwise
        """
        recent_records = self._get_recent_penalty_records(ip)
        for record in recent_records:
            if record.action == "throttle":
                return self.policies["throttle"]["action"].parameters
        return None
    
    def update_policy(self, policy_name: str, updates: Dict[str, Any]) -> None:
        """
        Update a protection policy.
        
        Args:
            policy_name: Name of the policy to update
            updates: Dictionary of updates
        """
        if policy_name in self.policies:
            self.policies[policy_name].update(updates)
            logger.info(f"Updated policy {policy_name}: {updates}")
        else:
            logger.warning(f"Policy {policy_name} not found")
    
    def get_penalty_records(self, ip: str) -> List[PenaltyRecord]:
        """
        Get all penalty records for an IP address.
        
        Args:
            ip: Client IP address
            
        Returns:
            List of penalty records
        """
        return self.penalty_records.get(ip, [])
    
    def clear_penalties(self, ip: str) -> None:
        """
        Clear all penalties for an IP address.
        
        Args:
            ip: Client IP address
        """
        if ip in self.penalty_records:
            del self.penalty_records[ip]
            logger.info(f"Cleared all penalties for {ip}")
    
    def get_policy_status(self) -> Dict[str, Any]:
        """
        Get the current policy status.
        
        Returns:
            Policy status information
        """
        total_penalties = sum(len(records) for records in self.penalty_records.values())
        
        # Count by action type
        action_counts = {"warn": 0, "throttle": 0, "temp_ban": 0, "perm_ban": 0}
        for records in self.penalty_records.values():
            for record in records:
                if record.action in action_counts:
                    action_counts[record.action] += 1
        
        return {
            "total_penalties": total_penalties,
            "action_counts": action_counts,
            "policies": self.policies,
            "time_window": self.time_window
        }
