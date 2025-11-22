"""Anomaly detector for WebSocket traffic."""

import logging
import time
import numpy as np
from sklearn.ensemble import IsolationForest
from typing import Dict, Any, List, Tuple, Optional
from dataclasses import dataclass

logger = logging.getLogger("websockets.traffic_cleaning.anomaly_detector")


@dataclass
class ConnectionStats:
    """Connection statistics for anomaly detection."""
    ip: str
    start_time: float
    connection_count: int
    message_count: int
    total_message_size: int
    max_message_size: int
    min_message_size: int
    message_frequency: float  # messages per second
    last_message_time: float
    duplicate_message_count: int
    fragment_count: int
    unusual_pattern_count: int


@dataclass
class AnomalyResult:
    """Anomaly detection result."""
    is_anomaly: bool
    score: float  # Anomaly score (higher = more anomalous)
    reason: str
    details: Dict[str, Any]


class AnomalyDetector:
    """
    Anomaly detector that uses:
    1. Connection frequency analysis
    2. Message feature analysis
    3. Behavioral pattern analysis
    4. Isolation Forest algorithm for anomaly detection
    """
    
    def __init__(self):
        self.connection_stats: Dict[str, ConnectionStats] = {}  # ip -> ConnectionStats
        self.model = IsolationForest(n_estimators=100, contamination=0.05, random_state=42)
        self.training_data: List[List[float]] = []
        self.is_model_trained = False
        self.baseline_established = False
        self.analysis_window = 60  # seconds
    
    def update_connection_stats(self, ip: str, message_size: int = 0, is_duplicate: bool = False, is_fragment: bool = False) -> None:
        """
        Update connection statistics for an IP address.
        
        Args:
            ip: Client IP address
            message_size: Size of the message (bytes)
            is_duplicate: Whether the message is a duplicate
            is_fragment: Whether the message is a fragment
        """
        now = time.time()
        
        if ip not in self.connection_stats:
            # New connection
            stats = ConnectionStats(
                ip=ip,
                start_time=now,
                connection_count=1,
                message_count=0,
                total_message_size=0,
                max_message_size=0,
                min_message_size=0,
                message_frequency=0.0,
                last_message_time=now,
                duplicate_message_count=0,
                fragment_count=0,
                unusual_pattern_count=0
            )
            self.connection_stats[ip] = stats
        else:
            stats = self.connection_stats[ip]
            stats.connection_count += 1
        
        # Update message stats
        if message_size > 0:
            stats.message_count += 1
            stats.total_message_size += message_size
            
            if stats.max_message_size == 0 or message_size > stats.max_message_size:
                stats.max_message_size = message_size
            
            if stats.min_message_size == 0 or message_size < stats.min_message_size:
                stats.min_message_size = message_size
            
            time_since_last_message = now - stats.last_message_time
            if time_since_last_message > 0:
                stats.message_frequency = 1.0 / time_since_last_message
            
            stats.last_message_time = now
        
        if is_duplicate:
            stats.duplicate_message_count += 1
        
        if is_fragment:
            stats.fragment_count += 1
        
        # Remove old connections
        self._cleanup_old_connections()
    
    def _cleanup_old_connections(self) -> None:
        """Remove connection stats older than the analysis window."""
        now = time.time()
        old_ips = []
        
        for ip, stats in self.connection_stats.items():
            if now - stats.start_time > self.analysis_window:
                old_ips.append(ip)
        
        for ip in old_ips:
            del self.connection_stats[ip]
    
    def detect_anomaly(self, ip: str) -> AnomalyResult:
        """
        Detect anomalies for a connection.
        
        Args:
            ip: Client IP address
            
        Returns:
            Anomaly detection result
        """
        if ip not in self.connection_stats:
            return AnomalyResult(False, 0.0, "New connection", {})
        
        stats = self.connection_stats[ip]
        now = time.time()
        
        # Rule-based anomaly detection
        rule_anomalies = []
        
        # Connection frequency check
        if stats.connection_count > 10:  # More than 10 connections in analysis window
            rule_anomalies.append("high_connection_frequency")
        
        # Message frequency check
        if stats.message_frequency > 100:  # More than 100 messages per second
            rule_anomalies.append("high_message_frequency")
        
        # Message size check
        if stats.max_message_size > 10 * 1024 * 1024:  # Messages larger than 10MB
            rule_anomalies.append("large_message_size")
        
        if stats.min_message_size < 1:  # Empty messages
            rule_anomalies.append("empty_messages")
        
        # Duplicate message check
        if stats.duplicate_message_count > 5:
            rule_anomalies.append("high_duplicate_messages")
        
        # Fragment check
        if stats.fragment_count > 100:
            rule_anomalies.append("high_fragment_count")
        
        # Machine learning-based anomaly detection
        ml_anomaly = False
        ml_score = 0.0
        
        if self.is_model_trained and self.baseline_established:
            features = self._extract_features(stats)
            if features:
                prediction = self.model.predict([features])
                ml_anomaly = prediction[0] == -1
                ml_score = self.model.decision_function([features])[0]
        
        # Combine results
        is_anomaly = len(rule_anomalies) > 0 or ml_anomaly
        score = len(rule_anomalies) * 0.5 + (1 - ml_score) * 0.5 if self.is_model_trained else len(rule_anomalies)
        
        reason = "Multiple anomalies detected" if len(rule_anomalies) > 1 else rule_anomalies[0] if rule_anomalies else "ML anomaly"
        
        details = {
            "connection_count": stats.connection_count,
            "message_count": stats.message_count,
            "message_frequency": stats.message_frequency,
            "max_message_size": stats.max_message_size,
            "duplicate_message_count": stats.duplicate_message_count,
            "fragment_count": stats.fragment_count,
            "rule_anomalies": rule_anomalies,
            "ml_anomaly": ml_anomaly,
            "ml_score": ml_score
        }
        
        return AnomalyResult(is_anomaly, score, reason, details)
    
    def _extract_features(self, stats: ConnectionStats) -> List[float]:
        """
        Extract features for machine learning model.
        
        Args:
            stats: Connection statistics
            
        Returns:
            List of numerical features
        """
        return [
            stats.connection_count,
            stats.message_count,
            stats.total_message_size,
            stats.max_message_size,
            stats.min_message_size,
            stats.message_frequency,
            stats.duplicate_message_count,
            stats.fragment_count
        ]
    
    def train_model(self) -> None:
        """Train the isolation forest model with current data."""
        if not self.connection_stats:
            return
        
        # Extract features from all connection stats
        features = []
        for stats in self.connection_stats.values():
            features.append(self._extract_features(stats))
        
        if len(features) < 10:
            logger.info("Not enough data to train model (need at least 10 samples)")
            return
        
        # Train the model
        self.model.fit(features)
        self.is_model_trained = True
        self.baseline_established = True
        
        logger.info(f"Trained anomaly detection model with {len(features)} samples")
    
    def get_baseline(self) -> Dict[str, Any]:
        """
        Get the current baseline statistics.
        
        Returns:
            Baseline statistics
        """
        if not self.connection_stats:
            return {}
        
        all_features = []
        for stats in self.connection_stats.values():
            all_features.append(self._extract_features(stats))
        
        all_features = np.array(all_features)
        
        return {
            "mean": np.mean(all_features, axis=0).tolist(),
            "std": np.std(all_features, axis=0).tolist(),
            "min": np.min(all_features, axis=0).tolist(),
            "max": np.max(all_features, axis=0).tolist(),
            "feature_names": ["connection_count", "message_count", "total_message_size", "max_message_size", "min_message_size", "message_frequency", "duplicate_message_count", "fragment_count"]
        }
    
    def reset(self) -> None:
        """Reset the anomaly detector."""
        self.connection_stats.clear()
        self.training_data.clear()
        self.is_model_trained = False
        self.baseline_established = False
        logger.info("Reset anomaly detector")
