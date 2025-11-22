"""Adaptive threshold adjustment for WebSocket traffic anomaly detection."""

import logging
import psutil
import time
from typing import Dict, Any, Optional

logger = logging.getLogger("websockets.traffic_cleaning.adaptive_threshold")


class AdaptiveThreshold:
    """
    Adaptive threshold manager that:
    1. Monitors system load (CPU, memory usage)
    2. Adjusts anomaly detection thresholds based on load
    3. Avoids false positives during high system load
    4. Increases sensitivity during low system load
    """
    
    def __init__(self):
        self.default_thresholds = {
            "connection_count": 10,
            "message_frequency": 100,
            "max_message_size": 10 * 1024 * 1024,
            "duplicate_message_count": 5,
            "fragment_count": 100
        }
        self.current_thresholds = self.default_thresholds.copy()
        self.load_history = []  # List of (timestamp, cpu_percent, mem_percent)
        self.load_window = 60  # 1 minute window for load averaging
        self.high_load_threshold = 80  # 80% CPU or memory usage triggers adjustment
        self.adjustment_factor = 1.5  # Multiply thresholds by this during high load
    
    def get_system_load(self) -> Dict[str, float]:
        """
        Get current system load metrics.
        
        Returns:
            Dictionary with CPU and memory usage percentages
        """
        cpu_percent = psutil.cpu_percent(interval=0.1)
        mem = psutil.virtual_memory()
        mem_percent = mem.percent
        return {"cpu": cpu_percent, "memory": mem_percent}
    
    def update_thresholds(self) -> None:
        """
        Update anomaly detection thresholds based on current system load.
        """
        current_load = self.get_system_load()
        self.load_history.append((time.time(), current_load["cpu"], current_load["memory"]))
        
        # Clean up old load history
        now = time.time()
        self.load_history = [
            entry for entry in self.load_history
            if now - entry[0] < self.load_window
        ]
        
        if not self.load_history:
            return
        
        # Calculate average load over the window
        avg_cpu = sum(entry[1] for entry in self.load_history) / len(self.load_history)
        avg_mem = sum(entry[2] for entry in self.load_history) / len(self.load_history)
        
        # Determine if we're under high load
        is_high_load = avg_cpu > self.high_load_threshold or avg_mem > self.high_load_threshold
        
        # Adjust thresholds based on load
        if is_high_load:
            # Increase thresholds to reduce false positives during high load
            self.current_thresholds = {
                key: value * self.adjustment_factor
                for key, value in self.default_thresholds.items()
            }
            logger.info(f"High load detected (CPU: {avg_cpu:.2f}%, Memory: {avg_mem:.2f}%). Increasing thresholds.")
        else:
            # Reset to default thresholds for better sensitivity during normal load
            self.current_thresholds = self.default_thresholds.copy()
            logger.info(f"Normal load (CPU: {avg_cpu:.2f}%, Memory: {avg_mem:.2f}%). Using default thresholds.")
    
    def get_current_thresholds(self) -> Dict[str, Any]:
        """
        Get current anomaly detection thresholds.
        
        Returns:
            Dictionary of current thresholds
        """
        return self.current_thresholds.copy()
    
    def reset_thresholds(self) -> None:
        """
        Reset thresholds to default values.
        """
        self.current_thresholds = self.default_thresholds.copy()
        self.load_history.clear()
        logger.info("Reset thresholds to defaults.")
    
    def get_load_status(self) -> Dict[str, Any]:
        """
        Get current load status and threshold information.
        
        Returns:
            Dictionary with load status and thresholds
        """
        current_load = self.get_system_load()
        avg_cpu = avg_mem = 0.0
        
        if self.load_history:
            avg_cpu = sum(entry[1] for entry in self.load_history) / len(self.load_history)
            avg_mem = sum(entry[2] for entry in self.load_history) / len(self.load_history)
        
        return {
            "current_load": current_load,
            "average_load": {"cpu": avg_cpu, "memory": avg_mem},
            "is_high_load": avg_cpu > self.high_load_threshold or avg_mem > self.high_load_threshold,
            "current_thresholds": self.current_thresholds,
            "default_thresholds": self.default_thresholds
        }
    
    def set_high_load_threshold(self, threshold: float) -> None:
        """
        Set the high load threshold percentage.
        
        Args:
            threshold: High load threshold (0-100)
        """
        if 0 <= threshold <= 100:
            self.high_load_threshold = threshold
            logger.info(f"Set high load threshold to: {threshold}%")
        else:
            logger.warning(f"Invalid high load threshold: {threshold}. Must be between 0 and 100.")
    
    def set_adjustment_factor(self, factor: float) -> None:
        """
        Set the threshold adjustment factor.
        
        Args:
            factor: Adjustment factor (must be >= 1.0)
        """
        if factor >= 1.0:
            self.adjustment_factor = factor
            logger.info(f"Set threshold adjustment factor to: {factor}")
        else:
            logger.warning(f"Invalid adjustment factor: {factor}. Must be >= 1.0.")
