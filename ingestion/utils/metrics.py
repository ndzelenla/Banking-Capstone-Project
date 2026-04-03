"""
Prometheus metrics for monitoring
"""

import time
from typing import Dict
from collections import defaultdict
import threading


class MetricsCollector:
    """Simple metrics collector (can be extended with Prometheus)"""
    
    def __init__(self):
        self._lock = threading.Lock()
        self._counters = defaultdict(int)
        self._timers = defaultdict(list)
    
    def increment(self, name: str, value: int = 1):
        """Increment a counter"""
        with self._lock:
            self._counters[name] += value
    
    def record_time(self, name: str, duration: float):
        """Record a timing metric"""
        with self._lock:
            self._timers[name].append(duration)
            # Keep last 1000 timings
            if len(self._timers[name]) > 1000:
                self._timers[name] = self._timers[name][-1000:]
    
    def get_metrics(self) -> Dict[str, any]:
        """Get current metrics"""
        with self._lock:
            metrics = dict(self._counters)
            
            # Calculate percentiles for timers
            for name, timings in self._timers.items():
                if timings:
                    sorted_timings = sorted(timings)
                    metrics[f"{name}_p50"] = sorted_timings[len(timings)//2]
                    metrics[f"{name}_p95"] = sorted_timings[int(len(timings)*0.95)]
                    metrics[f"{name}_p99"] = sorted_timings[int(len(timings)*0.99)]
                    metrics[f"{name}_max"] = max(timings)
                    metrics[f"{name}_avg"] = sum(timings) / len(timings)
            
            return metrics


# Global metrics instances
producer_metrics = MetricsCollector()
validation_metrics = MetricsCollector()
bank_metrics = MetricsCollector()


class BankMetrics:
    """Bank-specific metrics wrapper"""
    
    def increment_transactions(self, bank_id: str):
        producer_metrics.increment(f"transactions_produced_{bank_id}")
    
    def increment_errors(self, bank_id: str):
        producer_metrics.increment(f"errors_{bank_id}")
    
    def increment_validation_errors(self, bank_id: str):
        validation_metrics.increment(f"validation_errors_{bank_id}")


bank_metrics = BankMetrics()