# monitoring/prometheus_exporter.py
"""
Prometheus metrics exporter for pipeline monitoring
Exposes metrics in Prometheus format for Grafana dashboards
"""

from prometheus_client import start_http_server, Gauge, Counter, Histogram
import time
import threading
import logging
from datetime import datetime
from pipeline_monitor import PipelineMonitor

logger = logging.getLogger(__name__)

# Define Prometheus metrics
kafka_lag = Gauge('kafka_consumer_lag', 'Kafka consumer lag', ['topic'])
spark_batch_duration = Histogram('spark_batch_duration_seconds', 'Spark batch duration')
snowflake_query_duration = Histogram('snowflake_query_duration_seconds', 'Snowflake query duration')
transaction_count = Counter('bank_transactions_total', 'Total transactions processed', ['bank_id'])
fraud_count = Counter('fraud_alerts_total', 'Total fraud alerts', ['bank_id'])
latency_p95 = Gauge('pipeline_latency_p95_seconds', 'P95 end-to-end latency')
quality_score = Gauge('data_quality_score', 'Data quality score percentage')
pipeline_status = Gauge('pipeline_status', 'Pipeline health status (0=healthy, 1=warning, 2=critical)')

class PrometheusExporter:
    """Export pipeline metrics to Prometheus"""
    
    def __init__(self, monitor: PipelineMonitor, port: int = 8000):
        self.monitor = monitor
        self.port = port
        self.running = False
        
    def start(self):
        """Start Prometheus HTTP server"""
        start_http_server(self.port)
        logger.info(f"Prometheus exporter started on port {self.port}")
        
        self.running = True
        while self.running:
            self.update_metrics()
            time.sleep(15)  # Update every 15 seconds
    
    def update_metrics(self):
        """Update Prometheus metrics with latest values"""
        try:
            # Run health check
            health = self.monitor.run_health_check()
            
            # Update pipeline status
            if health['overall_status'] == 'HEALTHY':
                pipeline_status.set(0)
            elif health['overall_status'] == 'WARNING':
                pipeline_status.set(1)
            else:
                pipeline_status.set(2)
            
            # Update Kafka lag
            if 'kafka' in health['components']:
                kafka_health = health['components']['kafka']
                if 'details' in kafka_health and 'consumer_lag' in kafka_health['details']:
                    for partition, lag in kafka_health['details']['consumer_lag'].get('partitions', {}).items():
                        kafka_lag.labels(topic=partition).set(lag.get('lag', 0))
            
            # Update latency
            if 'latency' in health['components']:
                latency = health['components']['latency']
                if 'details' in latency:
                    latency_p95.set(latency['details'].get('p95_latency', 0))
            
            # Update quality score
            if 'data_quality' in health['components']:
                quality = health['components']['data_quality']
                if 'details' in quality:
                    quality_score.set(quality['details'].get('success_rate', 0))
            
            logger.debug("Prometheus metrics updated")
            
        except Exception as e:
            logger.error(f"Failed to update Prometheus metrics: {e}")
    
    def stop(self):
        """Stop exporter"""
        self.running = False
        logger.info("Prometheus exporter stopped")

if __name__ == "__main__":
    import os
    
    monitor = PipelineMonitor(
        kafka_bootstrap=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092'),
        snowflake_config={
            'account': os.getenv('SNOWFLAKE_ACCOUNT'),
            'user': os.getenv('SNOWFLAKE_USER'),
            'password': os.getenv('SNOWFLAKE_PASSWORD'),
            'database': 'BANK_DATA',
            'schema': 'OPS'
        }
    )
    
    exporter = PrometheusExporter(monitor, port=8000)
    exporter.start()