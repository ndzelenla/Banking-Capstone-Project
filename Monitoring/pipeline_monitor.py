# monitoring/pipeline_monitor.py
"""
Complete Pipeline Monitoring and Alerting System
Monitors all components: Kafka, Spark, Snowflake, dbt, and data quality
"""

import json
import time
import logging
import requests
import smtplib
import ssl
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, asdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from kafka import KafkaConsumer, KafkaAdminClient
from kafka.structs import TopicPartition
from kafka.errors import KafkaError
import snowflake.connector
import pandas as pd
import subprocess
import psutil
import threading
import queue

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/var/log/bank_pipeline_monitor.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

@dataclass
class Metric:
    """Metric data structure"""
    name: str
    value: Any
    timestamp: datetime
    unit: str
    status: str
    threshold: Optional[float] = None

@dataclass
class Alert:
    """Alert data structure"""
    id: str
    title: str
    message: str
    severity: str  # INFO, WARNING, CRITICAL
    component: str
    timestamp: datetime
    resolved: bool = False
    resolved_timestamp: Optional[datetime] = None

class PipelineMonitor:
    """
    Comprehensive pipeline monitoring system with:
    - Multi-component health checks
    - Metric collection and storage
    - Alerting (Slack, Teams, Email)
    - Historical trend analysis
    - Automated recovery actions
    """
    
    def __init__(
        self,
        kafka_bootstrap: str,
        snowflake_config: Dict,
        slack_webhook: str = None,
        teams_webhook: str = None,
        email_config: Dict = None,
        alert_thresholds: Dict = None
    ):
        self.kafka_bootstrap = kafka_bootstrap
        self.snowflake_config = snowflake_config
        self.slack_webhook = slack_webhook
        self.teams_webhook = teams_webhook
        self.email_config = email_config or {}
        
        # Default thresholds
        self.thresholds = alert_thresholds or {
            'kafka_lag_warning': 10000,
            'kafka_lag_critical': 50000,
            'spark_batch_duration_warning': 300,  # seconds
            'spark_batch_duration_critical': 600,
            'latency_p95_warning': 180,  # seconds
            'latency_p95_critical': 300,
            'quality_score_warning': 95,  # percent
            'quality_score_critical': 90,
            'throughput_drop_warning': 50,  # percent drop
            'fraud_rate_warning': 10,  # percent
            'fraud_rate_critical': 20
        }
        
        # Alert tracking
        self.active_alerts: Dict[str, Alert] = {}
        self.alert_history: List[Alert] = []
        self.metrics_history: List[Metric] = []
        
        # Monitoring queue
        self.monitoring_queue = queue.Queue()
        self.stop_monitoring = threading.Event()
        
        # Initialize components
        self._init_kafka_client()
        self._init_snowflake_connection()
        
        logger.info("PipelineMonitor initialized with thresholds: %s", self.thresholds)
    
    def _init_kafka_client(self):
        """Initialize Kafka clients"""
        try:
            self.kafka_admin = KafkaAdminClient(
                bootstrap_servers=self.kafka_bootstrap,
                client_id='pipeline-monitor',
                request_timeout_ms=10000
            )
            self.kafka_consumer = KafkaConsumer(
                bootstrap_servers=self.kafka_bootstrap,
                group_id='monitoring-consumer',
                enable_auto_commit=False,
                consumer_timeout_ms=5000
            )
            logger.info("Kafka clients initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Kafka clients: {e}")
            self.kafka_admin = None
            self.kafka_consumer = None
    
    def _init_snowflake_connection(self):
        """Initialize Snowflake connection"""
        try:
            self.snowflake_conn = snowflake.connector.connect(**self.snowflake_config)
            logger.info("Snowflake connection initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Snowflake connection: {e}")
            self.snowflake_conn = None
    
    # ==================== Component Health Checks ====================
    
    def check_kafka_health(self) -> Dict:
        """
        Comprehensive Kafka health check:
        - Broker availability
        - Topic existence
        - Consumer lag
        - Partition distribution
        """
        results = {
            "component": "kafka",
            "timestamp": datetime.utcnow().isoformat(),
            "status": "UNKNOWN",
            "details": {}
        }
        
        if not self.kafka_admin:
            results["status"] = "CRITICAL"
            results["details"]["error"] = "Kafka admin client not initialized"
            return results
        
        try:
            # Check cluster metadata
            cluster_metadata = self.kafka_admin.describe_cluster()
            results["details"]["cluster_id"] = cluster_metadata.cluster_id
            results["details"]["controller"] = str(cluster_metadata.controller)
            
            # List topics
            topics = self.kafka_admin.list_topics()
            required_topics = ['bank-transactions', 'fraud-alerts', 'daily-aggregates', 'dead-letter-queue']
            results["details"]["topics"] = {}
            
            for topic in required_topics:
                exists = topic in topics
                results["details"]["topics"][topic] = {"exists": exists}
                
                if exists:
                    # Get topic details
                    topic_metadata = self.kafka_admin.describe_topics([topic])
                    if topic_metadata:
                        partitions = len(topic_metadata[0].partitions)
                        results["details"]["topics"][topic]["partitions"] = partitions
            
            # Check consumer lag
            lag_results = self.check_consumer_lag()
            results["details"]["consumer_lag"] = lag_results
            
            # Determine status
            missing_topics = [t for t in required_topics if t not in topics]
            if missing_topics:
                results["status"] = "CRITICAL"
                results["details"]["missing_topics"] = missing_topics
            elif lag_results.get("total_lag", 0) > self.thresholds['kafka_lag_critical']:
                results["status"] = "CRITICAL"
            elif lag_results.get("total_lag", 0) > self.thresholds['kafka_lag_warning']:
                results["status"] = "WARNING"
            else:
                results["status"] = "HEALTHY"
                
        except Exception as e:
            results["status"] = "CRITICAL"
            results["details"]["error"] = str(e)
            logger.error(f"Kafka health check failed: {e}")
        
        return results
    
    def check_consumer_lag(self) -> Dict:
        """
        Check consumer lag for the main consumer group
        """
        results = {
            "consumer_group": "bank-transaction-consumer",
            "total_lag": 0,
            "partitions": {}
        }
        
        if not self.kafka_consumer:
            results["error"] = "Kafka consumer not initialized"
            return results
        
        try:
            topics = ['bank-transactions', 'fraud-alerts']
            
            for topic in topics:
                partitions = self.kafka_consumer.partitions_for_topic(topic)
                if not partitions:
                    continue
                    
                topic_partitions = [TopicPartition(topic, p) for p in partitions]
                
                # Get end offsets
                end_offsets = self.kafka_consumer.end_offsets(topic_partitions)
                
                # Get committed offsets
                for tp in topic_partitions:
                    committed = self.kafka_consumer.committed(tp) or 0
                    end_offset = end_offsets.get(tp, 0)
                    lag = end_offset - committed
                    
                    results["total_lag"] += lag
                    results["partitions"][f"{topic}-{tp.partition}"] = {
                        "committed": committed,
                        "end_offset": end_offset,
                        "lag": lag
                    }
            
            results["status"] = (
                "CRITICAL" if results["total_lag"] > self.thresholds['kafka_lag_critical']
                else "WARNING" if results["total_lag"] > self.thresholds['kafka_lag_warning']
                else "OK"
            )
            
        except Exception as e:
            results["error"] = str(e)
            logger.error(f"Consumer lag check failed: {e}")
        
        return results
    
    def check_spark_streaming_job(self) -> Dict:
        """
        Check Spark streaming job status
        Checks for Databricks or standalone Spark cluster
        """
        results = {
            "component": "spark",
            "timestamp": datetime.utcnow().isoformat(),
            "status": "UNKNOWN",
            "details": {}
        }
        
        try:
            # Check if Spark streaming process is running
            # This assumes Spark job is running on the same machine
            # For Databricks, you would use the Databricks API
            spark_processes = []
            for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
                try:
                    if 'spark' in proc.info['name'].lower() or \
                       any('spark' in arg.lower() for arg in proc.info['cmdline']):
                        spark_processes.append(proc.info)
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            
            results["details"]["running_processes"] = len(spark_processes)
            
            if spark_processes:
                results["status"] = "HEALTHY"
                results["details"]["processes"] = spark_processes[:5]  # First 5 only
            else:
                results["status"] = "CRITICAL"
                results["details"]["error"] = "No Spark processes found"
                
        except Exception as e:
            results["status"] = "CRITICAL"
            results["details"]["error"] = str(e)
            logger.error(f"Spark job check failed: {e}")
        
        return results
    
    def check_snowflake_health(self) -> Dict:
        """
        Comprehensive Snowflake health check:
        - Warehouse status
        - Query performance
        - Storage usage
        - Recent failures
        """
        results = {
            "component": "snowflake",
            "timestamp": datetime.utcnow().isoformat(),
            "status": "UNKNOWN",
            "details": {}
        }
        
        if not self.snowflake_conn:
            results["status"] = "CRITICAL"
            results["details"]["error"] = "Snowflake connection not initialized"
            return results
        
        try:
            cursor = self.snowflake_conn.cursor()
            
            # Check current warehouse
            cursor.execute("SELECT CURRENT_WAREHOUSE()")
            results["details"]["warehouse"] = cursor.fetchone()[0]
            
            # Check warehouse status
            cursor.execute("""
                SELECT 
                    WAREHOUSE_NAME,
                    STATE,
                    RUNNING,
                    QUEUED,
                    IS_ACTIVE
                FROM TABLE(INFORMATION_SCHEMA.WAREHOUSE_LOAD_HISTORY)
                WHERE START_TIME > DATEADD(minute, -5, CURRENT_TIMESTAMP())
                LIMIT 1
            """)
            
            warehouse_status = cursor.fetchone()
            if warehouse_status:
                results["details"]["warehouse_state"] = warehouse_status[1]
                results["details"]["running_queries"] = warehouse_status[2]
                results["details"]["queued_queries"] = warehouse_status[3]
            
            # Check recent query failures
            cursor.execute("""
                SELECT COUNT(*) as failures
                FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
                WHERE START_TIME > DATEADD(minute, -15, CURRENT_TIMESTAMP())
                AND ERROR_CODE IS NOT NULL
            """)
            results["details"]["recent_failures"] = cursor.fetchone()[0]
            
            # Check storage usage
            cursor.execute("""
                SELECT 
                    DATABASE_NAME,
                    SUM(BYTES) / POWER(1024, 3) as storage_gb
                FROM INFORMATION_SCHEMA.TABLE_STORAGE_METRICS
                WHERE DATABASE_NAME = 'BANK_DATA'
                GROUP BY DATABASE_NAME
            """)
            storage_result = cursor.fetchone()
            if storage_result:
                results["details"]["storage_gb"] = round(storage_result[1], 2)
            
            # Determine status
            if results["details"].get("recent_failures", 0) > 10:
                results["status"] = "CRITICAL"
            elif results["details"].get("queued_queries", 0) > 50:
                results["status"] = "WARNING"
            else:
                results["status"] = "HEALTHY"
            
            cursor.close()
            
        except Exception as e:
            results["status"] = "CRITICAL"
            results["details"]["error"] = str(e)
            logger.error(f"Snowflake health check failed: {e}")
        
        return results
    
    def check_data_quality(self) -> Dict:
        """
        Check data quality metrics from Great Expectations
        """
        results = {
            "component": "data_quality",
            "timestamp": datetime.utcnow().isoformat(),
            "status": "UNKNOWN",
            "details": {}
        }
        
        if not self.snowflake_conn:
            return results
        
        try:
            cursor = self.snowflake_conn.cursor()
            
            # Get latest validation results
            cursor.execute("""
                SELECT 
                    validation_timestamp,
                    success,
                    success_rate,
                    expectations_evaluated,
                    expectations_successful
                FROM BANK_DATA.OPS.VALIDATION_RESULTS
                WHERE table_name = 'TRANSACTIONS_FACT'
                ORDER BY validation_timestamp DESC
                LIMIT 1
            """)
            
            latest = cursor.fetchone()
            if latest:
                results["details"]["last_validation"] = latest[0].isoformat()
                results["details"]["success"] = latest[1]
                results["details"]["success_rate"] = latest[2]
                results["details"]["expectations_evaluated"] = latest[3]
                results["details"]["expectations_successful"] = latest[4]
                
                # Determine status based on success rate
                success_rate = latest[2] or 0
                if success_rate < self.thresholds['quality_score_critical']:
                    results["status"] = "CRITICAL"
                elif success_rate < self.thresholds['quality_score_warning']:
                    results["status"] = "WARNING"
                else:
                    results["status"] = "HEALTHY"
            
            # Get recent failed expectations
            cursor.execute("""
                SELECT 
                    validation_timestamp,
                    results_json
                FROM BANK_DATA.OPS.VALIDATION_RESULTS
                WHERE success = FALSE
                AND validation_timestamp > DATEADD(hour, -24, CURRENT_TIMESTAMP())
                ORDER BY validation_timestamp DESC
                LIMIT 5
            """)
            
            failures = cursor.fetchall()
            if failures:
                results["details"]["recent_failures"] = []
                for failure in failures:
                    results["details"]["recent_failures"].append({
                        "timestamp": failure[0].isoformat(),
                        "details": json.loads(failure[1]) if failure[1] else {}
                    })
            
            cursor.close()
            
        except Exception as e:
            results["details"]["error"] = str(e)
            logger.error(f"Data quality check failed: {e}")
        
        return results
    
    def check_throughput_metrics(self) -> Dict:
        """
        Check throughput metrics and detect anomalies
        """
        results = {
            "component": "throughput",
            "timestamp": datetime.utcnow().isoformat(),
            "status": "HEALTHY",
            "details": {}
        }
        
        if not self.snowflake_conn:
            return results
        
        try:
            cursor = self.snowflake_conn.cursor()
            
            # Get throughput for last hour and previous hour
            cursor.execute("""
                WITH current_hour AS (
                    SELECT 
                        COUNT(*) as transaction_count,
                        SUM(amount_usd) as total_volume,
                        AVG(latency_seconds) as avg_latency,
                        AVG(fraud_score) as avg_fraud_score
                    FROM BANK_DATA.MART.TRANSACTIONS_FACT
                    WHERE event_time > DATEADD(hour, -1, CURRENT_TIMESTAMP())
                ),
                previous_hour AS (
                    SELECT 
                        COUNT(*) as transaction_count
                    FROM BANK_DATA.MART.TRANSACTIONS_FACT
                    WHERE event_time BETWEEN DATEADD(hour, -2, CURRENT_TIMESTAMP()) 
                        AND DATEADD(hour, -1, CURRENT_TIMESTAMP())
                )
                SELECT 
                    c.*,
                    p.transaction_count as previous_count
                FROM current_hour c, previous_hour p
            """)
            
            metrics = cursor.fetchone()
            if metrics:
                results["details"]["current_txns"] = metrics[0]
                results["details"]["current_volume"] = metrics[1]
                results["details"]["avg_latency"] = metrics[2]
                results["details"]["avg_fraud_score"] = metrics[3]
                results["details"]["previous_txns"] = metrics[4]
                
                # Calculate throughput change
                if metrics[4] > 0:
                    change = ((metrics[0] - metrics[4]) / metrics[4]) * 100
                    results["details"]["change_percent"] = round(change, 2)
                    
                    # Alert on significant drop
                    if change < -self.thresholds['throughput_drop_warning']:
                        results["status"] = "WARNING"
                        results["details"]["alert"] = f"Throughput dropped {abs(change):.1f}%"
                
                # Check fraud rate
                fraud_rate = (results["details"].get("fraud_count", 0) / metrics[0]) * 100 if metrics[0] > 0 else 0
                results["details"]["fraud_rate"] = round(fraud_rate, 2)
                
                if fraud_rate > self.thresholds['fraud_rate_critical']:
                    results["status"] = "CRITICAL"
                elif fraud_rate > self.thresholds['fraud_rate_warning']:
                    results["status"] = "WARNING"
            
            cursor.close()
            
        except Exception as e:
            results["details"]["error"] = str(e)
            logger.error(f"Throughput check failed: {e}")
        
        return results
    
    def check_pipeline_latency(self) -> Dict:
        """
        Check end-to-end pipeline latency
        """
        results = {
            "component": "latency",
            "timestamp": datetime.utcnow().isoformat(),
            "status": "HEALTHY",
            "details": {}
        }
        
        if not self.snowflake_conn:
            return results
        
        try:
            cursor = self.snowflake_conn.cursor()
            
            # Get latency percentiles for last hour
            cursor.execute("""
                SELECT 
                    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY latency_seconds) as p50,
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_seconds) as p95,
                    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY latency_seconds) as p99,
                    MAX(latency_seconds) as max_latency
                FROM BANK_DATA.MART.TRANSACTIONS_FACT
                WHERE event_time > DATEADD(hour, -1, CURRENT_TIMESTAMP())
            """)
            
            latency = cursor.fetchone()
            if latency:
                results["details"]["p50_latency"] = round(latency[0], 2) if latency[0] else 0
                results["details"]["p95_latency"] = round(latency[1], 2) if latency[1] else 0
                results["details"]["p99_latency"] = round(latency[2], 2) if latency[2] else 0
                results["details"]["max_latency"] = round(latency[3], 2) if latency[3] else 0
                
                # Check thresholds
                p95 = results["details"]["p95_latency"]
                if p95 > self.thresholds['latency_p95_critical']:
                    results["status"] = "CRITICAL"
                elif p95 > self.thresholds['latency_p95_warning']:
                    results["status"] = "WARNING"
            
            cursor.close()
            
        except Exception as e:
            results["details"]["error"] = str(e)
            logger.error(f"Latency check failed: {e}")
        
        return results
    
    # ==================== Alert Management ====================
    
    def create_alert(self, title: str, message: str, severity: str, component: str) -> Alert:
        """Create and track a new alert"""
        alert_id = f"{component}_{datetime.utcnow().timestamp()}"
        alert = Alert(
            id=alert_id,
            title=title,
            message=message,
            severity=severity,
            component=component,
            timestamp=datetime.utcnow()
        )
        
        # Check if similar alert already exists
        existing = self.active_alerts.get(component)
        if existing and existing.severity == severity:
            # Update existing alert with new timestamp
            existing.timestamp = alert.timestamp
            existing.message = message
            return existing
        
        # Add to active alerts
        self.active_alerts[component] = alert
        self.alert_history.append(alert)
        
        # Send notifications
        self.send_alert_notifications(alert)
        
        logger.warning(f"Alert created: {severity} - {title}")
        return alert
    
    def resolve_alert(self, component: str):
        """Resolve an active alert"""
        if component in self.active_alerts:
            alert = self.active_alerts[component]
            alert.resolved = True
            alert.resolved_timestamp = datetime.utcnow()
            del self.active_alerts[component]
            
            # Send resolution notification
            self.send_alert_notifications(alert, resolved=True)
            logger.info(f"Alert resolved: {component}")
    
    def send_alert_notifications(self, alert: Alert, resolved: bool = False):
        """Send alert to configured notification channels"""
        if resolved:
            title = f"✅ RESOLVED: {alert.title}"
            color = "good"
        else:
            title = f"🚨 {alert.severity}: {alert.title}"
            color = "danger" if alert.severity == "CRITICAL" else "warning"
        
        # Send to Slack
        if self.slack_webhook:
            self._send_slack_alert(alert, title, color, resolved)
        
        # Send to Teams
        if self.teams_webhook:
            self._send_teams_alert(alert, resolved)
        
        # Send email for critical alerts
        if alert.severity == "CRITICAL" and self.email_config:
            self._send_email_alert(alert, resolved)
    
    def _send_slack_alert(self, alert: Alert, title: str, color: str, resolved: bool):
        """Send alert to Slack"""
        slack_data = {
            "attachments": [{
                "fallback": title,
                "color": color,
                "title": title,
                "text": alert.message,
                "fields": [
                    {
                        "title": "Component",
                        "value": alert.component,
                        "short": True
                    },
                    {
                        "title": "Timestamp",
                        "value": alert.timestamp.isoformat(),
                        "short": True
                    },
                    {
                        "title": "Severity",
                        "value": alert.severity,
                        "short": True
                    }
                ]
            }]
        }
        
        try:
            response = requests.post(self.slack_webhook, json=slack_data, timeout=5)
            if response.status_code != 200:
                logger.error(f"Slack alert failed: {response.text}")
        except Exception as e:
            logger.error(f"Failed to send Slack alert: {e}")
    
    def _send_teams_alert(self, alert: Alert, resolved: bool):
        """Send alert to Microsoft Teams"""
        color = "FF0000" if alert.severity == "CRITICAL" else "FFA500"
        if resolved:
            color = "00FF00"
        
        teams_data = {
            "@type": "MessageCard",
            "@context": "https://schema.org/extensions",
            "themeColor": color,
            "summary": alert.title,
            "sections": [{
                "activityTitle": alert.title,
                "facts": [
                    {"name": "Message", "value": alert.message},
                    {"name": "Component", "value": alert.component},
                    {"name": "Timestamp", "value": alert.timestamp.isoformat()},
                    {"name": "Severity", "value": alert.severity}
                ]
            }]
        }
        
        try:
            response = requests.post(self.teams_webhook, json=teams_data, timeout=5)
            if response.status_code != 200:
                logger.error(f"Teams alert failed: {response.text}")
        except Exception as e:
            logger.error(f"Failed to send Teams alert: {e}")
    
    def _send_email_alert(self, alert: Alert, resolved: bool):
        """Send email alert for critical issues"""
        if not self.email_config:
            return
        
        subject = f"{'RESOLVED: ' if resolved else ''}[{alert.severity}] {alert.title}"
        
        body = f"""
        Pipeline Monitoring Alert
        
        Component: {alert.component}
        Severity: {alert.severity}
        Time: {alert.timestamp.isoformat()}
        
        Message:
        {alert.message}
        
        {'This alert has been resolved.' if resolved else 'Please investigate immediately.'}
        """
        
        msg = MIMEMultipart()
        msg['From'] = self.email_config.get('from', 'monitoring@centralbank.gov')
        msg['To'] = self.email_config.get('to', 'de-alerts@centralbank.gov')
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))
        
        try:
            server = smtplib.SMTP(self.email_config.get('smtp_server', 'smtp.gmail.com'), 
                                  self.email_config.get('smtp_port', 587))
            server.starttls()
            if 'username' in self.email_config:
                server.login(self.email_config['username'], self.email_config['password'])
            server.send_message(msg)
            server.quit()
        except Exception as e:
            logger.error(f"Failed to send email alert: {e}")
    
    # ==================== Metrics Collection ====================
    
    def collect_metrics(self) -> List[Metric]:
        """Collect all pipeline metrics"""
        metrics = []
        
        # Run all health checks
        kafka_health = self.check_kafka_health()
        spark_health = self.check_spark_streaming_job()
        snowflake_health = self.check_snowflake_health()
        quality_health = self.check_data_quality()
        throughput_health = self.check_throughput_metrics()
        latency_health = self.check_pipeline_latency()
        
        # Extract metrics
        if kafka_health.get("details", {}).get("consumer_lag"):
            lag = kafka_health["details"]["consumer_lag"].get("total_lag", 0)
            metrics.append(Metric(
                name="kafka_consumer_lag",
                value=lag,
                timestamp=datetime.utcnow(),
                unit="messages",
                status=kafka_health["status"]
            ))
        
        if throughput_health.get("details"):
            metrics.append(Metric(
                name="throughput_tps",
                value=throughput_health["details"].get("current_txns", 0) / 3600,
                timestamp=datetime.utcnow(),
                unit="txns/sec",
                status=throughput_health["status"]
            ))
        
        if latency_health.get("details"):
            metrics.append(Metric(
                name="latency_p95",
                value=latency_health["details"].get("p95_latency", 0),
                timestamp=datetime.utcnow(),
                unit="seconds",
                status=latency_health["status"]
            ))
        
        if quality_health.get("details"):
            metrics.append(Metric(
                name="quality_score",
                value=quality_health["details"].get("success_rate", 0),
                timestamp=datetime.utcnow(),
                unit="percent",
                status=quality_health["status"]
            ))
        
        # Store metrics
        self.metrics_history.extend(metrics)
        
        # Trim history (keep last 10000 metrics)
        if len(self.metrics_history) > 10000:
            self.metrics_history = self.metrics_history[-10000:]
        
        return metrics
    
    def store_metrics_to_snowflake(self, metrics: List[Metric]):
        """Store collected metrics to Snowflake for historical analysis"""
        if not self.snowflake_conn:
            return
        
        try:
            cursor = self.snowflake_conn.cursor()
            
            for metric in metrics:
                cursor.execute("""
                    INSERT INTO BANK_DATA.OPS.STREAMING_METRICS
                    (metric_id, metric_name, metric_value, metric_timestamp, 
                     unit, status, source_system)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (
                    str(uuid.uuid4()),
                    metric.name,
                    metric.value,
                    metric.timestamp,
                    metric.unit,
                    metric.status,
                    'pipeline_monitor'
                ))
            
            self.snowflake_conn.commit()
            cursor.close()
            
        except Exception as e:
            logger.error(f"Failed to store metrics: {e}")
    
    # ==================== Automated Recovery Actions ====================
    
    def execute_recovery_action(self, component: str, issue: str) -> bool:
        """
        Attempt automated recovery for common issues
        Returns True if recovery was successful
        """
        logger.info(f"Attempting recovery for {component}: {issue}")
        
        if component == "kafka":
            return self._recover_kafka(issue)
        elif component == "spark":
            return self._recover_spark(issue)
        elif component == "snowflake":
            return self._recover_snowflake(issue)
        elif component == "throughput":
            return self._recover_throughput(issue)
        
        return False
    
    def _recover_kafka(self, issue: str) -> bool:
        """Recover Kafka consumer lag issues"""
        try:
            if "lag" in issue.lower():
                # Reset consumer group offsets if lag is too high
                logger.warning("Resetting Kafka consumer offsets due to high lag")
                subprocess.run([
                    "kafka-consumer-groups",
                    "--bootstrap-server", self.kafka_bootstrap,
                    "--group", "bank-transaction-consumer",
                    "--reset-offsets",
                    "--to-latest",
                    "--execute",
                    "--all-topics"
                ], capture_output=True)
                return True
        except Exception as e:
            logger.error(f"Kafka recovery failed: {e}")
        return False
    
    def _recover_spark(self, issue: str) -> bool:
        """Recover Spark streaming job"""
        try:
            # Find and kill stuck Spark processes
            for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
                try:
                    if 'spark' in proc.info['name'].lower() and \
                       'streaming' in ' '.join(proc.info['cmdline']).lower():
                        proc.terminate()
                        logger.info(f"Terminated Spark process: {proc.info['pid']}")
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            
            # Restart Spark job (would need job-specific logic)
            return True
            
        except Exception as e:
            logger.error(f"Spark recovery failed: {e}")
        return False
    
    def _recover_snowflake(self, issue: str) -> bool:
        """Recover Snowflake issues"""
        try:
            if self.snowflake_conn:
                cursor = self.snowflake_conn.cursor()
                # Suspend and resume warehouse
                cursor.execute("ALTER WAREHOUSE STREAMING_WH SUSPEND")
                time.sleep(10)
                cursor.execute("ALTER WAREHOUSE STREAMING_WH RESUME")
                cursor.close()
                return True
        except Exception as e:
            logger.error(f"Snowflake recovery failed: {e}")
        return False
    
    def _recover_throughput(self, issue: str) -> bool:
        """Recover throughput issues"""
        # This might involve scaling resources or checking upstream
        logger.info("Throughput issue detected - monitoring only, no auto-recovery")
        return False
    
    # ==================== Main Monitoring Loop ====================
    
    def run_health_check(self) -> Dict:
        """
        Run complete health check and trigger alerts
        """
        logger.info("Running comprehensive health check...")
        
        health_status = {
            "timestamp": datetime.utcnow().isoformat(),
            "components": {},
            "overall_status": "HEALTHY",
            "alerts": []
        }
        
        # Run all checks
        checks = {
            "kafka": self.check_kafka_health(),
            "spark": self.check_spark_streaming_job(),
            "snowflake": self.check_snowflake_health(),
            "data_quality": self.check_data_quality(),
            "throughput": self.check_throughput_metrics(),
            "latency": self.check_pipeline_latency()
        }
        
        # Process results and create alerts
        for component, result in checks.items():
            health_status["components"][component] = result
            
            status = result.get("status", "UNKNOWN")
            
            if status == "CRITICAL":
                health_status["overall_status"] = "CRITICAL"
                
                # Create or update alert
                alert_title = f"{component.upper()} Health Check Failed"
                alert_message = self._format_alert_message(component, result)
                
                alert = self.create_alert(
                    title=alert_title,
                    message=alert_message,
                    severity="CRITICAL",
                    component=component
                )
                health_status["alerts"].append(asdict(alert))
                
                # Attempt recovery
                if self.execute_recovery_action(component, alert_message):
                    logger.info(f"Recovery attempted for {component}")
                    
            elif status == "WARNING":
                if health_status["overall_status"] != "CRITICAL":
                    health_status["overall_status"] = "WARNING"
                
                alert = self.create_alert(
                    title=f"{component.upper()} Health Check Warning",
                    message=self._format_alert_message(component, result),
                    severity="WARNING",
                    component=component
                )
                health_status["alerts"].append(asdict(alert))
                
            else:
                # Component is healthy, resolve any existing alerts
                if component in self.active_alerts:
                    self.resolve_alert(component)
        
        # Collect and store metrics
        metrics = self.collect_metrics()
        self.store_metrics_to_snowflake(metrics)
        
        return health_status
    
    def _format_alert_message(self, component: str, result: Dict) -> str:
        """Format alert message from health check results"""
        message = f"{component.upper()} check failed:\n"
        
        if "details" in result:
            details = result["details"]
            
            if component == "kafka" and "consumer_lag" in details:
                message += f"Consumer lag: {details['consumer_lag'].get('total_lag', 0)} messages"
            elif component == "data_quality":
                message += f"Quality score: {details.get('success_rate', 0)}%"
            elif component == "latency":
                message += f"P95 latency: {details.get('p95_latency', 0)} seconds"
            elif component == "throughput":
                message += f"Throughput: {details.get('current_txns', 0)} txns/hour\n"
                message += f"Change: {details.get('change_percent', 0)}%"
            elif "error" in details:
                message += f"Error: {details['error']}"
        
        return message
    
    def monitor_continuously(self, interval_seconds: int = 60):
        """
        Run continuous monitoring with specified interval
        """
        logger.info(f"Starting continuous monitoring (interval: {interval_seconds}s)")
        
        while not self.stop_monitoring.is_set():
            try:
                # Run health check
                health = self.run_health_check()
                
                # Log summary
                logger.info(f"Health status: {health['overall_status']} - {len(health['alerts'])} active alerts")
                
                # Detailed logging for critical status
                if health['overall_status'] == "CRITICAL":
                    for component, result in health['components'].items():
                        if result.get('status') == 'CRITICAL':
                            logger.error(f"CRITICAL: {component} - {result.get('details', {})}")
                
                # Wait for next interval
                time.sleep(interval_seconds)
                
            except KeyboardInterrupt:
                logger.info("Monitoring stopped by user")
                break
            except Exception as e:
                logger.error(f"Monitoring loop error: {e}")
                time.sleep(interval_seconds)
    
    def stop(self):
        """Stop continuous monitoring"""
        self.stop_monitoring.set()
        if self.snowflake_conn:
            self.snowflake_conn.close()
        if self.kafka_admin:
            self.kafka_admin.close()
        if self.kafka_consumer:
            self.kafka_consumer.close()
        logger.info("Pipeline monitor stopped")
    
    def get_alert_summary(self) -> Dict:
        """Get summary of current alerts"""
        return {
            "active_alerts": len(self.active_alerts),
            "total_alerts_24h": len([a for a in self.alert_history 
                                      if a.timestamp > datetime.utcnow() - timedelta(hours=24)]),
            "alerts_by_severity": {
                "CRITICAL": len([a for a in self.active_alerts.values() if a.severity == "CRITICAL"]),
                "WARNING": len([a for a in self.active_alerts.values() if a.severity == "WARNING"]),
                "INFO": len([a for a in self.active_alerts.values() if a.severity == "INFO"])
            },
            "alerts_by_component": {
                component: alert.severity 
                for component, alert in self.active_alerts.items()
            }
        }
    
    def get_metrics_trend(self, metric_name: str, hours: int = 24) -> List[Dict]:
        """Get historical metrics trend"""
        cutoff = datetime.utcnow() - timedelta(hours=hours)
        metrics = [m for m in self.metrics_history 
                   if m.name == metric_name and m.timestamp > cutoff]
        
        return [
            {
                "timestamp": m.timestamp.isoformat(),
                "value": m.value,
                "unit": m.unit,
                "status": m.status
            }
            for m in metrics
        ]

# ==================== CLI Interface ====================

if __name__ == "__main__":
    import argparse
    import os
    
    parser = argparse.ArgumentParser(description='Pipeline Monitor')
    parser.add_argument('--kafka', default=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092'),
                       help='Kafka bootstrap servers')
    parser.add_argument('--interval', type=int, default=60,
                       help='Monitoring interval in seconds')
    parser.add_argument('--slack-webhook', default=os.getenv('SLACK_WEBHOOK'),
                       help='Slack webhook URL')
    parser.add_argument('--teams-webhook', default=os.getenv('TEAMS_WEBHOOK'),
                       help='Teams webhook URL')
    parser.add_argument('--once', action='store_true',
                       help='Run once and exit')
    
    args = parser.parse_args()
    
    # Snowflake config from environment
    snowflake_config = {
        'account': os.getenv('SNOWFLAKE_ACCOUNT'),
        'user': os.getenv('SNOWFLAKE_USER'),
        'password': os.getenv('SNOWFLAKE_PASSWORD'),
        'database': 'BANK_DATA',
        'schema': 'OPS'
    }
    
    monitor = PipelineMonitor(
        kafka_bootstrap=args.kafka,
        snowflake_config=snowflake_config,
        slack_webhook=args.slack_webhook,
        teams_webhook=args.teams_webhook
    )
    
    try:
        if args.once:
            health = monitor.run_health_check()
            print(json.dumps(health, indent=2, default=str))
        else:
            monitor.monitor_continuously(interval_seconds=args.interval)
    except KeyboardInterrupt:
        monitor.stop()