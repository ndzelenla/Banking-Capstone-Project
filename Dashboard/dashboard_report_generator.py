# dashboard/report_generator.py
"""
Generate HTML reports for the pipeline dashboard
"""

import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime, timedelta
import snowflake.connector
import logging
import base64
import io

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DashboardReportGenerator:
    """Generate HTML reports with visualizations"""
    
    def __init__(self, snowflake_config: dict):
        self.snowflake_config = snowflake_config
        self.conn = snowflake.connector.connect(**snowflake_config)
        
    def get_transaction_volume_data(self) -> pd.DataFrame:
        """Get transaction volume data for chart"""
        query = """
        SELECT 
            DATE_TRUNC('hour', event_time) as hour,
            bank_id,
            COUNT(*) as transaction_count,
            SUM(amount_usd) as volume
        FROM BANK_DATA.MART.TRANSACTIONS_FACT
        WHERE event_time > DATEADD(day, -1, CURRENT_TIMESTAMP())
        GROUP BY 1, 2
        ORDER BY hour
        """
        return pd.read_sql(query, self.conn)
    
    def get_fraud_trends(self) -> pd.DataFrame:
        """Get fraud trends data"""
        query = """
        SELECT 
            DATE_TRUNC('hour', event_time) as hour,
            COUNT(*) as fraud_count,
            SUM(amount_usd) as fraud_volume,
            AVG(fraud_score) as avg_fraud_score
        FROM BANK_DATA.MART.TRANSACTIONS_FACT
        WHERE risk_flag = TRUE
          AND event_time > DATEADD(day, -7, CURRENT_TIMESTAMP())
        GROUP BY 1
        ORDER BY hour
        """
        return pd.read_sql(query, self.conn)
    
    def get_latency_trends(self) -> pd.DataFrame:
        """Get latency trends data"""
        query = """
        SELECT 
            DATE_TRUNC('hour', processing_time) as hour,
            PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_seconds) as p95_latency,
            PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY latency_seconds) as p99_latency
        FROM BANK_DATA.MART.TRANSACTIONS_FACT
        WHERE processing_time > DATEADD(day, -7, CURRENT_TIMESTAMP())
        GROUP BY 1
        ORDER BY hour
        """
        return pd.read_sql(query, self.conn)
    
    def get_quality_score(self) -> pd.DataFrame:
        """Get quality score trends"""
        query = """
        SELECT 
            DATE_TRUNC('hour', validation_timestamp) as hour,
            AVG(success_rate) as quality_score
        FROM BANK_DATA.OPS.VALIDATION_RESULTS
        WHERE validation_timestamp > DATEADD(day, -7, CURRENT_TIMESTAMP())
        GROUP BY 1
        ORDER BY hour
        """
        return pd.read_sql(query, self.conn)
    
    def create_volume_chart(self, df: pd.DataFrame) -> str:
        """Create transaction volume chart"""
        fig, ax = plt.subplots(figsize=(12, 6))
        
        for bank in df['BANK_ID'].unique():
            bank_data = df[df['BANK_ID'] == bank]
            ax.plot(bank_data['HOUR'], bank_data['TRANSACTION_COUNT'], 
                   label=bank, linewidth=2)
        
        ax.set_xlabel('Hour')
        ax.set_ylabel('Transaction Count')
        ax.set_title('Transaction Volume by Bank (Last 24 Hours)')
        ax.legend(bbox_to_anchor=(1.05, 1), loc='upper left')
        ax.grid(True, alpha=0.3)
        plt.xticks(rotation=45)
        plt.tight_layout()
        
        # Convert to base64
        img = io.BytesIO()
        plt.savefig(img, format='png', dpi=100, bbox_inches='tight')
        img.seek(0)
        plt.close()
        
        return base64.b64encode(img.getvalue()).decode()
    
    def create_fraud_chart(self, df: pd.DataFrame) -> str:
        """Create fraud trends chart"""
        fig, ax = plt.subplots(figsize=(12, 6))
        
        ax.plot(df['HOUR'], df['FRAUD_COUNT'], color='red', 
               linewidth=2, marker='o', markersize=4)
        ax.set_xlabel('Hour')
        ax.set_ylabel('Fraud Count')
        ax.set_title('Fraud Trends (Last 7 Days)')
        ax.grid(True, alpha=0.3)
        plt.xticks(rotation=45)
        plt.tight_layout()
        
        img = io.BytesIO()
        plt.savefig(img, format='png', dpi=100, bbox_inches='tight')
        img.seek(0)
        plt.close()
        
        return base64.b64encode(img.getvalue()).decode()
    
    def create_latency_chart(self, df: pd.DataFrame) -> str:
        """Create latency chart"""
        fig, ax = plt.subplots(figsize=(12, 6))
        
        ax.plot(df['HOUR'], df['P95_LATENCY'], label='P95', 
               linewidth=2, color='blue')
        ax.plot(df['HOUR'], df['P99_LATENCY'], label='P99', 
               linewidth=2, color='orange')
        ax.axhline(y=180, color='red', linestyle='--', 
                  label='Target (3 min)')
        
        ax.set_xlabel('Hour')
        ax.set_ylabel('Latency (seconds)')
        ax.set_title('Processing Latency (Last 7 Days)')
        ax.legend()
        ax.grid(True, alpha=0.3)
        plt.xticks(rotation=45)
        plt.tight_layout()
        
        img = io.BytesIO()
        plt.savefig(img, format='png', dpi=100, bbox_inches='tight')
        img.seek(0)
        plt.close()
        
        return base64.b64encode(img.getvalue()).decode()
    
    def create_quality_chart(self, df: pd.DataFrame) -> str:
        """Create quality score chart"""
        fig, ax = plt.subplots(figsize=(12, 6))
        
        ax.plot(df['HOUR'], df['QUALITY_SCORE'], color='green', 
               linewidth=2, marker='o', markersize=4)
        ax.axhline(y=95, color='red', linestyle='--', 
                  label='Quality Threshold (95%)')
        
        ax.set_xlabel('Hour')
        ax.set_ylabel('Quality Score (%)')
        ax.set_title('Data Quality Score (Last 7 Days)')
        ax.legend()
        ax.grid(True, alpha=0.3)
        plt.xticks(rotation=45)
        plt.tight_layout()
        
        img = io.BytesIO()
        plt.savefig(img, format='png', dpi=100, bbox_inches='tight')
        img.seek(0)
        plt.close()
        
        return base64.b64encode(img.getvalue()).decode()
    
    def generate_html_report(self) -> str:
        """Generate complete HTML dashboard report"""
        
        # Get data
        volume_data = self.get_transaction_volume_data()
        fraud_data = self.get_fraud_trends()
        latency_data = self.get_latency_trends()
        quality_data = self.get_quality_score()
        
        # Create charts
        volume_chart = self.create_volume_chart(volume_data)
        fraud_chart = self.create_fraud_chart(fraud_data)
        latency_chart = self.create_latency_chart(latency_data)
        quality_chart = self.create_quality_chart(quality_data)
        
        # Get summary metrics
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT * FROM BANK_DATA.REPORTS.DASHBOARD_SUMMARY
        """)
        summary = cursor.fetchone()
        cursor.close()
        
        # Generate HTML
        html = f"""
        <!DOCTYPE html>
        <html>
        <head>
            <title>Bank Transaction Pipeline Dashboard</title>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; background-color: #f5f5f5; }}
                .header {{ background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); 
                          color: white; padding: 20px; border-radius: 10px; margin-bottom: 20px; }}
                .metrics {{ display: grid; grid-template-columns: repeat(5, 1fr); gap: 20px; margin-bottom: 20px; }}
                .metric-card {{ background: white; padding: 20px; border-radius: 10px; 
                               box-shadow: 0 2px 4px rgba(0,0,0,0.1); text-align: center; }}
                .metric-value {{ font-size: 28px; font-weight: bold; color: #667eea; margin: 10px 0; }}
                .metric-label {{ color: #666; font-size: 14px; text-transform: uppercase; }}
                .chart {{ background: white; padding: 20px; border-radius: 10px; 
                        margin-bottom: 20px; box-shadow: 0 2px 4px rgba(0,0,0,0.1); }}
                .chart-title {{ font-size: 18px; font-weight: bold; margin-bottom: 15px; color: #333; }}
                .status-good {{ color: green; }}
                .status-warning {{ color: orange; }}
                .status-critical {{ color: red; }}
                .footer {{ text-align: center; margin-top: 20px; color: #666; }}
            </style>
        </head>
        <body>
            <div class="header">
                <h1>🏦 Central Bank Transaction Pipeline Dashboard</h1>
                <p>Generated: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}</p>
            </div>
            
            <div class="metrics">
                <div class="metric-card">
                    <div class="metric-label">24h Transactions</div>
                    <div class="metric-value">{summary[0]:,}</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">24h Fraud Cases</div>
                    <div class="metric-value">{summary[1]:,}</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">24h Volume (USD)</div>
                    <div class="metric-value">${summary[2]:,.0f}</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">Avg Latency</div>
                    <div class="metric-value">{summary[3]:.1f}s</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">Quality Score</div>
                    <div class="metric-value">{summary[6]:.1f}%</div>
                </div>
            </div>
            
            <div class="chart">
                <div class="chart-title">📊 Transaction Volume by Bank (Last 24 Hours)</div>
                <img src="data:image/png;base64,{volume_chart}" style="width: 100%;">
            </div>
            
            <div class="chart">
                <div class="chart-title">🚨 Fraud Trends (Last 7 Days)</div>
                <img src="data:image/png;base64,{fraud_chart}" style="width: 100%;">
            </div>
            
            <div class="chart">
                <div class="chart-title">⏱️ Processing Latency (Last 7 Days)</div>
                <img src="data:image/png;base64,{latency_chart}" style="width: 100%;">
            </div>
            
            <div class="chart">
                <div class="chart-title">✅ Data Quality Score (Last 7 Days)</div>
                <img src="data:image/png;base64,{quality_chart}" style="width: 100%;">
            </div>
            
            <div class="footer">
                <p>Data refreshed every hour | Source: Central Bank Data Pipeline | Version 2.0</p>
            </div>
        </body>
        </html>
        """
        
        return html
    
    def save_report(self, output_path: str):
        """Save report to file"""
        html = self.generate_html_report()
        with open(output_path, 'w') as f:
            f.write(html)
        logger.info(f"Report saved to {output_path}")
        return output_path
    
    def close(self):
        """Close connections"""
        self.conn.close()

# Airflow task wrapper
def generate_reports_task(**context):
    """Airflow task to generate reports"""
    report_generator = DashboardReportGenerator({
        'account': Variable.get("snowflake_account"),
        'user': Variable.get("snowflake_user"),
        'password': Variable.get("snowflake_password"),
        'database': 'BANK_DATA',
        'schema': 'REPORTS'
    })
    
    # Generate report
    report_path = f"/tmp/dashboard_report_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.html"
    report_generator.save_report(report_path)
    
    # Upload to Azure Storage (optional)
    # upload_to_azure(report_path)
    
    report_generator.close()
    return report_path