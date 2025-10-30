"""
Streamlit Dashboard for Fraud Detection System
Real-time visualization of fraud metrics with focus on stateful aggregations.
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import sqlite3
import json
import time
from datetime import datetime, timedelta
from collections import defaultdict
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class FraudMetricsCollector:
    """Collects and aggregates fraud detection metrics."""
    
    def __init__(self, db_path: str = "fraud_alerts.db"):
        self.db_path = db_path
        self.ensure_database()
    
    def ensure_database(self):
        """Ensure the database and tables exist."""
        try:
            conn = sqlite3.connect(self.db_path)
            conn.execute('''
                CREATE TABLE IF NOT EXISTS fraud_alerts (
                    alert_id TEXT PRIMARY KEY,
                    transaction_id TEXT,
                    user_id TEXT,
                    amount REAL,
                    fraud_score REAL,
                    triggered_rules TEXT,
                    timestamp INTEGER,
                    severity TEXT,
                    transaction_data TEXT
                )
            ''')
            conn.commit()
            conn.close()
        except Exception as e:
            logger.error(f"Database setup error: {e}")
    
    def get_velocity_metrics(self, hours: int = 24) -> pd.DataFrame:
        """Get velocity-based fraud metrics (stateful)."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            query = """
                SELECT user_id, COUNT(*) as alert_count, 
                       SUM(amount) as total_amount,
                       AVG(fraud_score) as avg_fraud_score,
                       MIN(timestamp) as first_alert,
                       MAX(timestamp) as last_alert
                FROM fraud_alerts 
                WHERE timestamp > ?
                GROUP BY user_id
                HAVING alert_count > 1
                ORDER BY alert_count DESC, total_amount DESC
                LIMIT 20
            """
            df = pd.read_sql_query(query, conn, params=(cutoff_time,))
            conn.close()
            
            if not df.empty:
                df['time_span_minutes'] = (df['last_alert'] - df['first_alert']) / (1000 * 60)
                df['velocity_score'] = df['alert_count'] / (df['time_span_minutes'] + 1)  # +1 to avoid division by zero
            
            return df
        except Exception as e:
            logger.error(f"Error getting velocity metrics: {e}")
            return pd.DataFrame()
    
    def get_geographic_aggregations(self, hours: int = 24) -> pd.DataFrame:
        """Get geographic-based fraud aggregations."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            query = """
                SELECT transaction_data, amount, fraud_score, timestamp
                FROM fraud_alerts 
                WHERE timestamp > ?
            """
            results = conn.execute(query, (cutoff_time,)).fetchall()
            conn.close()
            
            geo_data = []
            for row in results:
                try:
                    tx_data = json.loads(row[0]) if row[0] else {}
                    location = tx_data.get('location', {})
                    geo_data.append({
                        'country': location.get('country', 'Unknown'),
                        'city': location.get('city', 'Unknown'),
                        'amount': row[1],
                        'fraud_score': row[2],
                        'timestamp': row[3]
                    })
                except (json.JSONDecodeError, TypeError):
                    continue
            
            if geo_data:
                df = pd.DataFrame(geo_data)
                # Aggregate by country
                country_agg = df.groupby('country').agg({
                    'amount': ['count', 'sum', 'mean'],
                    'fraud_score': 'mean'
                }).round(3)
                
                country_agg.columns = ['alert_count', 'total_amount', 'avg_amount', 'avg_fraud_score']
                country_agg = country_agg.reset_index()
                return country_agg.sort_values('alert_count', ascending=False)
            
            return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting geographic aggregations: {e}")
            return pd.DataFrame()
    
    def get_merchant_risk_aggregations(self, hours: int = 24) -> pd.DataFrame:
        """Get merchant category risk aggregations."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            query = """
                SELECT transaction_data, amount, fraud_score
                FROM fraud_alerts 
                WHERE timestamp > ?
            """
            results = conn.execute(query, (cutoff_time,)).fetchall()
            conn.close()
            
            merchant_data = []
            for row in results:
                try:
                    tx_data = json.loads(row[0]) if row[0] else {}
                    merchant_data.append({
                        'merchant_category': tx_data.get('merchant_category', 'Unknown'),
                        'merchant_name': tx_data.get('merchant_name', 'Unknown'),
                        'amount': row[1],
                        'fraud_score': row[2]
                    })
                except (json.JSONDecodeError, TypeError):
                    continue
            
            if merchant_data:
                df = pd.DataFrame(merchant_data)
                # Aggregate by merchant category
                merchant_agg = df.groupby(['merchant_category', 'merchant_name']).agg({
                    'amount': ['count', 'sum', 'mean'],
                    'fraud_score': 'mean'
                }).round(3)
                
                merchant_agg.columns = ['alert_count', 'total_amount', 'avg_amount', 'avg_fraud_score']
                merchant_agg = merchant_agg.reset_index()
                return merchant_agg.sort_values('alert_count', ascending=False)
            
            return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting merchant aggregations: {e}")
            return pd.DataFrame()
    
    def get_time_series_aggregations(self, hours: int = 24) -> pd.DataFrame:
        """Get time-based fraud aggregations."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            query = """
                SELECT timestamp, amount, fraud_score, severity
                FROM fraud_alerts 
                WHERE timestamp > ?
                ORDER BY timestamp
            """
            df = pd.read_sql_query(query, conn, params=(cutoff_time,))
            conn.close()
            
            if not df.empty:
                df['datetime'] = pd.to_datetime(df['timestamp'], unit='ms')
                df['hour'] = df['datetime'].dt.floor('h')
                
                # Aggregate by hour
                hourly_agg = df.groupby('hour').agg({
                    'amount': ['count', 'sum', 'mean'],
                    'fraud_score': ['mean', 'max'],
                    'severity': lambda x: x.value_counts().to_dict()
                }).round(3)
                
                hourly_agg.columns = ['alert_count', 'total_amount', 'avg_amount', 'avg_fraud_score', 'max_fraud_score', 'severity_dist']
                return hourly_agg.reset_index()
            
            return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting time series aggregations: {e}")
            return pd.DataFrame()
    
    def get_spending_pattern_deviations(self, hours: int = 24) -> pd.DataFrame:
        """Get spending pattern deviation metrics (stateful)."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            query = """
                SELECT user_id, amount, fraud_score, timestamp, transaction_data
                FROM fraud_alerts 
                WHERE timestamp > ?
                ORDER BY user_id, timestamp
            """
            results = conn.execute(query, (cutoff_time,)).fetchall()
            conn.close()
            
            user_patterns = defaultdict(list)
            for row in results:
                user_id, amount, fraud_score, timestamp, tx_data = row
                try:
                    tx_parsed = json.loads(tx_data) if tx_data else {}
                    customer_profile = tx_parsed.get('customer_profile', {})
                    avg_amount = customer_profile.get('avg_transaction_amount', amount)
                    
                    deviation = (amount - avg_amount) / (avg_amount + 1)  # Normalize
                    user_patterns[user_id].append({
                        'amount': amount,
                        'avg_amount': avg_amount,
                        'deviation': deviation,
                        'fraud_score': fraud_score,
                        'timestamp': timestamp
                    })
                except (json.JSONDecodeError, TypeError):
                    continue
            
            # Calculate pattern metrics for each user
            pattern_data = []
            for user_id, transactions in user_patterns.items():
                if len(transactions) > 1:
                    amounts = [t['amount'] for t in transactions]
                    deviations = [t['deviation'] for t in transactions]
                    fraud_scores = [t['fraud_score'] for t in transactions]
                    
                    pattern_data.append({
                        'user_id': user_id,
                        'transaction_count': len(transactions),
                        'amount_std': pd.Series(amounts).std(),
                        'avg_deviation': sum(deviations) / len(deviations),
                        'max_deviation': max(deviations),
                        'avg_fraud_score': sum(fraud_scores) / len(fraud_scores),
                        'pattern_risk': sum(deviations) * sum(fraud_scores) / len(transactions)
                    })
            
            if pattern_data:
                df = pd.DataFrame(pattern_data)
                return df.sort_values('pattern_risk', ascending=False)
            
            return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting spending pattern deviations: {e}")
            return pd.DataFrame()
    
    def get_aggregate_metrics(self, hours: int = 24) -> dict:
        """Get aggregate metrics across all fraud alerts."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            
            # Get overall aggregate statistics
            query = """
                SELECT 
                    COUNT(*) as total_flagged,
                    COUNT(DISTINCT user_id) as unique_users,
                    SUM(amount) as total_amount,
                    AVG(amount) as avg_amount,
                    AVG(fraud_score) as avg_fraud_score,
                    MAX(timestamp) as last_updated,
                    COUNT(CASE WHEN severity = 'critical' THEN 1 END) as critical_alerts,
                    COUNT(CASE WHEN severity = 'high' THEN 1 END) as high_alerts,
                    COUNT(CASE WHEN severity = 'medium' THEN 1 END) as medium_alerts,
                    COUNT(CASE WHEN severity = 'low' THEN 1 END) as low_alerts
                FROM fraud_alerts 
                WHERE timestamp > ?
            """
            
            result = conn.execute(query, (cutoff_time,)).fetchone()
            conn.close()
            
            if result:
                return {
                    'total_flagged': result[0] or 0,
                    'unique_users': result[1] or 0,
                    'total_amount': result[2] or 0.0,
                    'avg_amount': result[3] or 0.0,
                    'avg_fraud_score': result[4] or 0.0,
                    'last_updated': result[5] or 0,
                    'severity_breakdown': {
                        'critical': result[6] or 0,
                        'high': result[7] or 0,
                        'medium': result[8] or 0,
                        'low': result[9] or 0
                    }
                }
            else:
                return {
                    'total_flagged': 0,
                    'unique_users': 0,
                    'total_amount': 0.0,
                    'avg_amount': 0.0,
                    'avg_fraud_score': 0.0,
                    'last_updated': 0,
                    'severity_breakdown': {
                        'critical': 0,
                        'high': 0,
                        'medium': 0,
                        'low': 0
                    }
                }
                
        except Exception as e:
            logger.error(f"Error getting aggregate metrics: {e}")
            return {
                'total_flagged': 0,
                'unique_users': 0,
                'total_amount': 0.0,
                'avg_amount': 0.0,
                'avg_fraud_score': 0.0,
                'last_updated': 0,
                'severity_breakdown': {
                    'critical': 0,
                    'high': 0,
                    'medium': 0,
                    'low': 0
                }
            }
    
    def get_partition_analytics(self, hours: int = 24) -> pd.DataFrame:
        """Get partition-specific analytics including fraud rates and load distribution."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            
            query = """
                SELECT 
                    partition_id,
                    COUNT(*) as total_alerts,
                    COUNT(DISTINCT user_id) as unique_users,
                    AVG(fraud_score) as avg_fraud_score,
                    SUM(amount) as total_amount,
                    AVG(amount) as avg_amount,
                    COUNT(CASE WHEN severity = 'critical' THEN 1 END) as critical_alerts,
                    COUNT(CASE WHEN severity = 'high' THEN 1 END) as high_alerts,
                    COUNT(CASE WHEN severity = 'medium' THEN 1 END) as medium_alerts,
                    COUNT(CASE WHEN severity = 'low' THEN 1 END) as low_alerts,
                    MIN(timestamp) as first_alert_time,
                    MAX(timestamp) as last_alert_time
                FROM fraud_alerts 
                WHERE timestamp > ? AND partition_id >= 0
                GROUP BY partition_id
                ORDER BY partition_id
            """
            
            df = pd.read_sql_query(query, conn, params=(cutoff_time,))
            conn.close()
            
            if not df.empty:
                # Calculate additional metrics
                df['fraud_rate'] = (df['total_alerts'] / df['total_alerts'].sum() * 100)
                df['avg_amount_per_user'] = df['total_amount'] / df['unique_users']
                df['severity_score'] = (
                    df['critical_alerts'] * 4 + 
                    df['high_alerts'] * 3 + 
                    df['medium_alerts'] * 2 + 
                    df['low_alerts'] * 1
                ) / df['total_alerts']
                
                # Convert timestamps to readable format
                df['first_alert_time'] = pd.to_datetime(df['first_alert_time'], unit='ms')
                df['last_alert_time'] = pd.to_datetime(df['last_alert_time'], unit='ms')
            
            return df
            
        except Exception as e:
            logger.error(f"Error getting partition analytics: {e}")
            return pd.DataFrame()
    
    def get_partition_load_distribution(self, hours: int = 24) -> dict:
        """Get partition load distribution metrics for load balancing analysis."""
        cutoff_time = int((datetime.now() - timedelta(hours=hours)).timestamp() * 1000)
        
        try:
            conn = sqlite3.connect(self.db_path)
            
            query = """
                SELECT 
                    partition_id,
                    COUNT(*) as alert_count,
                    COUNT(DISTINCT user_id) as unique_users,
                    SUM(amount) as total_amount
                FROM fraud_alerts 
                WHERE timestamp > ? AND partition_id >= 0
                GROUP BY partition_id
                ORDER BY partition_id
            """
            
            result = conn.execute(query, (cutoff_time,)).fetchall()
            conn.close()
            
            if result:
                partition_data = {}
                total_alerts = sum(row[1] for row in result)
                total_users = sum(row[2] for row in result)
                total_amount = sum(row[3] for row in result)
                
                for row in result:
                    partition_id, alert_count, unique_users, amount = row
                    partition_data[f"partition_{partition_id}"] = {
                        'alert_count': alert_count,
                        'alert_percentage': (alert_count / total_alerts * 100) if total_alerts > 0 else 0,
                        'unique_users': unique_users,
                        'user_percentage': (unique_users / total_users * 100) if total_users > 0 else 0,
                        'total_amount': amount or 0,
                        'amount_percentage': (amount / total_amount * 100) if total_amount > 0 else 0,
                        'avg_amount_per_alert': (amount / alert_count) if alert_count > 0 else 0
                    }
                
                # Calculate load balance metrics
                alert_counts = [data['alert_count'] for data in partition_data.values()]
                if alert_counts:
                    avg_load = sum(alert_counts) / len(alert_counts)
                    max_load = max(alert_counts)
                    min_load = min(alert_counts)
                    load_variance = sum((x - avg_load) ** 2 for x in alert_counts) / len(alert_counts)
                    
                    partition_data['_summary'] = {
                        'total_partitions': len(partition_data) - 1,  # Exclude summary itself
                        'avg_load': avg_load,
                        'max_load': max_load,
                        'min_load': min_load,
                        'load_variance': load_variance,
                        'load_balance_ratio': min_load / max_load if max_load > 0 else 0
                    }
                
                return partition_data
            else:
                return {}
                
        except Exception as e:
            logger.error(f"Error getting partition load distribution: {e}")
            return {}

    def get_recent_alerts_with_offset(self, limit: int = 10) -> pd.DataFrame:
        """Get recent fraud alerts with partition and offset information."""
        try:
            conn = sqlite3.connect(self.db_path)
            
            query = """
                SELECT 
                    alert_id,
                    user_id,
                    amount,
                    fraud_score,
                    severity,
                    partition_id,
                    offset_id,
                    datetime(timestamp/1000, 'unixepoch') as alert_time,
                    triggered_rules
                FROM fraud_alerts 
                WHERE partition_id >= 0 AND offset_id >= 0
                ORDER BY timestamp DESC 
                LIMIT ?
            """
            
            df = pd.read_sql_query(query, conn, params=[limit])
            conn.close()
            return df
            
        except Exception as e:
            logger.error(f"Error getting recent alerts with offset: {e}")
            return pd.DataFrame()


def main():
    """Main Streamlit dashboard."""
    st.set_page_config(
        page_title="Fraud Detection Dashboard",
        page_icon="🛡️",
        layout="wide",
        initial_sidebar_state="expanded"
    )
    
    st.title("🛡️ Fraud Detection Analytics Dashboard")
    st.markdown("**Real-time Fraud Detection Metrics with Stateful Aggregations**")
    
    # Initialize metrics collector
    collector = FraudMetricsCollector()
    
    # Sidebar controls
    st.sidebar.header("Dashboard Controls")
    time_range = st.sidebar.selectbox(
        "Time Range",
        [1, 6, 24, 72, 168],  # hours
        index=2,
        format_func=lambda x: f"Last {x} hours" if x <= 24 else f"Last {x//24} days"
    )
    
    # Simple refresh button instead of auto-refresh to avoid WebSocket issues
    if st.sidebar.button("🔄 Refresh Data"):
        st.rerun()
    
    st.sidebar.info("💡 Use the Refresh Data button to update metrics")
    
    # Get aggregate metrics
    aggregate_metrics = collector.get_aggregate_metrics(time_range)
    
    # Main dashboard layout - Aggregate Metrics Row
    st.header("📊 Aggregate Fraud Detection Metrics")
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Total Flagged", f"{aggregate_metrics['total_flagged']:,}")
    
    with col2:
        st.metric("Unique Users", f"{aggregate_metrics['unique_users']:,}")
    
    with col3:
        st.metric("Total Amount", f"${aggregate_metrics['total_amount']:,.2f}")
    
    with col4:
        if aggregate_metrics['last_updated'] > 0:
            last_updated = datetime.fromtimestamp(aggregate_metrics['last_updated'] / 1000)
            st.metric("Last Updated", last_updated.strftime("%m/%d %H:%M"))
        else:
            st.metric("Last Updated", "No data")
    
    st.divider()
    
    # Partition Analytics Section
    st.header("⚖️ Kafka Partition Analytics")
    partition_df = collector.get_partition_analytics(time_range)
    partition_load = collector.get_partition_load_distribution(time_range)
    
    if not partition_df.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("📊 Partition Distribution")
            fig = px.bar(
                partition_df,
                x='partition_id',
                y='total_alerts',
                color='avg_fraud_score',
                title="Fraud Alerts per Partition",
                labels={'partition_id': 'Partition ID', 'total_alerts': 'Total Alerts'}
            )
            fig.update_xaxes(tickmode='linear', dtick=1)
            st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            st.subheader("🎯 Load Balance Analysis")
            if partition_load and '_summary' in partition_load:
                summary = partition_load['_summary']
                col2a, col2b = st.columns(2)
                with col2a:
                    st.metric("Avg Load", f"{summary['avg_load']:.1f}")
                    st.metric("Load Variance", f"{summary['load_variance']:.1f}")
                with col2b:
                    st.metric("Balance Ratio", f"{summary['load_balance_ratio']:.2f}")
                    st.metric("Total Partitions", f"{summary['total_partitions']}")
            
            # Partition load pie chart
            if len(partition_df) > 0:
                fig_pie = px.pie(
                    partition_df,
                    values='total_alerts',
                    names='partition_id',
                    title="Alert Distribution Across Partitions"
                )
                st.plotly_chart(fig_pie, use_container_width=True)
        
        # Detailed partition metrics table
        st.subheader("📈 Detailed Partition Metrics")
        display_df = partition_df.copy()
        display_df['fraud_rate'] = display_df['fraud_rate'].round(2)
        display_df['avg_fraud_score'] = display_df['avg_fraud_score'].round(3)
        display_df['avg_amount'] = display_df['avg_amount'].round(2)
        display_df['severity_score'] = display_df['severity_score'].round(2)
        
        st.dataframe(
            display_df[[
                'partition_id', 'total_alerts', 'unique_users', 'fraud_rate',
                'avg_fraud_score', 'total_amount', 'avg_amount', 'severity_score'
            ]],
            use_container_width=True,
            column_config={
                'partition_id': 'Partition',
                'total_alerts': 'Total Alerts',
                'unique_users': 'Unique Users',
                'fraud_rate': 'Distribution %',
                'avg_fraud_score': 'Avg Score',
                'total_amount': 'Total Amount ($)',
                'avg_amount': 'Avg Amount ($)',
                'severity_score': 'Severity Score'
            }
        )
        
        # Partition health indicators
        st.subheader("🚦 Partition Health Indicators")
        health_cols = st.columns(len(partition_df))
        
        for idx, (_, row) in enumerate(partition_df.iterrows()):
            with health_cols[idx]:
                partition_id = row['partition_id']
                load_pct = row['fraud_rate']
                
                # Determine health status
                if load_pct > 25:  # More than 25% of total load
                    status = "🔴 High Load"
                    color = "red"
                elif load_pct > 15:  # 15-25% load
                    status = "🟡 Medium Load"
                    color = "orange"
                else:
                    status = "🟢 Healthy"
                    color = "green"
                
                st.metric(
                    f"Partition {partition_id}",
                    f"{load_pct:.1f}%",
                    delta=status,
                    help=f"Fraud score: {row['avg_fraud_score']:.3f}, Users: {row['unique_users']}"
                )
    else:
        st.info("No partition data available in the selected time range.")
    
    st.divider()
    
    # Recent Alerts with Offset Information
    st.header("📨 Recent Fraud Alerts (with Kafka Offset Tracking)")
    recent_alerts = collector.get_recent_alerts_with_offset(limit=15)
    
    if not recent_alerts.empty:
        st.dataframe(
            recent_alerts[[
                'alert_time', 'user_id', 'amount', 'fraud_score', 'severity',
                'partition_id', 'offset_id', 'triggered_rules'
            ]],
            use_container_width=True,
            column_config={
                'alert_time': 'Alert Time',
                'user_id': 'User ID',
                'amount': st.column_config.NumberColumn('Amount ($)', format="$%.2f"),
                'fraud_score': st.column_config.NumberColumn('Score', format="%.3f"),
                'severity': 'Severity',
                'partition_id': 'Partition',
                'offset_id': 'Kafka Offset',
                'triggered_rules': 'Triggered Rules'
            }
        )
        
        # Offset Analytics
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("📍 Offset Distribution by Partition")
            offset_by_partition = recent_alerts.groupby('partition_id')['offset_id'].agg(['count', 'min', 'max']).reset_index()
            offset_by_partition.columns = ['Partition', 'Alert Count', 'Min Offset', 'Max Offset']
            st.dataframe(offset_by_partition, use_container_width=True)
        
        with col2:
            st.subheader("📊 Latest Offsets by Partition")
            latest_offsets = recent_alerts.groupby('partition_id')['offset_id'].max().reset_index()
            latest_offsets.columns = ['Partition', 'Latest Offset']
            
            fig = px.bar(
                latest_offsets, 
                x='Partition', 
                y='Latest Offset',
                title="Latest Kafka Offsets by Partition",
                color='Latest Offset',
                color_continuous_scale='viridis'
            )
            fig.update_layout(height=300)
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No recent alerts with offset information available.")
        st.markdown("💡 **Note**: Offset tracking requires alerts generated with the updated fraud processor.")
    
    st.divider()
    
    # Velocity-based metrics (Stateful)
    st.header("🚀 Velocity-Based Fraud Detection (Stateful)")
    velocity_df = collector.get_velocity_metrics(time_range)
    
    if not velocity_df.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("High-Velocity Users")
            st.dataframe(
                velocity_df[['user_id', 'alert_count', 'total_amount', 'avg_fraud_score', 'velocity_score']],
                width="stretch"
            )
        
        with col2:
            st.subheader("Velocity vs Amount")
            fig = px.scatter(
                velocity_df,
                x='velocity_score',
                y='total_amount',
                size='alert_count',
                color='avg_fraud_score',
                hover_data=['user_id'],
                title="Velocity Score vs Total Amount"
            )
            st.plotly_chart(fig, width="stretch")
    else:
        st.info("No velocity-based fraud patterns detected in the selected time range.")
    
    st.divider()
    
    # Geographic aggregations
    st.header("🌍 Geographic Risk Aggregations")
    geo_df = collector.get_geographic_aggregations(time_range)
    
    if not geo_df.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("Fraud Alerts by Country")
            fig = px.bar(
                geo_df.head(10),
                x='country',
                y='alert_count',
                color='avg_fraud_score',
                title="Alert Count by Country"
            )
            st.plotly_chart(fig, width="stretch")
        
        with col2:
            st.subheader("Geographic Risk Summary")
            st.dataframe(
                geo_df[['country', 'alert_count', 'total_amount', 'avg_fraud_score']],
                width="stretch"
            )
    else:
        st.info("No geographic fraud patterns detected in the selected time range.")
    
    st.divider()
    
    # Merchant risk aggregations
    st.header("🏪 Merchant Risk Analysis")
    merchant_df = collector.get_merchant_risk_aggregations(time_range)
    
    if not merchant_df.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("High-Risk Merchant Categories")
            category_summary = merchant_df.groupby('merchant_category').agg({
                'alert_count': 'sum',
                'avg_fraud_score': 'mean'
            }).round(3).reset_index()
            
            fig = px.treemap(
                category_summary,
                path=['merchant_category'],
                values='alert_count',
                color='avg_fraud_score',
                title="Merchant Category Risk Distribution"
            )
            st.plotly_chart(fig, width="stretch")
        
        with col2:
            st.subheader("Top Risk Merchants")
            st.dataframe(
                merchant_df.head(15)[['merchant_name', 'merchant_category', 'alert_count', 'avg_fraud_score']],
                width="stretch"
            )
    else:
        st.info("No merchant risk patterns detected in the selected time range.")
    
    st.divider()
    
    # Time series aggregations
    st.header("⏱️ Temporal Fraud Patterns")
    time_df = collector.get_time_series_aggregations(time_range)
    
    if not time_df.empty:
        # Create subplot with multiple metrics
        fig = make_subplots(
            rows=2, cols=2,
            subplot_titles=('Alert Count Over Time', 'Average Fraud Score', 'Total Amount', 'Max Fraud Score'),
            specs=[[{"secondary_y": False}, {"secondary_y": False}],
                   [{"secondary_y": False}, {"secondary_y": False}]]
        )
        
        # Alert count
        fig.add_trace(
            go.Scatter(x=time_df['hour'], y=time_df['alert_count'], name='Alert Count'),
            row=1, col=1
        )
        
        # Average fraud score
        fig.add_trace(
            go.Scatter(x=time_df['hour'], y=time_df['avg_fraud_score'], name='Avg Fraud Score', line=dict(color='red')),
            row=1, col=2
        )
        
        # Total amount
        fig.add_trace(
            go.Bar(x=time_df['hour'], y=time_df['total_amount'], name='Total Amount'),
            row=2, col=1
        )
        
        # Max fraud score
        fig.add_trace(
            go.Scatter(x=time_df['hour'], y=time_df['max_fraud_score'], name='Max Fraud Score', line=dict(color='orange')),
            row=2, col=2
        )
        
        fig.update_layout(height=600, showlegend=False, title_text="Temporal Fraud Analytics")
        st.plotly_chart(fig, width="stretch")
    else:
        st.info("No temporal fraud patterns detected in the selected time range.")
    
    st.divider()
    
    # Spending pattern deviations (Stateful)
    st.header("📊 Spending Pattern Deviations (Stateful)")
    pattern_df = collector.get_spending_pattern_deviations(time_range)
    
    if not pattern_df.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("Pattern Risk Distribution")
            fig = px.histogram(
                pattern_df,
                x='pattern_risk',
                nbins=20,
                title="Distribution of Pattern Risk Scores"
            )
            st.plotly_chart(fig, width='stretch')
        
        with col2:
            st.subheader("High-Risk Pattern Users")
            st.dataframe(
                pattern_df.head(10)[['user_id', 'transaction_count', 'max_deviation', 'avg_fraud_score', 'pattern_risk']],
                width="stretch"
            )
    else:
        st.info("No spending pattern deviations detected in the selected time range.")
    
    st.divider()
    
    # Partition Analytics Section
    st.header("⚖️ Kafka Partition Analytics")
    partition_df = collector.get_partition_analytics(time_range)
    partition_load = collector.get_partition_load_distribution(time_range)
    
    if not partition_df.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            st.subheader("Partition Distribution")
            fig = px.bar(
                partition_df,
                x='partition_id',
                y='total_alerts',
                color='avg_fraud_score',
                title="Fraud Alerts by Kafka Partition",
                labels={'partition_id': 'Partition ID', 'total_alerts': 'Total Alerts'}
            )
            st.plotly_chart(fig, width="stretch")
        
        with col2:
            st.subheader("Partition Load Balance")
            if partition_load and '_summary' in partition_load:
                summary = partition_load['_summary']
                col2a, col2b = st.columns(2)
                
                with col2a:
                    st.metric("Load Balance Ratio", f"{summary['load_balance_ratio']:.3f}")
                    st.metric("Max Load", f"{summary['max_load']}")
                
                with col2b:
                    st.metric("Min Load", f"{summary['min_load']}")
                    st.metric("Avg Load", f"{summary['avg_load']:.1f}")
        
        # Partition details table
        st.subheader("Detailed Partition Metrics")
        partition_display = partition_df.copy()
        partition_display['fraud_rate'] = partition_display['fraud_rate'].round(1)
        partition_display['avg_fraud_score'] = partition_display['avg_fraud_score'].round(3)
        partition_display['avg_amount'] = partition_display['avg_amount'].round(2)
        
        st.dataframe(
            partition_display[[
                'partition_id', 'total_alerts', 'unique_users', 'fraud_rate',
                'avg_fraud_score', 'avg_amount', 'critical_alerts', 'high_alerts'
            ]],
            width="stretch"
        )
        
        # Partition health indicators
        st.subheader("Partition Health Status")
        health_cols = st.columns(len(partition_df))
        
        for idx, (_, row) in enumerate(partition_df.iterrows()):
            with health_cols[idx]:
                partition_id = int(row['partition_id'])
                total_alerts = int(row['total_alerts'])
                fraud_rate = row['fraud_rate']
                
                # Determine health status
                if fraud_rate > 50:
                    health_emoji = "🔴"
                    health_status = "High Load"
                elif fraud_rate > 25:
                    health_emoji = "🟡"
                    health_status = "Medium Load"
                else:
                    health_emoji = "🟢"
                    health_status = "Healthy"
                
                st.metric(
                    f"{health_emoji} Partition {partition_id}",
                    f"{total_alerts} alerts",
                    f"{fraud_rate:.1f}% of total"
                )
                st.caption(health_status)
    
    else:
        st.info("No partition data available. Generate transactions with the partitioned producer to see analytics.")
        st.code("./generate_transactions.sh --count 100 --partitions 3", language="bash")
    
    # Footer
    st.divider()
    st.markdown("**Dashboard Status**: ✅ Real-time fraud detection analytics with partition tracking")
    st.markdown(f"**Data Source**: SQLite Database (`fraud_alerts.db`)")
    st.markdown("**Partition System**: ✅ 3-partition Kafka scaling enabled")


if __name__ == "__main__":
    main()