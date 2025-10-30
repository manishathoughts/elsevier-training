"""
Database viewer utility for viewing SQLite table contents.
"""

import argparse
import logging
import sys
import os
from datetime import datetime
from typing import List, Optional
from tabulate import tabulate

# Add parent directory to path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from src.models.db_operations import get_database_manager
from src.models.database import EnrichedEventDB, AlertDB, DLQMessageDB, CanonicalRecordDB

logger = logging.getLogger(__name__)


class DatabaseViewer:
    """Utility class for viewing and querying SQLite database."""
    
    def __init__(self):
        """Initialize database viewer."""
        self.db_manager = get_database_manager()
        logger.info(f"Connected to database: {self.db_manager.db_path}")
    
    def show_table_stats(self):
        """Show statistics for all tables."""
        print("\n" + "="*80)
        print("DATABASE STATISTICS")
        print("="*80 + "\n")
        
        with self.db_manager.get_session() as session:
            # Enriched Events
            enriched_count = session.query(EnrichedEventDB).count()
            print(f"📊 Enriched Events: {enriched_count}")
            
            if enriched_count > 0:
                success_count = session.query(EnrichedEventDB).filter_by(success=True).count()
                failed_count = session.query(EnrichedEventDB).filter_by(success=False).count()
                high_risk = session.query(EnrichedEventDB).filter(
                    EnrichedEventDB.risk_level.in_(['high', 'critical'])
                ).count()
                
                print(f"   ├─ Successful: {success_count}")
                print(f"   ├─ Failed: {failed_count}")
                print(f"   └─ High/Critical Risk: {high_risk}")
            
            print()
            
            # Alerts
            alerts_count = session.query(AlertDB).count()
            print(f"🚨 Alerts: {alerts_count}")
            
            if alerts_count > 0:
                active_alerts = session.query(AlertDB).filter_by(status='active').count()
                critical_alerts = session.query(AlertDB).filter_by(severity='critical').count()
                
                print(f"   ├─ Active: {active_alerts}")
                print(f"   └─ Critical: {critical_alerts}")
            
            print()
            
            # DLQ Messages
            dlq_count = session.query(DLQMessageDB).count()
            print(f"💀 DLQ Messages: {dlq_count}")
            
            print()
            
            # Canonical Records
            canonical_count = session.query(CanonicalRecordDB).count()
            print(f"📁 Canonical Records: {canonical_count}")
            
            if canonical_count > 0:
                active_records = session.query(CanonicalRecordDB).filter_by(status='active').count()
                print(f"   └─ Active: {active_records}")
        
        print("\n" + "="*80 + "\n")
    
    def view_enriched_events(self, limit: int = 10, filter_risk: Optional[str] = None):
        """View enriched events."""
        print("\n" + "="*80)
        print("ENRICHED EVENTS")
        print("="*80 + "\n")
        
        with self.db_manager.get_session() as session:
            query = session.query(EnrichedEventDB)
            
            if filter_risk:
                query = query.filter_by(risk_level=filter_risk)
            
            events = query.order_by(EnrichedEventDB.event_timestamp.desc()).limit(limit).all()
            
            if not events:
                print("No enriched events found.")
                return
            
            # Prepare data for table
            headers = ["Event ID", "Type", "Status", "Risk", "Score", "Amount", "Success", "Timestamp"]
            rows = []
            
            for event in events:
                rows.append([
                    event.event_id[:12] + "...",
                    event.event_type[:15],
                    event.event_status,
                    event.risk_level.upper(),
                    f"{event.risk_score:.2f}",
                    f"{event.currency or ''} {event.amount:.2f}" if event.amount else "N/A",
                    "✓" if event.success else "✗",
                    event.event_timestamp.strftime("%Y-%m-%d %H:%M")
                ])
            
            print(tabulate(rows, headers=headers, tablefmt="grid"))
            print(f"\nShowing {len(rows)} of {session.query(EnrichedEventDB).count()} total events\n")
    
    def view_alerts(self, limit: int = 10, filter_severity: Optional[str] = None):
        """View alerts."""
        print("\n" + "="*80)
        print("ALERTS")
        print("="*80 + "\n")
        
        with self.db_manager.get_session() as session:
            query = session.query(AlertDB)
            
            if filter_severity:
                query = query.filter_by(severity=filter_severity)
            
            alerts = query.order_by(AlertDB.occurred_at.desc()).limit(limit).all()
            
            if not alerts:
                print("No alerts found.")
                return
            
            # Prepare data for table
            headers = ["Alert ID", "Type", "Severity", "Title", "Status", "Occurred At"]
            rows = []
            
            for alert in alerts:
                rows.append([
                    alert.alert_id[:12] + "...",
                    alert.alert_type[:20],
                    alert.severity.upper(),
                    alert.title[:40] + "..." if len(alert.title) > 40 else alert.title,
                    alert.status,
                    alert.occurred_at.strftime("%Y-%m-%d %H:%M")
                ])
            
            print(tabulate(rows, headers=headers, tablefmt="grid"))
            print(f"\nShowing {len(rows)} of {session.query(AlertDB).count()} total alerts\n")
    
    def view_dlq_messages(self, limit: int = 10):
        """View DLQ messages."""
        print("\n" + "="*80)
        print("DEAD LETTER QUEUE (DLQ) MESSAGES")
        print("="*80 + "\n")
        
        with self.db_manager.get_session() as session:
            dlq_messages = session.query(DLQMessageDB).order_by(
                DLQMessageDB.failure_timestamp.desc()
            ).limit(limit).all()
            
            if not dlq_messages:
                print("No DLQ messages found.")
                return
            
            # Prepare data for table
            headers = ["DLQ ID", "Topic", "Failure Reason", "Processor", "Timestamp"]
            rows = []
            
            for dlq in dlq_messages:
                rows.append([
                    dlq.dlq_id[:12] + "...",
                    dlq.original_topic,
                    dlq.failure_reason[:20],
                    dlq.processor_name,
                    dlq.failure_timestamp.strftime("%Y-%m-%d %H:%M")
                ])
            
            print(tabulate(rows, headers=headers, tablefmt="grid"))
            print(f"\nShowing {len(rows)} of {session.query(DLQMessageDB).count()} total DLQ messages\n")
    
    def view_canonical_records(self, limit: int = 10):
        """View canonical records."""
        print("\n" + "="*80)
        print("CANONICAL RECORDS")
        print("="*80 + "\n")
        
        with self.db_manager.get_session() as session:
            records = session.query(CanonicalRecordDB).order_by(
                CanonicalRecordDB.updated_at.desc()
            ).limit(limit).all()
            
            if not records:
                print("No canonical records found.")
                return
            
            # Prepare data for table
            headers = ["Entity ID", "Type", "Version", "Events", "Risk", "Status", "Last Updated"]
            rows = []
            
            for record in records:
                rows.append([
                    record.entity_id[:15] + "..." if len(record.entity_id) > 15 else record.entity_id,
                    record.entity_type,
                    record.version,
                    record.event_count,
                    record.current_risk_level or "N/A",
                    record.status,
                    record.updated_at.strftime("%Y-%m-%d %H:%M")
                ])
            
            print(tabulate(rows, headers=headers, tablefmt="grid"))
            print(f"\nShowing {len(rows)} of {session.query(CanonicalRecordDB).count()} total records\n")
    
    def view_event_details(self, event_id: str):
        """View detailed information for a specific event."""
        print("\n" + "="*80)
        print(f"EVENT DETAILS: {event_id}")
        print("="*80 + "\n")
        
        with self.db_manager.get_session() as session:
            event = session.query(EnrichedEventDB).filter(
                EnrichedEventDB.event_id.like(f"{event_id}%")
            ).first()
            
            if not event:
                print(f"No event found with ID starting with '{event_id}'")
                return
            
            # Display detailed information
            details = [
                ("Event ID", event.event_id),
                ("Entity ID", event.entity_id),
                ("Event Type", event.event_type),
                ("Event Status", event.event_status),
                ("Service Source", event.service_source),
                ("Success", "Yes" if event.success else "No"),
                ("", ""),
                ("Risk Level", event.risk_level.upper()),
                ("Risk Score", f"{event.risk_score:.3f}"),
                ("Risk Factors", ", ".join(event.risk_factors) if event.risk_factors else "None"),
                ("", ""),
                ("User ID", event.user_id or "N/A"),
                ("Session ID", event.session_id or "N/A"),
                ("Transaction ID", event.transaction_id or "N/A"),
                ("", ""),
                ("Amount", f"{event.currency} {event.amount}" if event.amount else "N/A"),
                ("IP Address", event.ip_address or "N/A"),
                ("", ""),
                ("Is Anomaly", "Yes" if event.is_anomaly else "No"),
                ("Is Suspicious", "Yes" if event.is_suspicious else "No"),
                ("Fraud Indicators", str(event.fraud_indicators) if event.fraud_indicators else "None"),
                ("", ""),
                ("Event Timestamp", event.event_timestamp.strftime("%Y-%m-%d %H:%M:%S")),
                ("Enrichment Timestamp", event.enrichment_timestamp.strftime("%Y-%m-%d %H:%M:%S")),
            ]
            
            print(tabulate(details, tablefmt="plain"))
            print("\n" + "="*80 + "\n")
    
    def export_to_csv(self, table_name: str, output_file: str):
        """Export table data to CSV file."""
        import csv
        
        print(f"\nExporting {table_name} to {output_file}...")
        
        with self.db_manager.get_session() as session:
            if table_name == 'enriched_events':
                records = session.query(EnrichedEventDB).all()
                fieldnames = ['event_id', 'entity_id', 'event_type', 'event_status', 
                             'risk_level', 'risk_score', 'success', 'event_timestamp']
            elif table_name == 'alerts':
                records = session.query(AlertDB).all()
                fieldnames = ['alert_id', 'alert_type', 'severity', 'title', 
                             'status', 'occurred_at']
            elif table_name == 'dlq':
                records = session.query(DLQMessageDB).all()
                fieldnames = ['dlq_id', 'original_topic', 'failure_reason', 
                             'processor_name', 'failure_timestamp']
            elif table_name == 'canonical':
                records = session.query(CanonicalRecordDB).all()
                fieldnames = ['entity_id', 'entity_type', 'version', 'event_count', 
                             'status', 'updated_at']
            else:
                print(f"Unknown table: {table_name}")
                return
            
            with open(output_file, 'w', newline='') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
                writer.writeheader()
                
                for record in records:
                    row = {field: getattr(record, field, None) for field in fieldnames}
                    writer.writerow(row)
            
            print(f"✓ Exported {len(records)} records to {output_file}\n")


def main():
    """Main function for database viewer CLI."""
    parser = argparse.ArgumentParser(description='SQLite Database Viewer')
    parser.add_argument('--stats', action='store_true', 
                       help='Show database statistics')
    parser.add_argument('--events', type=int, nargs='?', const=10, 
                       help='View enriched events (default: 10)')
    parser.add_argument('--alerts', type=int, nargs='?', const=10, 
                       help='View alerts (default: 10)')
    parser.add_argument('--dlq', type=int, nargs='?', const=10, 
                       help='View DLQ messages (default: 10)')
    parser.add_argument('--canonical', type=int, nargs='?', const=10, 
                       help='View canonical records (default: 10)')
    parser.add_argument('--event-id', type=str, 
                       help='View details for specific event ID')
    parser.add_argument('--risk-filter', choices=['low', 'medium', 'high', 'critical'], 
                       help='Filter events by risk level')
    parser.add_argument('--severity-filter', choices=['info', 'low', 'medium', 'high', 'critical'], 
                       help='Filter alerts by severity')
    parser.add_argument('--export', type=str, 
                       help='Export table to CSV (enriched_events, alerts, dlq, canonical)')
    parser.add_argument('--output', type=str, default='export.csv', 
                       help='Output file for export')
    parser.add_argument('--all', action='store_true', 
                       help='View all tables')
    
    args = parser.parse_args()
    
    # Configure logging
    logging.basicConfig(level=logging.WARNING)
    
    try:
        viewer = DatabaseViewer()
        
        # If no arguments, show stats
        if len(sys.argv) == 1:
            viewer.show_table_stats()
            print("Use --help to see all available options\n")
            return
        
        # Show stats
        if args.stats or args.all:
            viewer.show_table_stats()
        
        # View event details
        if args.event_id:
            viewer.view_event_details(args.event_id)
        
        # View enriched events
        if args.events is not None or args.all:
            limit = args.events if args.events is not None else 10
            viewer.view_enriched_events(limit, args.risk_filter)
        
        # View alerts
        if args.alerts is not None or args.all:
            limit = args.alerts if args.alerts is not None else 10
            viewer.view_alerts(limit, args.severity_filter)
        
        # View DLQ
        if args.dlq is not None or args.all:
            limit = args.dlq if args.dlq is not None else 10
            viewer.view_dlq_messages(limit)
        
        # View canonical records
        if args.canonical is not None or args.all:
            limit = args.canonical if args.canonical is not None else 10
            viewer.view_canonical_records(limit)
        
        # Export
        if args.export:
            viewer.export_to_csv(args.export, args.output)
        
    except Exception as e:
        logger.error(f"Error: {e}")
        print(f"\n❌ Error: {e}\n")
        sys.exit(1)


if __name__ == '__main__':
    main()
