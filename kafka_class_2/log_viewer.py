#!/usr/bin/env python3
"""
Order Log Viewer
View and analyze order processing logs
"""

import os
import sys
from order_logger import OrderLogger, generate_report
from datetime import datetime

def main():
    """Main entry point"""
    print("\n" + "="*60)
    print("📊 ORDER LOG VIEWER")
    print("="*60)
    
    logger = OrderLogger()
    
    if len(sys.argv) > 1:
        command = sys.argv[1].lower()
        
        if command == "report":
            print("\n📈 Generating Processing Report...")
            report = generate_report()
            print_report(report)
            
        elif command == "logs":
            order_id = sys.argv[2] if len(sys.argv) > 2 else None
            print(f"\n📋 Reading Order Logs{f' for {order_id[:8]}...' if order_id else '...'}")
            logs = logger.read_order_logs(order_id)
            print_logs(logs)
            
        elif command == "summary":
            print("\n📝 Log Directory Summary...")
            print_directory_summary(logger.base_dir)
            
        else:
            print_help()
    else:
        print_help()

def print_help():
    """Print usage help"""
    print("\n📚 Usage:")
    print("  python log_viewer.py report      # Generate processing report")
    print("  python log_viewer.py logs        # View all logs")
    print("  python log_viewer.py logs ORDER_ID  # View logs for specific order")
    print("  python log_viewer.py summary     # Show log directory summary")
    print("\n💡 Examples:")
    print("  python log_viewer.py report")
    print("  python log_viewer.py logs abcd1234")
    print("  python log_viewer.py summary")

def print_report(report):
    """Print the processing report"""
    print(f"\n🗓️  Generated: {report['generated_at']}")
    print(f"📊 Total Events: {report['total_events']}")
    print(f"📦 Unique Orders: {report['total_unique_orders']}")
    
    print(f"\n📈 Events by Type:")
    for event_type, count in report['events_by_type'].items():
        print(f"  • {event_type}: {count}")
    
    if report['consumer_activity']:
        print(f"\n🏭 Consumer Activity:")
        for consumer, count in report['consumer_activity'].items():
            print(f"  • {consumer}: {count} orders processed")
    
    print(f"\n📋 Orders Processed:")
    for order_id in report['orders_processed']:
        print(f"  • {order_id[:8]}...")
    
    print(f"\n⏰ Recent Activity:")
    for event in report['processing_timeline'][-10:]:  # Last 10 events
        timestamp = event['timestamp'][:19] if event['timestamp'] else 'N/A'
        print(f"  • {timestamp} - {event['event_type']} - {event['order_id']}")

def print_logs(logs):
    """Print order logs"""
    if not logs:
        print("  📭 No logs found")
        return
    
    for log in logs:
        print(f"\n{'='*50}")
        print(f"🕒 {log.get('timestamp', 'N/A')[:19]}")
        print(f"📋 Event: {log.get('event_type', 'unknown')}")
        
        if 'order_id' in log:
            print(f"📦 Order: {log['order_id'][:8]}...")
        
        if log.get('event_type') == 'order_created' and 'order_details' in log:
            order = log['order_details']
            print(f"👤 User: {order.get('user_id', 'N/A')}")
            print(f"🛍️  Product: {order.get('product_id', 'N/A')}")
            print(f"🔢 Quantity: {order.get('quantity', 'N/A')}")
            print(f"💰 Total: ${order.get('total_amount', 'N/A')}")
            
        elif log.get('event_type') == 'order_processed' and 'processing_details' in log:
            details = log['processing_details']
            print(f"🏭 Consumer: {log.get('consumer_type', 'N/A')}")
            print(f"✅ Status: {details.get('status', 'N/A')}")
            if 'next_step' in details:
                print(f"➡️  Next: {details['next_step']}")

def print_directory_summary(log_dir):
    """Print summary of log directory"""
    if not os.path.exists(log_dir):
        print(f"  📭 Log directory does not exist: {log_dir}")
        return
    
    files = [f for f in os.listdir(log_dir) if f.endswith('.json')]
    
    if not files:
        print(f"  📭 No log files found in: {log_dir}")
        return
    
    print(f"📁 Directory: {log_dir}")
    print(f"📄 Total Files: {len(files)}")
    
    # Group by type
    file_types = {}
    for filename in files:
        file_type = filename.split('_')[0] + '_' + filename.split('_')[1]
        file_types[file_type] = file_types.get(file_type, 0) + 1
    
    print(f"\n📊 Files by Type:")
    for file_type, count in file_types.items():
        print(f"  • {file_type}: {count} files")
    
    print(f"\n📋 Recent Files:")
    # Sort by modification time
    files_with_time = [(f, os.path.getmtime(os.path.join(log_dir, f))) for f in files]
    files_with_time.sort(key=lambda x: x[1], reverse=True)
    
    for filename, mtime in files_with_time[:10]:  # Show 10 most recent
        mod_time = datetime.fromtimestamp(mtime).strftime('%Y-%m-%d %H:%M:%S')
        print(f"  • {mod_time} - {filename}")

if __name__ == '__main__':
    main()
