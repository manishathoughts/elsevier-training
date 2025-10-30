#!/usr/bin/env python3
"""
JSON Order Logger
Utility to save order information and processing details to JSON files
"""

import json
import os
from datetime import datetime
from typing import Dict, Any, List

class OrderLogger:
    def __init__(self, base_dir="order_logs"):
        """Initialize the order logger"""
        self.base_dir = base_dir
        self.ensure_log_directory()
        
    def ensure_log_directory(self):
        """Create log directory if it doesn't exist"""
        if not os.path.exists(self.base_dir):
            os.makedirs(self.base_dir)
            print(f"📁 Created log directory: {self.base_dir}")
    
    def save_order_created(self, order: Dict[str, Any]):
        """Save order creation details"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"order_created_{order['order_id'][:8]}_{timestamp}.json"
        filepath = os.path.join(self.base_dir, filename)
        
        log_data = {
            "event_type": "order_created",
            "timestamp": datetime.now().isoformat(),
            "order_details": order,
            "kafka_topic": "ecommerce-orders"
        }
        
        self._write_json_file(filepath, log_data)
        return filepath
    
    def save_order_processed(self, order_id: str, consumer_type: str, 
                           processing_details: Dict[str, Any]):
        """Save order processing details by consumer"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"order_processed_{consumer_type}_{order_id[:8]}_{timestamp}.json"
        filepath = os.path.join(self.base_dir, filename)
        
        log_data = {
            "event_type": "order_processed",
            "timestamp": datetime.now().isoformat(),
            "order_id": order_id,
            "consumer_type": consumer_type,
            "processing_details": processing_details
        }
        
        self._write_json_file(filepath, log_data)
        return filepath
    
    def save_complete_order_flow(self, order_id: str, flow_data: List[Dict[str, Any]]):
        """Save complete order processing flow"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"complete_flow_{order_id[:8]}_{timestamp}.json"
        filepath = os.path.join(self.base_dir, filename)
        
        log_data = {
            "event_type": "complete_order_flow",
            "timestamp": datetime.now().isoformat(),
            "order_id": order_id,
            "processing_steps": flow_data,
            "total_steps": len(flow_data)
        }
        
        self._write_json_file(filepath, log_data)
        return filepath
    
    def save_daily_summary(self, date_str: str, summary_data: Dict[str, Any]):
        """Save daily processing summary"""
        filename = f"daily_summary_{date_str}.json"
        filepath = os.path.join(self.base_dir, filename)
        
        log_data = {
            "event_type": "daily_summary",
            "date": date_str,
            "generated_at": datetime.now().isoformat(),
            "summary": summary_data
        }
        
        self._write_json_file(filepath, log_data)
        return filepath
    
    def _write_json_file(self, filepath: str, data: Dict[str, Any]):
        """Write data to JSON file"""
        try:
            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            print(f"💾 Saved: {os.path.basename(filepath)}")
        except Exception as e:
            print(f"❌ Error saving {filepath}: {e}")
    
    def read_order_logs(self, order_id: str = None) -> List[Dict[str, Any]]:
        """Read order logs from files"""
        logs = []
        
        try:
            for filename in os.listdir(self.base_dir):
                if filename.endswith('.json'):
                    if order_id and order_id[:8] not in filename:
                        continue
                    
                    filepath = os.path.join(self.base_dir, filename)
                    with open(filepath, 'r', encoding='utf-8') as f:
                        log_data = json.load(f)
                        logs.append(log_data)
            
            # Sort by timestamp
            logs.sort(key=lambda x: x.get('timestamp', ''))
            
        except Exception as e:
            print(f"❌ Error reading logs: {e}")
        
        return logs
    
    def generate_processing_report(self) -> Dict[str, Any]:
        """Generate a processing report from all logs"""
        logs = self.read_order_logs()
        
        report = {
            "generated_at": datetime.now().isoformat(),
            "total_events": len(logs),
            "events_by_type": {},
            "orders_processed": set(),
            "consumer_activity": {},
            "processing_timeline": []
        }
        
        for log in logs:
            event_type = log.get('event_type', 'unknown')
            report['events_by_type'][event_type] = report['events_by_type'].get(event_type, 0) + 1
            
            if 'order_id' in log:
                report['orders_processed'].add(log['order_id'])
            
            if event_type == 'order_processed':
                consumer_type = log.get('consumer_type', 'unknown')
                report['consumer_activity'][consumer_type] = report['consumer_activity'].get(consumer_type, 0) + 1
            
            report['processing_timeline'].append({
                'timestamp': log.get('timestamp'),
                'event_type': event_type,
                'order_id': log.get('order_id', 'N/A')[:8] if log.get('order_id') else 'N/A'
            })
        
        report['orders_processed'] = list(report['orders_processed'])
        report['total_unique_orders'] = len(report['orders_processed'])
        
        # Save the report
        date_str = datetime.now().strftime("%Y%m%d")
        self.save_daily_summary(date_str, report)
        
        return report

# Global logger instance
order_logger = OrderLogger()

def log_order_created(order: Dict[str, Any]) -> str:
    """Convenience function to log order creation"""
    return order_logger.save_order_created(order)

def log_order_processed(order_id: str, consumer_type: str, 
                       processing_details: Dict[str, Any]) -> str:
    """Convenience function to log order processing"""
    return order_logger.save_order_processed(order_id, consumer_type, processing_details)

def log_complete_flow(order_id: str, flow_data: List[Dict[str, Any]]) -> str:
    """Convenience function to log complete flow"""
    return order_logger.save_complete_order_flow(order_id, flow_data)

def generate_report() -> Dict[str, Any]:
    """Convenience function to generate processing report"""
    return order_logger.generate_processing_report()

if __name__ == '__main__':
    # Test the logger
    print("🧪 Testing Order Logger...")
    
    # Create a test order
    test_order = {
        'order_id': 'test-order-123',
        'user_id': 'user1',
        'product_id': 'laptop',
        'quantity': 1,
        'price': 999.99,
        'timestamp': datetime.now().isoformat()
    }
    
    # Log order creation
    log_order_created(test_order)
    
    # Log processing steps
    log_order_processed('test-order-123', 'inventory', {
        'status': 'in_stock',
        'reserved_quantity': 1,
        'processing_time': '0.5s'
    })
    
    log_order_processed('test-order-123', 'payment', {
        'status': 'approved',
        'transaction_id': 'txn-456',
        'processing_time': '1.2s'
    })
    
    # Generate report
    report = generate_report()
    print(f"\n📊 Generated report with {report['total_events']} events")
    print(f"📦 Processed {report['total_unique_orders']} unique orders")
