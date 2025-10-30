"""
Sample CSV data generator for testing the FinServe pipeline.
"""

import csv
import random
import time
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional
from faker import Faker
import uuid
from pathlib import Path

from ..config import CSV_CONFIG

fake = Faker()


class DataGenerator:
    """Generates realistic sample data for testing the pipeline."""
    
    def __init__(self, seed: int = 42):
        """Initialize the data generator with a seed for reproducible data."""
        random.seed(seed)
        fake.seed_instance(seed)
        
        # Realistic data pools
        self.user_ids = [f"user_{i:06d}" for i in range(1, 1001)]  # 1000 users
        self.session_ids = [str(uuid.uuid4()) for _ in range(500)]  # 500 sessions
        self.merchant_ids = [f"merchant_{i:03d}" for i in range(1, 51)]  # 50 merchants
        
        # Weighted choices for realistic distributions
        self.auth_actions = ['login', 'logout', 'password_reset', 'register', 'verify_email']
        self.auth_action_weights = [50, 30, 5, 10, 5]  # Login most common
        
        self.payment_methods = ['credit_card', 'debit_card', 'paypal', 'bank_transfer', 'wallet']
        self.payment_method_weights = [40, 30, 15, 10, 5]
        
        self.payment_statuses = ['completed', 'failed', 'pending', 'cancelled', 'refunded']
        self.payment_status_weights = [70, 15, 8, 4, 3]  # Most successful
        
        self.ux_actions = ['page_view', 'click', 'scroll', 'form_submit', 'search', 'download', 'error']
        self.ux_action_weights = [30, 25, 20, 10, 8, 5, 2]
        
        self.currencies = ['USD', 'EUR', 'GBP', 'INR', 'CAD']
        self.currency_weights = [40, 25, 15, 15, 5]
        
        self.browsers = ['Chrome', 'Firefox', 'Safari', 'Edge', 'Opera']
        self.device_types = ['desktop', 'mobile', 'tablet']
        
    def generate_auth_logs(self, num_records: int = 100) -> List[Dict[str, Any]]:
        """Generate authentication log entries."""
        logs = []
        base_time = datetime.utcnow() - timedelta(hours=24)
        
        for i in range(num_records):
            # Generate timestamp with some randomness
            timestamp = base_time + timedelta(
                seconds=random.randint(0, 86400),  # Within last 24 hours
                microseconds=random.randint(0, 999999)
            )
            
            user_id = random.choice(self.user_ids)
            action = random.choices(self.auth_actions, weights=self.auth_action_weights)[0]
            
            # Generate realistic status based on action
            if action == 'login':
                status = 'success' if random.random() > 0.05 else 'failure'  # 95% success rate
            elif action == 'logout':
                status = 'success'  # Logouts rarely fail
            else:
                status = 'success' if random.random() > 0.02 else 'failure'  # 98% success rate
            
            ip_address = fake.ipv4()
            user_agent = fake.user_agent()
            session_id = random.choice(self.session_ids) if random.random() > 0.1 else None
            
            failure_reason = None
            if status == 'failure':
                failure_reasons = [
                    'invalid_password', 'account_locked', 'user_not_found', 
                    'expired_token', 'invalid_credentials'
                ]
                failure_reason = random.choice(failure_reasons)
            
            log_entry = {
                'timestamp': timestamp.isoformat(),
                'user_id': user_id,
                'action': action,
                'status': status,
                'ip_address': ip_address,
                'user_agent': user_agent,
                'session_id': session_id,
                'failure_reason': failure_reason
            }
            
            logs.append(log_entry)
        
        # Sort by timestamp
        logs.sort(key=lambda x: x['timestamp'])
        return logs
    
    def generate_payment_logs(self, num_records: int = 100) -> List[Dict[str, Any]]:
        """Generate payment log entries."""
        logs = []
        base_time = datetime.utcnow() - timedelta(hours=24)
        
        for i in range(num_records):
            # Generate timestamp
            timestamp = base_time + timedelta(
                seconds=random.randint(0, 86400),
                microseconds=random.randint(0, 999999)
            )
            
            transaction_id = f"txn_{uuid.uuid4().hex[:12]}"
            user_id = random.choice(self.user_ids)
            
            # Generate realistic amounts with different distributions
            if random.random() < 0.7:  # 70% small amounts
                amount = round(random.uniform(5.0, 100.0), 2)
            elif random.random() < 0.9:  # 20% medium amounts
                amount = round(random.uniform(100.0, 1000.0), 2)
            else:  # 10% large amounts
                amount = round(random.uniform(1000.0, 10000.0), 2)
            
            currency = random.choices(self.currencies, weights=self.currency_weights)[0]
            payment_method = random.choices(self.payment_methods, weights=self.payment_method_weights)[0]
            merchant_id = random.choice(self.merchant_ids)
            status = random.choices(self.payment_statuses, weights=self.payment_status_weights)[0]
            
            # Generate processing time (realistic for different statuses)
            if status == 'completed':
                processing_time_ms = random.randint(500, 3000)  # 0.5-3 seconds
            elif status == 'failed':
                processing_time_ms = random.randint(100, 1500)  # Faster failures
            else:
                processing_time_ms = random.randint(200, 5000)  # Variable for others
            
            gateway_response = None
            error_code = None
            
            if status == 'failed':
                error_codes = ['DECLINED', 'INSUFFICIENT_FUNDS', 'EXPIRED_CARD', 'FRAUD_DETECTED', 'TIMEOUT']
                error_code = random.choice(error_codes)
                gateway_response = f"Transaction declined: {error_code}"
            elif status == 'completed':
                gateway_response = "Transaction approved"
            
            log_entry = {
                'timestamp': timestamp.isoformat(),
                'transaction_id': transaction_id,
                'user_id': user_id,
                'amount': amount,
                'currency': currency,
                'payment_method': payment_method,
                'merchant_id': merchant_id,
                'status': status,
                'gateway_response': gateway_response,
                'error_code': error_code,
                'processing_time_ms': processing_time_ms
            }
            
            logs.append(log_entry)
        
        logs.sort(key=lambda x: x['timestamp'])
        return logs
    
    def generate_ux_logs(self, num_records: int = 100) -> List[Dict[str, Any]]:
        """Generate UX log entries."""
        logs = []
        base_time = datetime.utcnow() - timedelta(hours=24)
        
        # Popular pages for realistic distribution
        pages = [
            '/home', '/login', '/dashboard', '/profile', '/settings',
            '/products', '/checkout', '/payment', '/help', '/contact',
            '/api/data', '/search', '/category/electronics', '/category/books'
        ]
        page_weights = [20, 15, 12, 8, 5, 10, 8, 6, 4, 3, 2, 3, 2, 2]
        
        for i in range(num_records):
            timestamp = base_time + timedelta(
                seconds=random.randint(0, 86400),
                microseconds=random.randint(0, 999999)
            )
            
            session_id = random.choice(self.session_ids)
            user_id = random.choice(self.user_ids) if random.random() > 0.1 else None  # 10% anonymous
            
            page_url = f"https://finserve.com{random.choices(pages, weights=page_weights)[0]}"
            action = random.choices(self.ux_actions, weights=self.ux_action_weights)[0]
            
            element_id = None
            if action in ['click', 'form_submit']:
                element_ids = ['btn-login', 'btn-submit', 'link-home', 'input-search', 'btn-checkout']
                element_id = random.choice(element_ids)
            
            # Generate realistic load times
            if action == 'page_view':
                # Most pages load quickly, some are slow
                if random.random() < 0.05:  # 5% slow pages
                    load_time_ms = random.randint(5000, 15000)
                else:
                    load_time_ms = random.randint(200, 2000)
            else:
                load_time_ms = random.randint(50, 500)  # Interactions are faster
            
            error_message = None
            if action == 'error' or (action == 'page_view' and random.random() < 0.02):  # 2% error rate
                errors = [
                    'Page not found', 'Server timeout', 'Network error',
                    'Javascript error', 'Form validation failed'
                ]
                error_message = random.choice(errors)
                load_time_ms = None  # No load time for errors
            
            browser = random.choice(self.browsers)
            device_type = random.choice(self.device_types)
            
            log_entry = {
                'timestamp': timestamp.isoformat(),
                'session_id': session_id,
                'user_id': user_id,
                'page_url': page_url,
                'action': action,
                'element_id': element_id,
                'load_time_ms': load_time_ms,
                'error_message': error_message,
                'browser': browser,
                'device_type': device_type
            }
            
            logs.append(log_entry)
        
        logs.sort(key=lambda x: x['timestamp'])
        return logs
    
    def write_csv_file(self, file_path: str, data: List[Dict[str, Any]]):
        """Write data to CSV file."""
        if not data:
            return
        
        # Ensure directory exists
        Path(file_path).parent.mkdir(parents=True, exist_ok=True)
        
        # Get fieldnames from first record
        fieldnames = list(data[0].keys())
        
        with open(file_path, 'w', newline='', encoding='utf-8') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)
        
        print(f"Wrote {len(data)} records to {file_path}")
    
    def generate_all_sample_data(self, 
                               auth_records: int = 100,
                               payment_records: int = 100,
                               ux_records: int = 200):
        """Generate all sample CSV files."""
        print("Generating sample data...")
        
        # Generate auth logs
        auth_data = self.generate_auth_logs(auth_records)
        auth_path = CSV_CONFIG['auth']['file_path']
        self.write_csv_file(auth_path, auth_data)
        
        # Generate payment logs
        payment_data = self.generate_payment_logs(payment_records)
        payment_path = CSV_CONFIG['payment']['file_path']
        self.write_csv_file(payment_path, payment_data)
        
        # Generate UX logs
        ux_data = self.generate_ux_logs(ux_records)
        ux_path = CSV_CONFIG['ux']['file_path']
        self.write_csv_file(ux_path, ux_data)
        
        print(f"Sample data generation complete!")
        print(f"Auth: {len(auth_data)} records -> {auth_path}")
        print(f"Payment: {len(payment_data)} records -> {payment_path}")
        print(f"UX: {len(ux_data)} records -> {ux_path}")
    
    def generate_streaming_data(self, 
                              service_type: str,
                              records_per_batch: int = 10,
                              batch_interval_seconds: int = 5,
                              total_batches: Optional[int] = None):
        """
        Generate streaming data by appending to CSV files continuously.
        
        Args:
            service_type: 'auth', 'payment', or 'ux'
            records_per_batch: Number of records to add per batch
            batch_interval_seconds: Time between batches
            total_batches: Total number of batches (None for infinite)
        """
        if service_type not in CSV_CONFIG:
            raise ValueError(f"Unknown service type: {service_type}")
        
        file_path = CSV_CONFIG[service_type]['file_path']
        batch_count = 0
        
        print(f"Starting streaming data generation for {service_type}")
        print(f"Appending {records_per_batch} records every {batch_interval_seconds} seconds")
        
        try:
            while total_batches is None or batch_count < total_batches:
                # Generate batch of records
                if service_type == 'auth':
                    batch_data = self.generate_auth_logs(records_per_batch)
                elif service_type == 'payment':
                    batch_data = self.generate_payment_logs(records_per_batch)
                elif service_type == 'ux':
                    batch_data = self.generate_ux_logs(records_per_batch)
                else:
                    break
                
                # Append to file
                self._append_to_csv(file_path, batch_data)
                
                batch_count += 1
                print(f"Batch {batch_count}: Added {len(batch_data)} records to {service_type}")
                
                if total_batches is None or batch_count < total_batches:
                    time.sleep(batch_interval_seconds)
        
        except KeyboardInterrupt:
            print(f"\nStopped streaming data generation for {service_type}")
    
    def _append_to_csv(self, file_path: str, data: List[Dict[str, Any]]):
        """Append data to existing CSV file."""
        if not data:
            return
        
        # Check if file exists
        file_exists = Path(file_path).exists()
        
        # Ensure directory exists
        Path(file_path).parent.mkdir(parents=True, exist_ok=True)
        
        fieldnames = list(data[0].keys())
        
        with open(file_path, 'a', newline='', encoding='utf-8') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            
            # Write header if file is new
            if not file_exists:
                writer.writeheader()
            
            writer.writerows(data)


def main():
    """Main entry point for data generation."""
    import argparse
    
    parser = argparse.ArgumentParser(description="Generate sample CSV data for FinServe pipeline")
    parser.add_argument('--mode', choices=['generate', 'stream'], default='generate',
                       help='Mode: generate initial data or stream continuous data')
    parser.add_argument('--service', choices=['auth', 'payment', 'ux'], 
                       help='Service type for streaming mode')
    parser.add_argument('--auth-records', type=int, default=100,
                       help='Number of auth records to generate')
    parser.add_argument('--payment-records', type=int, default=100,
                       help='Number of payment records to generate')
    parser.add_argument('--ux-records', type=int, default=200,
                       help='Number of UX records to generate')
    parser.add_argument('--batch-size', type=int, default=10,
                       help='Records per batch in streaming mode')
    parser.add_argument('--batch-interval', type=int, default=5,
                       help='Seconds between batches in streaming mode')
    parser.add_argument('--total-batches', type=int, 
                       help='Total batches to generate (default: infinite)')
    
    args = parser.parse_args()
    
    generator = DataGenerator()
    
    if args.mode == 'generate':
        generator.generate_all_sample_data(
            auth_records=args.auth_records,
            payment_records=args.payment_records,
            ux_records=args.ux_records
        )
    
    elif args.mode == 'stream':
        if not args.service:
            print("Error: --service required for streaming mode")
            return
        
        generator.generate_streaming_data(
            service_type=args.service,
            records_per_batch=args.batch_size,
            batch_interval_seconds=args.batch_interval,
            total_batches=args.total_batches
        )


if __name__ == "__main__":
    main()