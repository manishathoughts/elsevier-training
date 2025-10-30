#!/usr/bin/env python3
"""
Simple All Consumers Launcher - Starts consumers in separate processes
"""

import subprocess
import sys
import signal
import time
from concurrent.futures import ProcessPoolExecutor
import multiprocessing

class SimpleConsumerLauncher:
    def __init__(self):
        self.processes = []
        self.running = True
        
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        print(f"\n🛑 Received signal {signum}. Shutting down all consumers...")
        self.shutdown()
        
    def setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown"""
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def start_consumer(self, consumer_script, consumer_name):
        """Start a single consumer in a subprocess"""
        try:
            print(f"🚀 Starting {consumer_name}...")
            process = subprocess.Popen([
                sys.executable, consumer_script
            ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            return process
        except Exception as e:
            print(f"❌ Failed to start {consumer_name}: {e}")
            return None
    
    def monitor_process(self, process, name):
        """Monitor a single process and print its output"""
        try:
            while self.running and process.poll() is None:
                line = process.stdout.readline()
                if line:
                    print(f"[{name}] {line.strip()}")
                time.sleep(0.1)
        except Exception as e:
            print(f"❌ Error monitoring {name}: {e}")
    
    def start_all_consumers(self):
        """Start all consumers"""
        consumers = [
            ('ecommerce_order_consumer.py', 'Order'),
            ('ecommerce_inventory_consumer.py', 'Inventory'),
            ('ecommerce_payment_consumer.py', 'Payment'),
            ('ecommerce_fulfillment_consumer.py', 'Fulfillment'),
            ('ecommerce_notification_consumer.py', 'Notification')
        ]
        
        print("🎉 STARTING ALL CONSUMERS")
        print("=" * 60)
        
        # Start all consumers
        for script, name in consumers:
            process = self.start_consumer(script, name)
            if process:
                self.processes.append((process, name))
                time.sleep(1)  # Small delay between starts
        
        if not self.processes:
            print("❌ No consumers started successfully")
            return
            
        print(f"✅ Started {len(self.processes)} consumers successfully!")
        print("🛑 Press Ctrl+C to stop all consumers")
        print("=" * 60)
        
        # Monitor all processes
        try:
            while self.running:
                # Check if any process has died
                for process, name in self.processes:
                    if process.poll() is not None:
                        print(f"⚠️ {name} consumer has stopped")
                
                time.sleep(1)
                
        except KeyboardInterrupt:
            print(f"\n🛑 Shutdown requested...")
            self.shutdown()
    
    def shutdown(self):
        """Shutdown all consumer processes"""
        self.running = False
        print("🔄 Stopping all consumers...")
        
        for process, name in self.processes:
            try:
                if process.poll() is None:  # Process is still running
                    print(f"  Stopping {name}...")
                    process.terminate()
                    # Wait up to 5 seconds for graceful shutdown
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        print(f"  Force killing {name}...")
                        process.kill()
            except Exception as e:
                print(f"  Error stopping {name}: {e}")
        
        print("👋 All consumers stopped")

if __name__ == '__main__':
    launcher = SimpleConsumerLauncher()
    launcher.setup_signal_handlers()
    launcher.start_all_consumers()