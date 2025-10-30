#!/usr/bin/env python3
"""
Automatic Transaction Generator for Fraud Detection System
Sends 10,000 transactions with configurable fraud ratio automatically.
"""

import sys
import os
import time
import argparse
from datetime import datetime

# Add src directory to Python path
sys.path.append(os.path.join(os.path.dirname(__file__), 'src'))

from fraud_producer import FraudProducer


class AutoTransactionGenerator:
    """Automatically generates and sends large batches of transactions."""
    
    def __init__(self, fraud_ratio: float = 0.1, batch_size: int = 100, num_partitions: int = 6):
        """
        Initialize the auto generator.
        
        Args:
            fraud_ratio: Ratio of fraudulent transactions (0.0 to 1.0)
            batch_size: Number of transactions per batch
            num_partitions: Number of Kafka partitions to use
        """
        self.fraud_ratio = fraud_ratio
        self.batch_size = batch_size
        self.num_partitions = num_partitions
        self.producer = FraudProducer(num_partitions=num_partitions)
        
    def generate_transactions(self, total_count: int = 10000):
        """
        Generate and send transactions automatically.
        
        Args:
            total_count: Total number of transactions to generate
        """
        print(f"🚀 Starting automatic transaction generation")
        print(f"📊 Configuration:")
        print(f"   • Total transactions: {total_count:,}")
        print(f"   • Fraud ratio: {self.fraud_ratio:.1%}")
        print(f"   • Batch size: {self.batch_size}")
        print(f"   • Expected fraud transactions: {int(total_count * self.fraud_ratio):,}")
        print(f"   • Expected legitimate transactions: {int(total_count * (1 - self.fraud_ratio)):,}")
        print()
        
        start_time = time.time()
        total_sent = 0
        total_fraud = 0
        total_legitimate = 0
        batch_count = 0
        
        try:
            # Calculate number of batches needed
            batches_needed = (total_count + self.batch_size - 1) // self.batch_size
            
            for batch_num in range(batches_needed):
                batch_count += 1
                
                # Calculate transactions for this batch
                remaining_transactions = total_count - total_sent
                current_batch_size = min(self.batch_size, remaining_transactions)
                
                if current_batch_size <= 0:
                    break
                
                print(f"📦 Processing batch {batch_count}/{batches_needed} ({current_batch_size} transactions)...")
                
                # Generate transactions for this batch
                transactions = self.producer.transaction_generator.generate_batch(
                    count=current_batch_size,
                    fraud_ratio=self.fraud_ratio
                )
                
                # Send transactions
                successful = self.producer.send_batch(transactions, use_avro=True)
                
                # Update statistics
                batch_stats = self.producer.get_statistics()
                batch_fraud = batch_stats['fraud_transactions'] - total_fraud
                batch_legitimate = batch_stats['legitimate_transactions'] - total_legitimate
                
                total_sent += successful
                total_fraud = batch_stats['fraud_transactions']
                total_legitimate = batch_stats['legitimate_transactions']
                
                # Progress update
                progress_percent = (total_sent / total_count) * 100
                elapsed_time = time.time() - start_time
                estimated_total_time = elapsed_time * (total_count / total_sent) if total_sent > 0 else 0
                remaining_time = max(0, estimated_total_time - elapsed_time)
                
                print(f"   ✅ Batch {batch_count} complete: {successful}/{current_batch_size} sent")
                print(f"   📈 Progress: {total_sent:,}/{total_count:,} ({progress_percent:.1f}%)")
                print(f"   🕐 Elapsed: {self._format_time(elapsed_time)}, ETA: {self._format_time(remaining_time)}")
                print(f"   📊 This batch: {batch_fraud} fraud, {batch_legitimate} legitimate")
                
                # Show partition distribution every 5 batches
                if batch_count % 5 == 0:
                    partition_dist = self.producer.get_partition_distribution()
                    print(f"   ⚖️ Partition Distribution:")
                    for partition, stats in partition_dist.items():
                        print(f"      {partition}: {stats['total_messages']} msgs ({stats['fraud_rate']:.1f}% fraud)")
                
                print()
                
                # Small delay to avoid overwhelming the system
                time.sleep(0.1)
                
                if total_sent >= total_count:
                    break
                    
        except KeyboardInterrupt:
            print("\n⚠️  Generation interrupted by user")
        except Exception as e:
            print(f"\n❌ Error during generation: {e}")
        finally:
            # Final statistics
            end_time = time.time()
            total_time = end_time - start_time
            
            print("=" * 60)
            print("📊 FINAL STATISTICS")
            print("=" * 60)
            print(f"✅ Total transactions sent: {total_sent:,}")
            print(f"🔴 Fraud transactions: {total_fraud:,} ({(total_fraud/total_sent*100) if total_sent > 0 else 0:.1f}%)")
            print(f"🟢 Legitimate transactions: {total_legitimate:,} ({(total_legitimate/total_sent*100) if total_sent > 0 else 0:.1f}%)")
            print(f"🕐 Total time: {self._format_time(total_time)}")
            print(f"⚡ Average rate: {total_sent/total_time if total_time > 0 else 0:.1f} transactions/second")
            print(f"📦 Batches processed: {batch_count}")
            print()
            
            # Final partition distribution
            print("⚖️ FINAL PARTITION DISTRIBUTION")
            print("=" * 40)
            partition_dist = self.producer.get_partition_distribution()
            for partition, stats in partition_dist.items():
                print(f"{partition}: {stats['total_messages']:,} messages")
                print(f"  └─ Fraud: {stats['fraud_messages']:,} ({stats['fraud_rate']:.1f}%)")
                print(f"  └─ Legitimate: {stats['legitimate_messages']:,}")
            print()
            
            if total_sent < total_count:
                print(f"⚠️  Only {total_sent:,} of {total_count:,} transactions were sent")
            else:
                print(f"🎉 Successfully sent all {total_count:,} transactions!")
                
    def _format_time(self, seconds: float) -> str:
        """Format time in a human-readable format."""
        if seconds < 60:
            return f"{seconds:.1f}s"
        elif seconds < 3600:
            minutes = int(seconds // 60)
            secs = int(seconds % 60)
            return f"{minutes}m {secs}s"
        else:
            hours = int(seconds // 3600)
            minutes = int((seconds % 3600) // 60)
            return f"{hours}h {minutes}m"


def main():
    """Main function."""
    parser = argparse.ArgumentParser(description='Automatic Transaction Generator for Fraud Detection')
    parser.add_argument('--count', type=int, default=10000, 
                       help='Total number of transactions to generate (default: 10000)')
    parser.add_argument('--fraud-ratio', type=float, default=0.1,
                       help='Ratio of fraudulent transactions (0.0 to 1.0, default: 0.1)')
    parser.add_argument('--batch-size', type=int, default=100,
                       help='Number of transactions per batch (default: 100)')
    parser.add_argument('--partitions', type=int, default=6,
                       help='Number of Kafka partitions (default: 6)')
    
    args = parser.parse_args()
    
    # Validate arguments
    if args.fraud_ratio < 0.0 or args.fraud_ratio > 1.0:
        print("❌ Error: fraud-ratio must be between 0.0 and 1.0")
        sys.exit(1)
        
    if args.count <= 0:
        print("❌ Error: count must be positive")
        sys.exit(1)
        
    if args.batch_size <= 0:
        print("❌ Error: batch-size must be positive")
        sys.exit(1)
    
    print("🔧 Fraud Detection Auto Transaction Generator")
    print(f"🕐 Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()
    
    try:
        # Initialize and run generator
        generator = AutoTransactionGenerator(
            fraud_ratio=args.fraud_ratio,
            batch_size=args.batch_size,
            num_partitions=args.partitions
        )
        
        generator.generate_transactions(total_count=args.count)
        
    except Exception as e:
        print(f"❌ Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()