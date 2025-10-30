#!/usr/bin/env python3
"""
Schema Validation Test Suite
Demonstrates Avro schema validation with valid and invalid messages
"""

import json
import uuid
from datetime import datetime
import time
import sys

# Import our Avro producer
from avro_producer import AvroOrderProducer

class SchemaValidationTester:
    def __init__(self):
        self.producer = AvroOrderProducer()
        self.test_results = {
            'valid_messages_sent': 0,
            'invalid_messages_rejected': 0,
            'total_tests': 0
        }
    
    def test_valid_orders(self):
        """Test valid orders that should pass schema validation"""
        print("\n" + "="*70)
        print("🟢 TEST SUITE 1: VALID MESSAGES (SHOULD ALL BE ACCEPTED)")
        print("="*70)
        
        valid_test_cases = [
            {
                'name': 'Standard Order',
                'data': ('user1', 'laptop', 1, 999.99),
                'description': 'Normal order with all required fields'
            },
            {
                'name': 'Multiple Quantity Order', 
                'data': ('user2', 'smartphone', 3, 699.50),
                'description': 'Order with multiple items'
            },
            {
                'name': 'High Value Order',
                'data': ('user3', 'server', 1, 5999.00),
                'description': 'High-value single item order'
            },
            {
                'name': 'Bulk Order',
                'data': ('user1', 'mouse', 50, 15.99),
                'description': 'Bulk order with many items'
            }
        ]
        
        for i, test_case in enumerate(valid_test_cases, 1):
            print(f"\n--- Test {i}: {test_case['name']} ---")
            print(f"Description: {test_case['description']}")
            
            user_id, product, quantity, price = test_case['data']
            order = self.producer.create_valid_order(user_id, product, quantity, price)
            
            self.test_results['total_tests'] += 1
            if self.producer.send_order(order):
                self.test_results['valid_messages_sent'] += 1
                print(f"✅ Test PASSED - Message accepted by schema validation")
            else:
                print(f"❌ Test FAILED - Valid message was rejected!")
            
            time.sleep(1)
        
        print(f"\n📊 Valid Message Tests: {self.test_results['valid_messages_sent']}/{len(valid_test_cases)} passed")
    
    def test_invalid_orders(self):
        """Test invalid orders that should fail schema validation"""
        print("\n" + "="*70)
        print("🔴 TEST SUITE 2: INVALID MESSAGES (SHOULD ALL BE REJECTED)")
        print("="*70)
        
        invalid_test_cases = [
            {
                'name': 'Negative Quantity',
                'type': 'quantity',
                'description': 'Order with negative quantity (should fail integer constraint)'
            },
            {
                'name': 'Invalid Status Enum',
                'type': 'status', 
                'description': 'Order with status not in allowed enum values'
            },
            {
                'name': 'Negative Price',
                'type': 'price',
                'description': 'Order with negative price (business logic violation)'
            },
            {
                'name': 'Missing Required Field',
                'type': 'missing_field',
                'description': 'Order missing required user_id field'
            },
            {
                'name': 'Wrong Data Type',
                'type': 'wrong_type', 
                'description': 'Order with string quantity instead of integer'
            }
        ]
        
        for i, test_case in enumerate(invalid_test_cases, 1):
            print(f"\n--- Test {i}: {test_case['name']} ---")
            print(f"Description: {test_case['description']}")
            
            invalid_order = self.producer.create_invalid_order(test_case['type'])
            
            self.test_results['total_tests'] += 1
            if not self.producer.send_order(invalid_order):
                self.test_results['invalid_messages_rejected'] += 1
                print(f"✅ Test PASSED - Invalid message correctly rejected")
            else:
                print(f"❌ Test FAILED - Invalid message was accepted!")
            
            time.sleep(1)
        
        print(f"\n📊 Invalid Message Tests: {self.test_results['invalid_messages_rejected']}/{len(invalid_test_cases)} passed")
    
    def test_edge_cases(self):
        """Test edge cases and boundary conditions"""
        print("\n" + "="*70)
        print("🟡 TEST SUITE 3: EDGE CASES AND BOUNDARIES")
        print("="*70)
        
        edge_test_cases = [
            {
                'name': 'Zero Quantity',
                'order_data': {
                    'order_id': str(uuid.uuid4()),
                    'user_id': 'user1',
                    'product_id': 'test_product',
                    'quantity': 0,  # Edge case: zero quantity
                    'price_per_unit': 10.00,
                    'total_amount': 0.00,
                    'status': 'pending',
                    'created_at': datetime.now().isoformat(),
                    'processed_at': None,
                    'customer_email': 'user1@example.com',
                    'shipping_address': '123 Test St',
                    'source': 'test_suite'
                },
                'description': 'Order with zero quantity',
                'expected': 'Should be rejected (quantity must be positive)'
            },
            {
                'name': 'Very Large Quantity',
                'order_data': {
                    'order_id': str(uuid.uuid4()),
                    'user_id': 'user2',
                    'product_id': 'bulk_item',
                    'quantity': 999999,  # Very large quantity
                    'price_per_unit': 0.01,
                    'total_amount': 9999.99,
                    'status': 'pending',
                    'created_at': datetime.now().isoformat(),
                    'processed_at': None,
                    'customer_email': 'user2@example.com',
                    'shipping_address': '456 Test Ave',
                    'source': 'test_suite'
                },
                'description': 'Order with very large quantity',
                'expected': 'Should be accepted (within integer range)'
            },
            {
                'name': 'Minimum Price',
                'order_data': {
                    'order_id': str(uuid.uuid4()),
                    'user_id': 'user3',
                    'product_id': 'cheap_item',
                    'quantity': 1,
                    'price_per_unit': 0.01,  # Very small price
                    'total_amount': 0.01,
                    'status': 'pending',
                    'created_at': datetime.now().isoformat(),
                    'processed_at': None,
                    'customer_email': 'user3@example.com',
                    'shipping_address': '789 Test Blvd',
                    'source': 'test_suite'
                },
                'description': 'Order with minimum price (0.01)',
                'expected': 'Should be accepted (positive value)'
            }
        ]
        
        edge_passed = 0
        for i, test_case in enumerate(edge_test_cases, 1):
            print(f"\n--- Edge Test {i}: {test_case['name']} ---")
            print(f"Description: {test_case['description']}")
            print(f"Expected: {test_case['expected']}")
            
            self.test_results['total_tests'] += 1
            success = self.producer.send_order(test_case['order_data'])
            
            if 'Should be accepted' in test_case['expected'] and success:
                edge_passed += 1
                print(f"✅ Edge Test PASSED - Message correctly accepted")
            elif 'Should be rejected' in test_case['expected'] and not success:
                edge_passed += 1
                print(f"✅ Edge Test PASSED - Message correctly rejected")
            else:
                print(f"❌ Edge Test FAILED - Unexpected result")
            
            time.sleep(1)
        
        print(f"\n📊 Edge Case Tests: {edge_passed}/{len(edge_test_cases)} passed")
    
    def run_comprehensive_test(self):
        """Run all test suites"""
        print("\n" + "="*70)
        print("🧪 COMPREHENSIVE AVRO SCHEMA VALIDATION TEST SUITE")
        print("="*70)
        print("This test suite validates that:")
        print("✅ Valid messages are accepted and sent to Kafka")
        print("❌ Invalid messages are rejected by schema validation")
        print("🔍 Edge cases are handled appropriately")
        print("="*70)
        
        start_time = time.time()
        
        # Run all test suites
        self.test_valid_orders()
        self.test_invalid_orders()
        self.test_edge_cases()
        
        # Calculate final results
        end_time = time.time()
        duration = end_time - start_time
        
        # Print comprehensive results
        print("\n" + "="*70)
        print("📊 FINAL TEST RESULTS")
        print("="*70)
        print(f"Total Tests Run: {self.test_results['total_tests']}")
        print(f"✅ Valid Messages Sent: {self.test_results['valid_messages_sent']}")
        print(f"❌ Invalid Messages Rejected: {self.test_results['invalid_messages_rejected']}")
        print(f"⏱️  Total Duration: {duration:.2f} seconds")
        
        # Calculate success metrics
        expected_valid = 4  # Number of valid test cases
        expected_invalid = 5  # Number of invalid test cases
        expected_edge = 2  # Number of edge cases that should be rejected
        
        schema_validation_working = (
            self.test_results['valid_messages_sent'] == expected_valid and
            self.test_results['invalid_messages_rejected'] >= expected_invalid
        )
        
        if schema_validation_working:
            print("\n🎉 SCHEMA VALIDATION IS WORKING CORRECTLY!")
            print("✅ All valid messages were accepted")
            print("❌ All invalid messages were properly rejected")
            print("🛡️  Your Kafka system is protected by Avro schema validation")
        else:
            print("\n⚠️  SCHEMA VALIDATION ISSUES DETECTED!")
            print("🔍 Please check the test results above for details")
        
        print("="*70)
    
    def interactive_test(self):
        """Interactive test mode"""
        print("\n🎯 Interactive Schema Validation Tester")
        print("="*50)
        
        while True:
            print("\nChoose a test suite:")
            print("1. Test valid messages only")
            print("2. Test invalid messages only") 
            print("3. Test edge cases only")
            print("4. Run comprehensive test (all suites)")
            print("5. Exit")
            
            choice = input("\nEnter your choice (1-5): ").strip()
            
            if choice == '1':
                self.test_valid_orders()
            elif choice == '2':
                self.test_invalid_orders()
            elif choice == '3':
                self.test_edge_cases()
            elif choice == '4':
                self.run_comprehensive_test()
            elif choice == '5':
                print("👋 Exiting test suite")
                break
            else:
                print("❌ Invalid choice. Please enter 1-5.")

def main():
    """Main function"""
    print("🧪 Avro Schema Validation Test Suite")
    
    try:
        tester = SchemaValidationTester()
        
        if len(sys.argv) > 1 and sys.argv[1] == '--auto':
            # Run comprehensive automated test
            tester.run_comprehensive_test()
        else:
            # Run interactive test
            tester.interactive_test()
            
    except Exception as e:
        print(f"❌ Error running tests: {e}")
        print("💡 Make sure:")
        print("   - Kafka is running on localhost:9092")
        print("   - Schema Registry is running on localhost:8081")
        print("   - All required dependencies are installed")
        sys.exit(1)

if __name__ == '__main__':
    main()