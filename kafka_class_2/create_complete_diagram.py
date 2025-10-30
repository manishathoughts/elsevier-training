#!/usr/bin/env python3
"""
Comprehensive E-commerce Kafka Architecture Diagram
Shows complete flow, partitioning, pub/sub patterns, and logging
"""

import matplotlib.pyplot as plt
import matplotlib.patches as patches
from matplotlib.patches import FancyBboxPatch, Rectangle, Circle, Arrow, ConnectionPatch
import matplotlib.patches as mpatches
import numpy as np

def create_comprehensive_architecture():
    """Create the comprehensive architecture diagram"""
    fig, ax = plt.subplots(1, 1, figsize=(20, 14))
    ax.set_xlim(0, 20)
    ax.set_ylim(0, 14)
    ax.axis('off')
    
    # Colors
    producer_color = '#4CAF50'
    kafka_color = '#FF9800'
    consumer_color = '#2196F3'
    partition_color = '#9C27B0'
    log_color = '#795548'
    flow_color = '#F44336'
    
    # Title
    ax.text(10, 13.5, 'E-commerce Kafka System - Complete Architecture', 
            fontsize=22, fontweight='bold', ha='center')
    ax.text(10, 13, 'Partitioning • Pub/Sub • Manual Commit • JSON Logging', 
            fontsize=14, ha='center', style='italic')
    
    # Producer Section
    producer_box = FancyBboxPatch((0.5, 10), 3, 2, 
                                  boxstyle="round,pad=0.15", 
                                  facecolor=producer_color, 
                                  edgecolor='black', linewidth=2)
    ax.add_patch(producer_box)
    ax.text(2, 11.3, 'ORDER PRODUCER', fontsize=12, fontweight='bold', ha='center')
    ax.text(2, 10.8, 'Producer Launcher', fontsize=10, ha='center')
    ax.text(2, 10.4, '• Creates orders', fontsize=9, ha='center')
    ax.text(2, 10.1, '• User-based partitioning', fontsize=9, ha='center')
    
    # Kafka Cluster Section
    kafka_box = FancyBboxPatch((5, 4), 10, 8, 
                               boxstyle="round,pad=0.2", 
                               facecolor=kafka_color, 
                               edgecolor='black', linewidth=3, alpha=0.2)
    ax.add_patch(kafka_box)
    ax.text(10, 11.5, 'APACHE KAFKA CLUSTER', 
            fontsize=16, fontweight='bold', ha='center')
    
    # Topics with detailed partitioning
    topics_data = [
        ('ecommerce-orders', 10.8, '#E91E63'),
        ('ecommerce-inventory', 9.6, '#9C27B0'),
        ('ecommerce-payment', 8.4, '#673AB7'),
        ('ecommerce-fulfillment', 7.2, '#3F51B5'),
        ('ecommerce-notification', 6.0, '#2196F3')
    ]
    
    for i, (topic, y_pos, color) in enumerate(topics_data):
        # Main topic box
        topic_box = FancyBboxPatch((5.5, y_pos-0.3), 9, 0.6, 
                                   boxstyle="round,pad=0.05", 
                                   facecolor=color, 
                                   edgecolor='white', linewidth=2, alpha=0.9)
        ax.add_patch(topic_box)
        ax.text(6.2, y_pos, topic, fontsize=11, fontweight='bold', 
                ha='left', va='center', color='white')
        
        # Partitions
        for partition in range(3):
            partition_box = Rectangle((11.5 + partition * 0.8, y_pos-0.2), 0.7, 0.4, 
                                    facecolor='white', 
                                    edgecolor=color, linewidth=2)
            ax.add_patch(partition_box)
            ax.text(11.85 + partition * 0.8, y_pos, f'P{partition}', 
                   fontsize=8, fontweight='bold', ha='center', va='center')
            ax.text(11.85 + partition * 0.8, y_pos-0.15, f'U{partition+1}', 
                   fontsize=7, ha='center', va='center', color=color)
    
    # Partition Legend
    ax.text(12.8, 11.2, 'PARTITIONS', fontsize=10, fontweight='bold', ha='center')
    ax.text(12.8, 10.9, 'P0=User1, P1=User2, P2=User3', fontsize=8, ha='center')
    
    # Consumer Group Section
    consumer_y_positions = [10.8, 9.6, 8.4, 7.2, 6.0]
    consumer_names = [
        'Order Consumer',
        'Inventory Consumer', 
        'Payment Consumer',
        'Fulfillment Consumer',
        'Notification Consumer'
    ]
    
    for i, (name, y_pos) in enumerate(zip(consumer_names, consumer_y_positions)):
        consumer_box = FancyBboxPatch((16, y_pos-0.4), 3.5, 0.8, 
                                      boxstyle="round,pad=0.1", 
                                      facecolor=consumer_color, 
                                      edgecolor='black', linewidth=1)
        ax.add_patch(consumer_box)
        ax.text(17.75, y_pos+0.1, name, 
                fontsize=10, fontweight='bold', ha='center', va='center', color='white')
        ax.text(17.75, y_pos-0.15, 'Group: all-consumers', 
                fontsize=8, ha='center', va='center', color='lightblue')
        
        # Different commit strategy for notification consumer
        if name == 'Notification Consumer':
            ax.text(17.75, y_pos-0.3, 'Auto Commit: ON', 
                    fontsize=7, ha='center', va='center', color='lightgreen')
        else:
            ax.text(17.75, y_pos-0.3, 'Manual Commit: ON', 
                    fontsize=7, ha='center', va='center', color='yellow')
    
    # JSON Logging Section
    log_box = FancyBboxPatch((0.5, 6), 4, 3, 
                             boxstyle="round,pad=0.15", 
                             facecolor=log_color, 
                             edgecolor='black', linewidth=2)
    ax.add_patch(log_box)
    ax.text(2.5, 8.5, 'JSON LOGGING', fontsize=12, fontweight='bold', ha='center', color='white')
    ax.text(2.5, 8.1, 'order_logs/', fontsize=10, ha='center', color='lightgray')
    
    log_types = [
        'order_created_*.json',
        'order_processed_*.json', 
        'complete_flow_*.json',
        'daily_summary_*.json'
    ]
    
    for i, log_type in enumerate(log_types):
        ax.text(2.5, 7.7 - i*0.25, f'• {log_type}', fontsize=9, ha='center', color='white')
    
    # Data Flow Arrows with Labels
    # Producer to Orders topic
    arrow1 = ConnectionPatch((3.5, 11), (5.5, 10.8), "data", "data",
                            arrowstyle="->", shrinkA=5, shrinkB=5, 
                            mutation_scale=25, fc=flow_color, linewidth=3)
    ax.add_patch(arrow1)
    ax.text(4.5, 11.2, 'Publish\n(partitioned)', fontsize=8, ha='center', 
            bbox=dict(boxstyle="round,pad=0.3", facecolor='white', alpha=0.8))
    
    # Between topics (showing the flow)
    for i in range(len(topics_data)-1):
        y1 = topics_data[i][1]
        y2 = topics_data[i+1][1]
        arrow = ConnectionPatch((14.5, y1), (5.5, y2), "data", "data",
                               arrowstyle="->", shrinkA=5, shrinkB=5, 
                               mutation_scale=20, fc=flow_color, linewidth=2,
                               connectionstyle="arc3,rad=0.3")
        ax.add_patch(arrow)
    
    # Topics to Consumers
    for i, y_pos in enumerate(consumer_y_positions):
        arrow = ConnectionPatch((14.5, y_pos), (16, y_pos), "data", "data",
                               arrowstyle="->", shrinkA=5, shrinkB=5, 
                               mutation_scale=20, fc=flow_color, linewidth=2)
        ax.add_patch(arrow)
        ax.text(15.2, y_pos+0.2, 'Subscribe', fontsize=7, ha='center', rotation=0,
                bbox=dict(boxstyle="round,pad=0.2", facecolor='white', alpha=0.7))
    
    # Logging arrows
    log_arrow1 = ConnectionPatch((2, 10), (2.5, 9), "data", "data",
                               arrowstyle="->", shrinkA=5, shrinkB=5, 
                               mutation_scale=15, fc=log_color, linewidth=2)
    ax.add_patch(log_arrow1)
    ax.text(1.5, 9.5, 'Log\nCreation', fontsize=8, ha='center', color=log_color)
    
    # Processing Flow Description
    flow_box = FancyBboxPatch((0.5, 2.5), 19, 2.5, 
                              boxstyle="round,pad=0.2", 
                              facecolor='#E8F5E8', 
                              edgecolor='black', linewidth=2)
    ax.add_patch(flow_box)
    
    ax.text(10, 4.7, 'MESSAGE PROCESSING FLOW WITH MANUAL COMMIT', 
            fontsize=14, fontweight='bold', ha='center')
    
    flow_steps = [
        "1. Producer → Orders Topic (User-based partitioning: user1→P0, user2→P1, user3→P2)",
        "2. Order Consumer → Processes order → Manual Commit → Publishes to Inventory Topic",
        "3. Inventory Consumer → Checks stock → Manual Commit → Publishes to Payment Topic", 
        "4. Payment Consumer → Processes payment → Manual Commit → Publishes to Fulfillment Topic",
        "5. Fulfillment Consumer → Ships order → Manual Commit → Publishes to Notification Topic",
        "6. Notification Consumer → Displays notifications → Auto Commit (fire-and-forget)",
        "7. ALL STEPS: JSON logging for order tracking and audit trail"
    ]
    
    for i, step in enumerate(flow_steps):
        ax.text(10, 4.3 - i*0.22, step, fontsize=9, ha='center', va='center')
    
    # Technical Specifications Box
    tech_box = FancyBboxPatch((0.5, 0.2), 9, 2, 
                              boxstyle="round,pad=0.15", 
                              facecolor='#F3E5F5', 
                              edgecolor='black', linewidth=1)
    ax.add_patch(tech_box)
    
    ax.text(5, 1.9, 'TECHNICAL SPECIFICATIONS', fontsize=12, fontweight='bold', ha='center')
    
    tech_specs = [
        "• 5 Topics × 3 Partitions = 15 total partitions",
        "• Hybrid commit: Manual (critical) + Auto (notifications)",
        "• Consumer groups with load balancing", 
        "• JSON serialization/deserialization",
        "• At-least-once delivery for critical processes",
        "• Comprehensive error handling & retry logic"
    ]
    
    for i, spec in enumerate(tech_specs):
        ax.text(5, 1.6 - i*0.18, spec, fontsize=9, ha='center', va='center')
    
    # Monitoring & Operations Box
    ops_box = FancyBboxPatch((10.5, 0.2), 9, 2, 
                             boxstyle="round,pad=0.15", 
                             facecolor='#FFF3E0', 
                             edgecolor='black', linewidth=1)
    ax.add_patch(ops_box)
    
    ax.text(15, 1.9, 'OPERATIONS & MONITORING', fontsize=12, fontweight='bold', ha='center')
    
    ops_features = [
        "• Real-time order processing tracking",
        "• JSON audit logs for compliance",
        "• Hybrid commit strategy (manual + auto)",
        "• Multi-threaded consumer launcher",
        "• Graceful shutdown handling",
        "• Processing reports & analytics"
    ]
    
    for i, feature in enumerate(ops_features):
        ax.text(15, 1.6 - i*0.18, feature, fontsize=9, ha='center', va='center')
    
    # Legend
    legend_elements = [
        mpatches.Patch(color=producer_color, label='Producer'),
        mpatches.Patch(color=kafka_color, label='Kafka Topics'),
        mpatches.Patch(color=consumer_color, label='Consumers'),
        mpatches.Patch(color=partition_color, label='Partitions'),
        mpatches.Patch(color=log_color, label='JSON Logging'),
        mpatches.Patch(color=flow_color, label='Message Flow')
    ]
    
    ax.legend(handles=legend_elements, loc='upper right', bbox_to_anchor=(0.98, 0.98))
    
    plt.tight_layout()
    plt.savefig('/Users/hassank/Documents/kafka/kafka_class_2/complete_architecture.png', 
                dpi=300, bbox_inches='tight', facecolor='white')
    plt.savefig('/Users/hassank/Documents/kafka/kafka_class_2/complete_architecture.pdf', 
                bbox_inches='tight', facecolor='white')
    plt.show()

if __name__ == '__main__':
    print("🎨 Creating Comprehensive E-commerce Kafka Architecture Diagram...")
    create_comprehensive_architecture()
    print("✅ Comprehensive diagram saved as:")
    print("   - complete_architecture.png")
    print("   - complete_architecture.pdf")
