# CSV Data Files for Orders Producer

The Orders Producer now supports loading product and customer data from CSV files instead of hardcoded data. This makes the system more flexible and allows for easy customization of the data being generated.

## Products CSV Format

**File:** `products.csv`

**Required Columns:**
- `product_name`: Name of the product (string)
- `category`: Product category (string)  
- `base_price`: Base price in USD (number)

**Example:**
```csv
product_name,category,base_price
Laptop,Electronics,800
Smartphone,Electronics,600
Headphones,Electronics,150
Coffee Maker,Appliances,120
```

## Customers CSV Format

**File:** `customers.csv`

**Required Columns:**
- `user_id`: Unique user identifier (string)
- `name`: Customer full name (string)
- `email`: Customer email address (string)
- `city`: Customer city (string)
- `state`: Customer state/province (string)
- `country`: Customer country (string)

**Example:**
```csv
user_id,name,email,city,state,country
user_1,John Smith,john.smith@example.com,New York,NY,USA
user_2,Emily Johnson,emily.johnson@example.com,Los Angeles,CA,USA
user_3,Michael Brown,michael.brown@example.com,Chicago,IL,USA
```

## Usage

### Basic Usage (using default CSV files)
```bash
python3 orders_producer.py
```

### Custom CSV Files
```bash
python3 orders_producer.py --products-csv /path/to/my_products.csv --customers-csv /path/to/my_customers.csv
```

### Generate Orders with Custom Data
```bash
# Generate 20 orders from custom CSV files
python3 orders_producer.py --products-csv custom_products.csv --customers-csv custom_customers.csv --count 20

# Continuous generation with custom data
python3 orders_producer.py --products-csv custom_products.csv --customers-csv custom_customers.csv --continuous --delay 0.5
```

## Features

### Automatic Fallback
- If CSV files are not found or contain errors, the producer automatically falls back to hardcoded data
- Individual invalid rows are skipped with warnings, allowing the producer to continue with valid data

### Enhanced Order Data
Orders now include additional customer information from the CSV:
- Customer name
- Customer email  
- Realistic shipping addresses based on customer location

### Error Handling
- Invalid CSV rows are logged and skipped
- Missing CSV files trigger fallback to hardcoded data
- Malformed data doesn't crash the producer

### Flexible Pricing
- Product prices can include decimal values
- Price variation (±20%) is still applied for realism
- Support for any currency amount in the CSV

## Sample Generated Order

```json
{
  "order_id": "order_a1b2c3d4",
  "user_id": "user_3",
  "customer_name": "Michael Brown",
  "customer_email": "michael.brown@example.com",
  "order_amount": 1249.98,
  "order_status": "completed",
  "items": [
    {
      "product_name": "Laptop",
      "category": "Electronics", 
      "quantity": 1,
      "unit_price": 849.99,
      "item_total": 849.99
    },
    {
      "product_name": "Wireless Mouse", 
      "category": "Electronics",
      "quantity": 2,
      "unit_price": 24.99,
      "item_total": 49.98
    }
  ],
  "item_count": 2,
  "timestamp": "2024-01-15T10:30:00Z",
  "created_at": 1705313400,
  "currency": "USD", 
  "payment_method": "credit_card",
  "shipping_address": {
    "city": "Chicago",
    "state": "IL", 
    "country": "USA"
  }
}
```

## Tips

1. **CSV File Location**: Place CSV files in the same directory as the producer script for easy access
2. **Data Validation**: Ensure numeric fields (like base_price) contain valid numbers
3. **Unique IDs**: Make sure user_id values in customers.csv are unique
4. **Real Data**: Use realistic product names and prices for better testing
5. **Backup Files**: Keep backup copies of your CSV files for different testing scenarios