#!/bin/bash

echo "📁 Kafka Connect Pipeline Status"
echo "================================"

INPUT_FILE="data/input/orders.csv"
OUTPUT_FILE="data/output/orders_output.csv"

echo ""
echo "📥 INPUT FILE (Source):"
echo "----------------------"
if [ -f "$INPUT_FILE" ]; then
    cat "$INPUT_FILE"
    echo ""
    echo "📊 Input file has $(wc -l < "$INPUT_FILE") lines"
else
    echo "❌ Input file not found: $INPUT_FILE"
fi

echo ""
echo "📤 OUTPUT FILE (Sink):"
echo "---------------------"
if [ -f "$OUTPUT_FILE" ]; then
    cat "$OUTPUT_FILE"
    echo ""
    echo "📊 Output file has $(wc -l < "$OUTPUT_FILE") lines"
else
    echo "❌ Output file not found: $OUTPUT_FILE"
fi

echo ""
echo "🔍 COMPARISON:"
echo "-------------"
if [ -f "$INPUT_FILE" ] && [ -f "$OUTPUT_FILE" ]; then
    INPUT_LINES=$(wc -l < "$INPUT_FILE")
    OUTPUT_LINES=$(wc -l < "$OUTPUT_FILE")
    
    if [ "$INPUT_LINES" -eq "$OUTPUT_LINES" ]; then
        echo "✅ Files have the same number of lines ($INPUT_LINES)"
        if diff -q "$INPUT_FILE" "$OUTPUT_FILE" > /dev/null; then
            echo "✅ Files are identical!"
        else
            echo "⚠️  Files have same line count but different content"
        fi
    else
        echo "⚠️  Line count mismatch: Input=$INPUT_LINES, Output=$OUTPUT_LINES"
    fi
else
    echo "❌ Cannot compare files - one or both are missing"
fi
