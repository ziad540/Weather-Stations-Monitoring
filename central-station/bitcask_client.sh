#!/bin/bash

API_URL="http://localhost:8080/api"

# 1. View All Keys
if [ "$1" == "-view-all" ]; then
    TS=$(date +%s)
    FILENAME="${TS}.csv"
    curl -s "$API_URL/view-all" > "$FILENAME"
    echo "Successfully wrote all keys to $FILENAME"

# 2. View a Specific Key (Format from PDF: -view-key-SOME_KEY)
elif [[ "$1" == -view-key-* ]]; then
    KEY=$(echo "$1" | sed 's/-view-key-//')
    RESPONSE=$(curl -s "$API_URL/view-key?key=${KEY}")
    
    if [ -z "$RESPONSE" ]; then
        echo "Key '$KEY' not found."
    else
        echo "$RESPONSE"
    fi

# 3. Concurrent Stress Test (Format from PDF: -N=100)
elif [[ "$1" == -N=* ]]; then
    N=$(echo "$1" | cut -d'=' -f2)
    TS=$(date +%s)
    echo "Starting $N concurrent threads to stress test the Bitcask engine..."
    
    # Spawn N background processes
    for i in $(seq 1 $N); do
        FILENAME="${TS}_thread_${i}.csv"
        curl -s "$API_URL/view-all" > "$FILENAME" &
    done
    
    # Wait for all background tasks to finish
    wait
    echo "All $N threads finished successfully! Check your directory for the CSVs."

else
    echo "Usage Instructions:"
    echo "  ./bitcask_client.sh -view-all"
    echo "  ./bitcask_client.sh -view-key-SOME_KEY"
    echo "  ./bitcask_client.sh -N=100"
fi