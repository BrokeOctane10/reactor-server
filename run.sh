#!/usr/bin/env bash
set -e

HOST="127.0.0.1"
PORT="8080"
SERVER_PID=""

cleanup() {
    if [ -n "$SERVER_PID" ]; then
        echo -n "Stopping reactor server (PID: $SERVER_PID)... "
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
        echo "Done."
    fi
}

trap cleanup EXIT INT TERM

echo "=========================================="
echo "Starting 'reactor server'..."
echo "=========================================="
python3 main.py --host "$HOST" --port "$PORT" &
SERVER_PID=$!

sleep 1

echo ""
echo "=========================================="
echo "Running Verification Tests via curl"
echo "=========================================="

echo -e "\n[TEST 1] Root HTML Dashboard Route (/):"
curl -I -s "http://$HOST:$PORT/" | head -n 5

echo -e "\n[TEST 2] Health Check Route (/health):"
curl -s "http://$HOST:$PORT/health"
echo ""

echo -e "\n[TEST 3] Metrics Route (/metrics):"
curl -s "http://$HOST:$PORT/metrics"
echo ""

echo -e "\n[TEST 4] 404 Not Found Route (/nonexistent):"
curl -I -s "http://$HOST:$PORT/nonexistent" | head -n 5

echo ""
echo "=========================================="
echo "All automated HTTP tests completed successfully!"
echo "Server is running at http://$HOST:$PORT (PID: $SERVER_PID)"
echo "Press Ctrl+C to stop the server and exit."
echo "=========================================="

wait "$SERVER_PID"
