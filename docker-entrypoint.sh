#!/bin/bash
set -e

# Default values
HOST=${RAFT_HOST:-localhost}
PORT=${RAFT_PORT:-8001}
PEERS=${RAFT_PEERS:-}

# Apply network impairment if NETWORK_IMPAIRMENT is set
if [ "$NETWORK_IMPAIRMENT" = "true" ]; then
    echo "Applying network impairment to loopback interface..."
    # Remove any existing qdisc first
    tc qdisc del dev lo root 2>/dev/null || true

    # Add network impairment: delay, reorder, corrupt, duplicate, loss
    tc qdisc add dev lo root netem \
        delay 100ms 50ms \
        reorder 8% \
        corrupt 5% \
        duplicate 2% 5% \
        loss 5%

    echo "Network impairment applied successfully"
    tc qdisc show dev lo
fi

# Start the Raft node
echo "Starting Raft node at $HOST:$PORT with peers: $PEERS"
exec java -jar /app/app.jar $HOST $PORT "$PEERS"
