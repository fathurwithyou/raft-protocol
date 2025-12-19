#!/bin/bash

# Script to apply network impairment to running containers
# This simulates poor network conditions for testing Raft consensus

set -e

CONTAINERS=("raft-node1" "raft-node2" "raft-node3")

function show_usage() {
    cat << EOF
Usage: $0 [command]

Commands:
    apply   - Apply network impairment to all nodes
    remove  - Remove network impairment from all nodes
    status  - Show current network qdisc status for all nodes
    help    - Show this help message

Network impairment settings:
    - Delay: 100ms ± 50ms (simulates latency variation)
    - Reorder: 8% (packets arrive out of order)
    - Corrupt: 5% (packet corruption)
    - Duplicate: 2% with 5% correlation (packet duplication)
    - Loss: 5% (packet loss)

These settings simulate a poor network to test Raft's fault tolerance.
EOF
}

function apply_impairment() {
    echo "Applying network impairment to Raft nodes..."
    for container in "${CONTAINERS[@]}"; do
        echo "  → Applying to $container"
        docker exec "$container" sh -c "
            # Remove existing qdisc if any
            tc qdisc del dev lo root 2>/dev/null || true

            # Add network impairment
            tc qdisc add dev lo root netem \
                delay 100ms 50ms \
                reorder 8% \
                corrupt 5% \
                duplicate 2% 5% \
                loss 5%

            echo 'Network impairment applied to $container'
        " || echo "  ✗ Failed to apply to $container (is it running?)"
    done
    echo "✓ Network impairment applied to all nodes"
}

function remove_impairment() {
    echo "Removing network impairment from Raft nodes..."
    for container in "${CONTAINERS[@]}"; do
        echo "  → Removing from $container"
        docker exec "$container" sh -c "
            tc qdisc del dev lo root 2>/dev/null || true
            echo 'Network impairment removed from $container'
        " || echo "  ✗ Failed to remove from $container (is it running?)"
    done
    echo "✓ Network impairment removed from all nodes"
}

function show_status() {
    echo "Network qdisc status for all nodes:"
    echo "===================================="
    for container in "${CONTAINERS[@]}"; do
        echo ""
        echo "Container: $container"
        echo "--------------------"
        docker exec "$container" tc qdisc show dev lo || echo "  ✗ Cannot get status (is it running?)"
    done
}

# Main
case "${1:-help}" in
    apply)
        apply_impairment
        ;;
    remove)
        remove_impairment
        ;;
    status)
        show_status
        ;;
    help|--help|-h)
        show_usage
        ;;
    *)
        echo "Unknown command: $1"
        echo ""
        show_usage
        exit 1
        ;;
esac
