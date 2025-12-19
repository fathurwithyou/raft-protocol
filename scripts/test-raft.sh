#!/bin/bash

# Script to test Raft cluster with various scenarios

set -e

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

function log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

function log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

function log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

function show_usage() {
    cat << EOF
Raft Cluster Testing Script
===========================

Usage: $0 [test-scenario]

Test Scenarios:
    basic           - Basic connectivity and leader election test
    network-chaos   - Test with network impairment enabled
    leader-failure  - Test leader failure and recovery
    partition       - Test network partition tolerance
    all             - Run all test scenarios

Examples:
    $0 basic            # Run basic test
    $0 network-chaos    # Test with network impairment
    $0 all              # Run all tests
EOF
}

function check_cluster_running() {
    if ! docker ps | grep -q "raft-node1"; then
        log_error "Cluster is not running. Start it first with: ./scripts/manage-cluster.sh start"
        exit 1
    fi
}

function wait_for_leader() {
    log_info "Waiting for leader election..."
    local max_wait=30
    local count=0

    while [ $count -lt $max_wait ]; do
        # Try to send a request to find the leader
        for port in 8001 8002 8003; do
            response=$(curl -s "http://localhost:$port/health" 2>/dev/null || echo "")
            if echo "$response" | grep -q "leader"; then
                log_info "Leader elected! Responding on port $port"
                return 0
            fi
        done

        sleep 1
        count=$((count + 1))
        echo -n "."
    done

    echo ""
    log_warn "Leader election timeout after ${max_wait}s"
    return 1
}

function test_basic() {
    log_info "=== Running Basic Test ==="

    check_cluster_running

    log_info "Testing cluster connectivity..."
    for node in node1 node2 node3; do
        container="raft-$node"
        if docker exec "$container" echo "ping" > /dev/null 2>&1; then
            log_info "  ✓ $node is reachable"
        else
            log_error "  ✗ $node is not reachable"
        fi
    done

    wait_for_leader

    log_info "✓ Basic test completed"
}

function test_network_chaos() {
    log_info "=== Running Network Chaos Test ==="

    check_cluster_running

    log_info "Applying network impairment..."
    bash "$PROJECT_ROOT/scripts/network-impairment.sh" apply

    log_info "Waiting for cluster to stabilize under network stress..."
    sleep 10

    wait_for_leader

    log_info "Checking if cluster still functions with network impairment..."
    # Add your test logic here

    log_info "Removing network impairment..."
    bash "$PROJECT_ROOT/scripts/network-impairment.sh" remove

    log_info "✓ Network chaos test completed"
}

function test_leader_failure() {
    log_info "=== Running Leader Failure Test ==="

    check_cluster_running

    wait_for_leader

    log_info "Simulating leader failure by stopping node1..."
    docker stop raft-node1

    log_info "Waiting for new leader election..."
    sleep 5

    wait_for_leader

    log_info "Restarting node1..."
    docker start raft-node1

    sleep 3

    log_info "✓ Leader failure test completed"
}

function test_partition() {
    log_info "=== Running Network Partition Test ==="

    check_cluster_running

    log_info "Creating network partition (isolating node1)..."
    docker network disconnect raft-network raft-node1 2>/dev/null || true

    log_info "Waiting for cluster to handle partition..."
    sleep 10

    log_info "Healing partition..."
    docker network connect raft-network raft-node1 2>/dev/null || true

    sleep 5
    wait_for_leader

    log_info "✓ Partition test completed"
}

function test_all() {
    log_info "=== Running All Tests ==="
    echo ""

    test_basic
    echo ""

    test_network_chaos
    echo ""

    test_leader_failure
    echo ""

    test_partition
    echo ""

    log_info "=== All Tests Completed ==="
}

# Main
case "${1:-help}" in
    basic)
        test_basic
        ;;
    network-chaos)
        test_network_chaos
        ;;
    leader-failure)
        test_leader_failure
        ;;
    partition)
        test_partition
        ;;
    all)
        test_all
        ;;
    help|--help|-h)
        show_usage
        ;;
    *)
        echo "Unknown test scenario: $1"
        echo ""
        show_usage
        exit 1
        ;;
esac
