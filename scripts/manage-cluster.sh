#!/bin/bash

# Cluster management script for Raft testing

set -e

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

function show_usage() {
    cat << EOF
Raft Cluster Management Script
==============================

Usage: $0 [command] [options]

Commands:
    start               - Start the Raft cluster (3 nodes)
    start-impaired      - Start cluster with network impairment enabled
    stop                - Stop the cluster
    restart             - Restart the cluster
    logs [node]         - Show logs (node1, node2, node3, or all)
    status              - Show status of all nodes
    clean               - Stop and remove all containers and volumes
    rebuild             - Rebuild Docker images and restart
    shell [node]        - Open shell in a node container
    apply-impairment    - Apply network impairment to running cluster
    remove-impairment   - Remove network impairment from running cluster

Examples:
    $0 start                    # Start normal cluster
    $0 start-impaired           # Start with network impairment
    $0 logs node1               # Show logs for node1
    $0 logs                     # Show logs for all nodes
    $0 shell node1              # Open bash in node1
    $0 apply-impairment         # Apply network issues to running cluster
EOF
}

function start_cluster() {
    local impaired=${1:-false}

    echo "Building Docker images..."
    docker-compose build

    if [ "$impaired" = "true" ]; then
        echo "Starting Raft cluster with network impairment..."
        NETWORK_IMPAIRMENT=true docker-compose up -d
        echo "⚠️  Network impairment is ENABLED"
    else
        echo "Starting Raft cluster..."
        docker-compose up -d
        echo "ℹ️  Network impairment is DISABLED"
    fi

    echo ""
    echo "Waiting for nodes to start..."
    sleep 5

    show_status
}

function stop_cluster() {
    echo "Stopping Raft cluster..."
    docker-compose down
    echo "✓ Cluster stopped"
}

function restart_cluster() {
    stop_cluster
    echo ""
    start_cluster
}

function show_logs() {
    local node=${1:-}

    if [ -z "$node" ]; then
        echo "Showing logs for all nodes (press Ctrl+C to stop)..."
        docker-compose logs -f
    else
        case "$node" in
            node1|node2|node3)
                echo "Showing logs for $node (press Ctrl+C to stop)..."
                docker-compose logs -f "$node"
                ;;
            *)
                echo "Invalid node: $node (use node1, node2, or node3)"
                exit 1
                ;;
        esac
    fi
}

function show_status() {
    echo "Raft Cluster Status"
    echo "==================="
    docker-compose ps
    echo ""
    echo "Node Health:"
    for node in node1 node2 node3; do
        container="raft-$node"
        if docker ps --filter "name=$container" --filter "status=running" | grep -q "$container"; then
            echo "  ✓ $node is running"
        else
            echo "  ✗ $node is NOT running"
        fi
    done
}

function clean_cluster() {
    echo "⚠️  This will remove all containers and volumes!"
    read -p "Are you sure? (y/N) " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        echo "Cleaning up..."
        docker-compose down -v
        echo "✓ Cleanup complete"
    else
        echo "Cancelled"
    fi
}

function rebuild_cluster() {
    echo "Rebuilding Docker images..."
    docker-compose build --no-cache
    restart_cluster
}

function open_shell() {
    local node=${1:-node1}

    case "$node" in
        node1|node2|node3)
            container="raft-$node"
            echo "Opening shell in $container..."
            docker exec -it "$container" /bin/bash
            ;;
        *)
            echo "Invalid node: $node (use node1, node2, or node3)"
            exit 1
            ;;
    esac
}

function apply_impairment() {
    bash "$PROJECT_ROOT/scripts/network-impairment.sh" apply
}

function remove_impairment() {
    bash "$PROJECT_ROOT/scripts/network-impairment.sh" remove
}

# Main
case "${1:-help}" in
    start)
        start_cluster false
        ;;
    start-impaired)
        start_cluster true
        ;;
    stop)
        stop_cluster
        ;;
    restart)
        restart_cluster
        ;;
    logs)
        show_logs "$2"
        ;;
    status)
        show_status
        ;;
    clean)
        clean_cluster
        ;;
    rebuild)
        rebuild_cluster
        ;;
    shell)
        open_shell "$2"
        ;;
    apply-impairment)
        apply_impairment
        ;;
    remove-impairment)
        remove_impairment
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
