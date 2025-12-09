#!/bin/bash

echo "========================================="
echo "Telco Autonomous Stream - Cleanup"
echo "========================================="

read -p "This will stop all containers and remove all data. Continue? (y/N) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "Cleanup cancelled."
    exit 0
fi

echo ""
echo "[1/3] Stopping Docker containers..."
docker-compose down -v

echo ""
echo "[2/3] Removing data directories..."
rm -rf data/kafka/*
rm -rf data/neo4j/*
rm -rf data/flink/*

echo ""
echo "[3/3] Cleanup complete!"
echo "========================================="
echo "To start fresh, run: make setup"
