#!/bin/bash

BOOTSTRAP_SERVER="localhost:9092"

TOPICS=(
  "usa-transactions"
  "singapore-transactions"
  "legit-transactions"
  "fraud-transactions"
)

create_topics() {
  echo "Creating topics..."
  for topic in "${TOPICS[@]}"; do
    kafka-topics.sh \
      --create \
      --topic "$topic" \
      --bootstrap-server "$BOOTSTRAP_SERVER" \
      --partitions 1 \
      --replication-factor 1
  done
  echo "Done creating topics."
}

delete_topics() {
  echo "Deleting topics..."
  for topic in "${TOPICS[@]}"; do
    kafka-topics.sh \
      --delete \
      --topic "$topic" \
      --bootstrap-server "$BOOTSTRAP_SERVER"
  done
  echo "Done deleting topics."
}

list_topics() {
  echo "Listing topics..."
  kafka-topics.sh --list --bootstrap-server "$BOOTSTRAP_SERVER"
}

case "$1" in
  create)
    create_topics
    ;;
  delete)
    delete_topics
    ;;
  list)
    list_topics
    ;;
  *)
    echo "Usage: $0 {create|delete|list}"
    exit 1
    ;;
esac