#!/bin/bash
# Delete the bus-gps and bus-gps-invalid topics if they exist, then recreate them

BOOTSTRAP="localhost:9092"
KT="docker exec kafka /opt/kafka/bin/kafka-topics.sh"

topics=$($KT --list --bootstrap-server $BOOTSTRAP) || {
  echo "Cannot reach Kafka. Is the container running?"
  exit 1
}

reset_topic() {
  local topic="$1" partitions="$2"
  if echo "$topics" | grep -qx "$topic"; then
    echo "Topic '$topic' exists, deleting it..."
    $KT --delete --topic $topic --bootstrap-server $BOOTSTRAP
    for i in $(seq 1 15); do
      $KT --list --bootstrap-server $BOOTSTRAP | grep -qx "$topic" || break
      sleep 1
    done
  else
    echo "Topic '$topic' does not exist, nothing to delete."
  fi
  $KT --create --topic $topic --partitions $partitions --bootstrap-server $BOOTSTRAP
}

reset_topic bus-gps 3
reset_topic bus-gps-invalid 1
echo "Topics reset."