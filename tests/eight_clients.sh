#!/bin/bash
# Eight clients at once (Details 1: the server serves 8 clients at the same time).
# Usage: ./tests/eight_clients.sh [host] [port]
# Needs a running server and at least one worker.
HOST=${1:-127.0.0.1}
PORT=${2:-5000}
C="./client $HOST $PORT"
rm -f /tmp/eight_ids.txt

START=$(date +%s.%N)
for i in 1 2 3 4 5 6 7 8; do
    ($C submit "sleep 2; echo client $i" 10 | head -1 >> /tmp/eight_ids.txt) &
done
wait
END=$(date +%s.%N)

echo "8 submits answered in $(echo "$END - $START" | bc) s"
echo "distinct ids: $(sort -u /tmp/eight_ids.txt | wc -l) (must be 8)"

# wait until every job is finished, at most 60 s
for t in $(seq 1 60); do
    LEFT=0
    for id in $(cat /tmp/eight_ids.txt); do
        $C status "$id" | head -1 | grep -q "DONE 0" || LEFT=$((LEFT + 1))
    done
    [ "$LEFT" = 0 ] && break
    sleep 1
done

for id in $(cat /tmp/eight_ids.txt); do
    echo "$($C status "$id" | head -1)  ->  $($C fetch "$id")"
done
[ "$LEFT" = 0 ] && echo "RESULT: all 8 DONE 0" || echo "RESULT: $LEFT not finished"
