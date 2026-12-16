#!/bin/bash
cd "$(dirname "$0")/.." || exit 1

PORT=${PORT:-5000}
C="./client 127.0.0.1 $PORT"
PASS=0
FAIL=0

ok()   { echo "PASS row $1: $2"; PASS=$((PASS + 1)); }
bad()  { echo "FAIL row $1: $2"; FAIL=$((FAIL + 1)); }

start_server() { ./server $PORT > server.out 2>&1 & SPID=$!; sleep 0.5; }
start_worker() { ./worker 127.0.0.1 $PORT ${1:-1} > worker.out 2>&1 & WPID=$!; sleep 0.5; }

wait_state() {
    local id=$1 want=$2 limit=$3 i=0
    while [ $i -lt $((limit * 10)) ]; do
        [ "$($C status $id | head -1)" = "$id $want" ] && return 0
        sleep 0.1
        i=$((i + 1))
    done
    return 1
}

pkill -x server 2>/dev/null
pkill -x worker 2>/dev/null
sleep 0.5
make -s || exit 1
rm -rf jobs.log out

start_server
start_worker 1
if [ -x server ] && [ -x worker ] && [ -x client ] &&
   grep -q "^server: listening on port $PORT" server.out &&
   grep -q "^worker: connected to 127.0.0.1:$PORT, K=1" worker.out; then
    ok 1 "build and start lines"
else
    bad 1 "build and start lines"
fi

FD_S=$(ls /proc/$SPID/fd | wc -l)
FD_W=$(ls /proc/$WPID/fd | wc -l)

ID=$($C submit "echo hello" 10 | head -1)
sleep 2
S=$($C status $ID | head -1)
F=$($C fetch $ID)
[ "$S" = "$ID DONE 0" ] && [ "$F" = "hello" ] && ok 2 "echo hello" || bad 2 "got '$S' '$F'"

A=$($C submit "exit 3" 10 | head -1)
B=$($C submit "ls /nonexistent" 10 | head -1)
wait_state $A "DONE 3" 5
wait_state $B "DONE 2" 5
SA=$($C status $A | head -1)
SB=$($C status $B | head -1)
FB=$($C fetch $B)
[ "$SA" = "$A DONE 3" ] && [ "$SB" = "$B DONE 2" ] && echo "$FB" | grep -q "No such file" &&
    ok 3 "exit codes" || bad 3 "got '$SA' '$SB' '$FB'"

ID=$($C submit "sleep 100" 2 | head -1)
sleep 4
S=$($C status $ID | head -1)
N=$(pgrep -xf "sleep 100" | wc -l)
[ "$S" = "$ID KILLED TIMEOUT" ] && [ "$N" = 0 ] && ok 4 "timeout" || bad 4 "got '$S', $N left"

ID=$($C submit "sleep 30" 60 | head -1)
sleep 1
S1=$($C status $ID | head -1)
S2=$($C cancel $ID | head -1)
S3=$($C status $ID | head -1)
N=$(pgrep -xf "sleep 30" | wc -l)
[ "$S1" = "$ID RUNNING" ] && [ "$S2" = "$ID CANCELLED" ] && [ "$S3" = "$ID CANCELLED" ] && [ "$N" = 0 ] &&
    ok 5 "cancel" || bad 5 "got '$S1' '$S2' '$S3', $N left"

I1=$($C submit "sleep 3" 10 | head -1)
I2=$($C submit "sleep 3" 10 | head -1)
I3=$($C submit "sleep 3" 10 | head -1)
MAX=0
for i in $(seq 1 24); do
    N=$(pgrep -xfc "sleep 3")
    [ "$N" -gt "$MAX" ] && MAX=$N
    sleep 0.5
done
D=0
for id in $I1 $I2 $I3; do
    [ "$($C status $id | head -1)" = "$id DONE 0" ] && D=$((D + 1))
done
[ "$MAX" -le 1 ] && [ "$D" = 3 ] && ok 6 "K=1 respected" || bad 6 "max $MAX at once, $D done"

rm -f ids.txt
T0=$(date +%s.%N)
PIDS=""
for i in 1 2 3 4 5 6 7 8; do
    ($C submit "sleep 2" 10 | head -1 >> ids.txt) &
    PIDS="$PIDS $!"
done
wait $PIDS
T1=$(date +%s.%N)
U=$(sort -u ids.txt | wc -l)
FAST=$(echo "$T1 - $T0 < 2" | bc)
D=0
for i in $(seq 1 25); do
    D=0
    for id in $(cat ids.txt); do
        [ "$($C status $id | head -1)" = "$id DONE 0" ] && D=$((D + 1))
    done
    [ "$D" = 8 ] && break
    sleep 1
done
[ "$U" = 8 ] && [ "$FAST" = 1 ] && [ "$D" = 8 ] && ok 7 "eight clients" || bad 7 "$U ids, fast=$FAST, $D done"
rm -f ids.txt

sleep 20 | nc 127.0.0.1 $PORT > /dev/null 2>&1 &
sleep 0.5
T0=$(date +%s.%N)
ID=$(timeout 3 $C submit "echo x" 10 | head -1)
T1=$(date +%s.%N)
FAST=$(echo "$T1 - $T0 < 2" | bc)
pkill -f "nc 127.0.0.1 $PORT" 2>/dev/null
[ -n "$ID" ] && [ "$FAST" = 1 ] && ok 8 "silent client does not block" || bad 8 "id '$ID' fast=$FAST"
wait_state $ID "DONE 0" 5

S=$($C status T12-99999 | head -1)
$C status T12-99999 > /dev/null; E=$?
[ "$S" = "T12-99999 UNKNOWN" ] && [ "$E" = 2 ] && ok 9 "unknown id" || bad 9 "got '$S' exit $E"

Z=$(ps -o pid,ppid,stat,comm --ppid $WPID | awk 'NR > 1 && $3 ~ /Z/' | wc -l)
[ "$Z" = 0 ] && ok 10 "no zombies" || bad 10 "$Z zombies"

FD_S=$(ls /proc/$SPID/fd | wc -l)
FD_W=$(ls /proc/$WPID/fd | wc -l)
for i in $(seq 1 100); do $C submit "echo hi" 10 > /dev/null; done
LAST=$($C submit "echo hi" 10 | head -1)
wait_state $LAST "DONE 0" 60
sleep 0.5
FD_S2=$(ls /proc/$SPID/fd | wc -l)
FD_W2=$(ls /proc/$WPID/fd | wc -l)
[ "$FD_S" = "$FD_S2" ] && [ "$FD_W" = "$FD_W2" ] && ok 11 "no fd leak ($FD_S/$FD_W)" ||
    bad 11 "server $FD_S -> $FD_S2, worker $FD_W -> $FD_W2"

ID=$($C submit "sleep 30" 60 | head -1)
sleep 1
kill -TERM $WPID
sleep 2
S=$($C status $ID | head -1)
N=$(pgrep -xf "sleep 30" | wc -l)
kill -0 $WPID 2>/dev/null && WALIVE=1 || WALIVE=0
kill -TERM $SPID
T0=$(date +%s)
while kill -0 $SPID 2>/dev/null; do sleep 0.1; done
T1=$(date +%s)
./server $PORT > server2.out 2>&1 &
S2PID=$!
sleep 0.5
if [ "$S" = "$ID KILLED SIGNAL 9" ] && [ "$N" = 0 ] && [ "$WALIVE" = 0 ] &&
   [ $((T1 - T0)) -le 2 ] && kill -0 $S2PID 2>/dev/null && ! grep -q "Address already in use" server2.out; then
    ok 12 "SIGTERM shutdown"
else
    bad 12 "got '$S', $N left, worker alive $WALIVE, server took $((T1 - T0))s"
fi
kill -TERM $S2PID 2>/dev/null
sleep 0.5

rm -rf jobs.log out
start_server
start_worker 1
A=$($C submit "echo a" 10 | head -1)
sleep 2
B=$($C submit "sleep 4" 20 | head -1)
CC=$($C submit "echo c" 10 | head -1)
sleep 1
kill -9 $SPID
kill -TERM $WPID
while kill -0 $SPID 2>/dev/null || kill -0 $WPID 2>/dev/null; do sleep 0.1; done
start_server
start_worker 1
sleep 12
SA=$($C status $A | head -1)
SB=$($C status $B | head -1)
SC=$($C status $CC | head -1)
FA=$($C fetch $A)
FC=$($C fetch $CC)
D=$($C submit "echo d" 10 | head -1)
if [ "$SA" = "$A DONE 0" ] && [ "$SB" = "$B DONE 0" ] && [ "$SC" = "$CC DONE 0" ] &&
   [ "$FA" = "a" ] && [ "$FC" = "c" ] && [ -n "$D" ] && [ "$D" != "$A" ] && [ "$D" != "$B" ] && [ "$D" != "$CC" ]; then
    ok 13 "kill -9 and restart"
else
    bad 13 "got '$SA' '$SB' '$SC' '$FA' '$FC' '$D'"
fi

kill -TERM $WPID $SPID 2>/dev/null
sleep 0.5
echo "passed $PASS, failed $FAIL"
[ "$FAIL" = 0 ]
