#!/usr/bin/env bash 


pkill java

./run_A.sh

sleep 5

# Run many clients concurrently
for s in $(seq 0 5); do
    ./run_Client_loop.sh $s &
done

wait

sleep 2

pkill java
pkill gnome-terminal