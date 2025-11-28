#!/usr/bin/env bash 

pkill java

if [[ $1 -eq 0 ]]
then
    ./run_A.sh
fi

wait

sleep 5
#!/bin/bash

# Loop over batches
for s in 0 1 2; do
    # Launch 5 clients concurrently
    for c in 1 2 3 4; do
        ./run_Client_loop.sh "$(( c + s * 5 ))" &
    done
    
    sleep 3

    cd ../console
    echo -e "config\nexit" | mvn exec:java -Dexec.args="localhost 8000 A" 
    cd ../tests

done

wait

sleep 2

pkill java
pkill gnome-terminal