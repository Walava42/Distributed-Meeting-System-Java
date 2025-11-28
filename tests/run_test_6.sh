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
for s in 0 1; do
    # Launch 5 clients concurrently
    for c in 1 2; do
        ./run_Client_loop.sh "$(( c + s * 3 ))" &
    done


    execute=$(python3 -c "import random; print(random.randint(0,2))")

    cd ../console
    echo -e "config $execute\nexit" | mvn exec:java -Dexec.args="localhost 8000 A"
    cd ../tests

    sleep 2

done

wait

pkill java

sleep 2

pkill gnome-terminal