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

    sleep 4
    
    cd ../console
    echo -e "debug 7 $((s % 3))\ndebug 6 $(((s % 3 + 1) % 3))\nexit" | mvn exec:java -Dexec.args="localhost 8000 A" 
    cd ../tests

    execute=$(python3 -c "import random; print(random.randint(0,3))")

    if [[ execute -eq 0 ]]
    then
        cd ../console
        slowed=$(python3 -c "import random; print(random.randint(0,6))")
        echo -e "debug 4 $((slowed % 3))\ndebug 5 $(((slowed * 2 + 1) % 3))\nexit" | mvn exec:java -Dexec.args="localhost 8000 A" 
        cd ../tests
    fi

done

wait

pkill java
pkill gnome-terminal