#!/usr/bin/env bash 

pkill java

./run_A.sh

wait


sleep 5

for s in 0 1; do
    for c in 1 2 3; do
        ./run_Client_loop.sh "$(( c + s * 4 ))" &
    done
    
    sleep 3

    cd ../console
    echo -e "debug 7 $((s % 3))\ndebug 6 $(((s + 1) % 3))\nexit" | mvn exec:java -Dexec.args="localhost 8000 A" 
    cd ../tests

    execute=$(python3 -c "import random; print(random.randint(1,2))")

     cd ../console
    echo -e "debug 7 $(( (s + $execute) % 3))\ndebug 6 $(((s + $execute + 1) % 3))\nexit" | mvn exec:java -Dexec.args="localhost 8000 A" 
    cd ../tests
done

wait

sleep 2

pkill gnome-terminal
pkill java