#!/usr/bin/env bash 

pkill java

if [[ $1 -eq 0 ]]
then
    ./run_A.sh

    wait
fi


sleep 5

for s in 0 1; do
    for c in 1 2 3; do
        ./run_Client_loop.sh "$(( c + s * 4 ))" &
    done
    
    sleep 3

    cd ../console
    echo -e "debug 7 $((s % 3))\ndebug 6 $(((s + 1) % 3))\nexit" | mvn exec:java -Dexec.args="localhost 8000 A" 
    cd ../tests
done

wait

sleep 2

pkill gnome-terminal
pkill java