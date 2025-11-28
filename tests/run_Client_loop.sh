#!/usr/bin/env bash

cd ..



cd app

# Launch 11 concurrent Maven runs, each fed with "loop"
echo -e $'loop\nexit\n' | mvn exec:java -Dexec.args="$1 localhost 8000 A"

# Wait for all background jobs to complete
wait

cd ..
