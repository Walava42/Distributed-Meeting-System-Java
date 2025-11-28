#!/usr/bin/env bash

export N_SERVERS=3
export BASE_PORT=8000
export set MAX_CAPACITY=10

cd ..

mvn clean install
cd server 

for ((s=0; s<N_SERVERS; s++)); do
   gnome-terminal -- bash -c "
        mvn exec:java -Dexec.args=\"$BASE_PORT $s A $MAX_CAPACITY\" \
        | tee >(awk '
            /^--------------------$/ {
                getline nextLine
                if (nextLine ~ /^EXECUTED$/) {
                    flag=1
                    print \"--------------------\"
                    print nextLine
                    next
                }
            }
            flag {
                print
                if (\$0 ~ /^--------------------$/) {
                    flag=0
                }
            }
        ' > ../test_logs/server_log_EXECUTED_$s.md) \
        >(awk '
            /^--------------------$/ {
                getline nextLine
                if (nextLine ~ /^DECISION$/) {
                    flag=1
                    print \"--------------------\"
                    print nextLine
                    next
                }
            }
            flag {
                print
                if (\$0 ~ /^--------------------$/) {
                    flag=0
                }
            }
        ' > ../test_logs/server_log_DECISION_$s.md) \
        > ../test_logs/server_log_full_$s.md

        exec bash
    " &
done





cd ../tests