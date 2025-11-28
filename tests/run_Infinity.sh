pkill java

./run_A.sh

wait

sleep 5

for s in $(seq 0 30); do
    ./run_Client_loop.sh $s &
done

wait

pkill java