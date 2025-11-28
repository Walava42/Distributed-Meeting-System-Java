

for i in 1 2 3 4 5 6
do
    ./run_test_$i.sh


    (./verify_safety.sh && ./verify_consistency.sh) &> results/results_test_$i
done

