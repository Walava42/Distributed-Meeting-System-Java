
cd ..

echo $(diff test_logs/server_log_EXECUTED_0.md test_logs/server_log_EXECUTED_1.md && 
    diff test_logs/server_log_EXECUTED_1.md test_logs/server_log_EXECUTED_2.md && 
    diff test_logs/server_log_EXECUTED_0.md test_logs/server_log_EXECUTED_2.md) 