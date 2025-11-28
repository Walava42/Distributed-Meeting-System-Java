#!/bin/bash

echo $'\n'
echo "Checking DECISION logs..."

all_ids=()  # array to store all request IDs across DECISION files

for f in 0 1 2; do
    logfile="../test_logs/server_log_DECISION_$f.md"

    if [[ ! -f "$logfile" ]]; then
        echo "File '$logfile' does not exist."
        exit 1
    fi

    # Extract request IDs from this file
    ids_in_file=($(grep "Request with id" "$logfile" | awk '{print $4}'))

    # Report duplicates within this file
    duplicates_in_file=$(printf "%s\n" "${ids_in_file[@]}" | sort | uniq -c | awk '$1>1')
    if [[ -n "$duplicates_in_file" ]]; then
        echo "Duplicate Request IDs found **within** $logfile:"
        echo "$duplicates_in_file" | awk '{print "Request id", $2, "repeats", $1, "times"}'
    fi

    # Append to all_ids array
    all_ids+=("${ids_in_file[@]}")
done

# Check duplicates across all DECISION files
duplicates_across_files=$(printf "%s\n" "${all_ids[@]}" | sort | uniq -c | awk '$1>1')
if [[ -n "$duplicates_across_files" ]]; then
    echo $'\n'
    echo "Duplicate Request IDs found **across DECISION files**:"
    echo "$duplicates_across_files" | awk '{print "Request id", $2, "repeats", $1, "times"}'
    exit 2
else
    echo $'\n'
    echo "No duplicate Request IDs found across DECISION files."
fi
