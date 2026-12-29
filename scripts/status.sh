#!/usr/bin/env bash
# Show what each server of "make cluster" thinks:  make status
for id in 1 2 3; do
    curl -s --max-time 1 http://localhost:810$id/status || echo "{\"id\":$id,\"state\":\"down\"}"
done
