#!/bin/bash
GPU_SLOTS=$(python3 -c "import yaml; print(yaml.safe_load(open('/app/config.yaml'))['gpu_slots'])")

ray start --address=ray-head:6379 \
  --resources="{\"gpu_slot\": ${GPU_SLOTS}}" \
  --block