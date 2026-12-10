#!/bin/bash
set -euo pipefail
cd /opt/716-fa/detector
export DETECT_MODE=${DETECT_MODE:-denglin}
case "$DETECT_MODE" in
    denglin)
        set +u; source /usr/local/dl/sdk/env.sh >/dev/null 2>&1; set -u
        python=/opt/716-fa/denglin-venv/bin/python
        default_model=/opt/716-fa/detector/models/maritime_yolo11n_640_a2.slz
        ;;
    onnx)
        python=/opt/716-fa/rknn-venv/bin/python
        default_model=/opt/716-fa/detector/models/maritime_yolo11n_640_a2.onnx
        ;;
    *) echo "Unsupported DETECT_MODE=$DETECT_MODE (expected denglin or onnx)" >&2; exit 2 ;;
esac
export DETECT_MODEL=${DETECT_MODEL:-$default_model}
export DETECT_IMGSZ=${DETECT_IMGSZ:-${DETECT_INPUT_SIZE:-640}} DETECT_CONF=${DETECT_CONF:-0.35} DETECT_NMS_IOU=${DETECT_NMS_IOU:-0.45}
export ORT_THREADS=${ORT_THREADS:-4} OPENBLAS_NUM_THREADS=${OPENBLAS_NUM_THREADS:-1}
export DETECT_HOST=${DETECT_HOST:-0.0.0.0} DETECT_PORT=${DETECT_PORT:-18080} DETECT_CACHE=${DETECT_CACHE:-0}
exec "$python" -B -u "${DETECT_SERVER:-/opt/716-fa/detector/detect_server.py}"
