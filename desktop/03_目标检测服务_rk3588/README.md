# RK3588 Detection Service

Run with Python 3.10+, `pip install -r requirements.txt`, then `python detect_server.py`.
The ONNX model is an unchanged local copy of the Stage 0 model. Its metadata identifies COCO80 and class 8 `boat`; default mapping is configurable using `DETECT_CLASS_MAP`, for example `{"8":"watercraft"}` or `{"0":"watercraft","1":"watercraft","2":"watercraft","3":"watercraft"}`.

`POST /detect` accepts JSON with `frame_ref` (local path) or `image_base64`/`jpeg_base64`, plus optional `event_time_us` and `run_id`. It returns `boxes`, `inference_ms`, `status`, and `backend`. Set `DETECT_BACKEND=rknn` and `MODEL_PATH` to use an RKNN Lite runtime. Optional JSON disk cache is on by default; set `DETECT_CACHE=0` to disable it.
