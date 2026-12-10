import numpy as np
def _letterbox(image, shape):
    import numpy as np
    from PIL import Image

    h, w = image.shape[:2]; out_h, out_w = shape
    scale = min(out_w / w, out_h / h)
    nw, nh = int(round(w * scale)), int(round(h * scale))
    try:
        import cv2
    except ImportError:
        resized = np.asarray(Image.fromarray(image).resize((nw, nh), Image.Resampling.BILINEAR))
    else:
        resized = cv2.resize(image, (nw, nh), interpolation=cv2.INTER_LINEAR)
    canvas = np.full((out_h, out_w, 3), 114, dtype=np.uint8)
    left, top = (out_w - nw) // 2, (out_h - nh) // 2
    canvas[top:top+nh, left:left+nw] = resized
    return canvas, scale, left, top

def _nms(boxes, threshold):
    if not boxes: return []
    order = sorted(range(len(boxes)), key=lambda i: boxes[i][4], reverse=True)
    keep=[]
    while order:
        i=order.pop(0); keep.append(i); a=boxes[i]
        rest=[]
        for j in order:
            b=boxes[j]
            iw=max(0,min(a[2],b[2])-max(a[0],b[0])); ih=max(0,min(a[3],b[3])-max(a[1],b[1]))
            inter=iw*ih; union=max(1e-9,(a[2]-a[0])*(a[3]-a[1])+(b[2]-b[0])*(b[3]-b[1])-inter)
            if inter/union <= threshold: rest.append(j)
        order=rest
    return [boxes[i] for i in keep]

def decode(output, scale, pad_x, pad_y, width, height):
    import numpy as np

    if isinstance(output, (list, tuple)):
        if len(output) != 1:
            raise ValueError("Expected one decoded YOLO output tensor")
        output = output[0]
    a = np.asarray(output)
    if a.ndim == 3 and a.shape[0] == 1:
        a = a[0]
    if a.ndim != 2 or not ({5, 84} & set(a.shape)):
        raise ValueError(f"Unsupported YOLO output shape: {a.shape}")
    if a.shape[0] in (5, 84):
        a = a.T
    labels = {"0": "boat"} if a.shape[1] == 5 else CLASS_MAP
    classes = np.argmax(a[:, 4:], axis=1)
    confidences = a[np.arange(len(a)), classes + 4]
    result=[]
    for idx in np.flatnonzero(np.isfinite(confidences) & (confidences >= CONF)):
        row = a[idx]
        cls, conf = int(classes[idx]), float(confidences[idx])
        label=labels.get(str(cls))
        if label is None or not np.isfinite(row[:4]).all(): continue
        cx,cy,bw,bh=map(float,row[:4])
        x1=max(0,(cx-bw/2-pad_x)/scale); y1=max(0,(cy-bh/2-pad_y)/scale)
        x2=min(width,(cx+bw/2-pad_x)/scale); y2=min(height,(cy+bh/2-pad_y)/scale)
        if x2>x1 and y2>y1: result.append([x1,y1,x2,y2,conf,cls,label])
    return _nms(result,IOU)[:MAX_DET]
