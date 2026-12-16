"""Compare vessel crops referenced by local frame paths."""
import base64
from functools import lru_cache
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import math
import os
import re
import sys
from threading import BoundedSemaphore, Lock
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener, urlopen
from uuid import uuid4

import numpy as np
from PIL import Image, ImageDraw, ImageFilter

BACKEND = os.getenv('VISUAL_MODE', os.getenv('VISUAL_BACKEND', 'local_multicue'))
ROOT = Path(os.environ['VISUAL_FRAME_ROOT']).resolve() if os.getenv('VISUAL_FRAME_ROOT') else None
HTTP_PREFIX = os.getenv('VISUAL_HTTP_PREFIX', 'http://192.168.225.53:18090/')
HTTP_TIMEOUT = float(os.getenv('VISUAL_HTTP_TIMEOUT', '3.0'))
HTTP_RELAY = os.getenv('VISUAL_HTTP_RELAY')
_HTTP_DIRECT = build_opener(ProxyHandler({})) if HTTP_RELAY else None
if HTTP_RELAY:
    relay = urlsplit(HTTP_RELAY)
    if (relay.scheme != 'http' or relay.hostname != '127.0.0.1' or not relay.port
            or relay.path != '/' or relay.username or relay.query or relay.fragment):
        raise ValueError('VISUAL_HTTP_RELAY must be a loopback HTTP URL with a port')
HTTP_MAX_BYTES = 8 * 1024 * 1024
_HTTP_CACHE_LIMIT = 32 * 1024 * 1024
_http_cache = OrderedDict()
_http_cache_size = 0
_http_cache_lock = Lock()
_frame_fetch_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix='visual-frame')


def fetch_frame(url):
    global _http_cache_size
    with _http_cache_lock:
        cached = _http_cache.get(url)
        if cached is not None:
            _http_cache.move_to_end(url)
            return cached
    if not HTTP_PREFIX.startswith('http://') or not url.startswith(HTTP_PREFIX):
        raise ValueError('frame URL outside VISUAL_HTTP_PREFIX')
    target = HTTP_RELAY + url[len(HTTP_PREFIX):] if HTTP_RELAY else url
    request = Request(target, headers={'Accept': 'image/jpeg'})
    open_frame = _HTTP_DIRECT.open if _HTTP_DIRECT else urlopen
    with open_frame(request, timeout=HTTP_TIMEOUT) as response:
        if response.status != 200:
            raise ValueError('frame server returned non-200')
        data = response.read(HTTP_MAX_BYTES + 1)
    if not data or len(data) > HTTP_MAX_BYTES:
        raise ValueError('frame exceeds size limit')
    with _http_cache_lock:
        if url not in _http_cache:
            _http_cache[url] = data
            _http_cache_size += len(data)
        _http_cache.move_to_end(url)
        while _http_cache_size > _HTTP_CACHE_LIMIT and _http_cache:
            _, evicted = _http_cache.popitem(last=False)
            _http_cache_size -= len(evicted)
        return _http_cache.get(url, data)


class FrameNotFound(FileNotFoundError):
    pass


def roi(spec):
    ref = spec['frame_ref']
    box = tuple(float(x) for x in spec['bbox'])
    if len(box) != 4 or not all(map(math.isfinite, box)):
        raise ValueError('invalid bbox')
    if isinstance(ref, str) and ref.startswith('http://'):
        if not ref.startswith(HTTP_PREFIX):
            raise ValueError('frame URL outside VISUAL_HTTP_PREFIX')
        data = fetch_frame(ref)
        return ('http', ref, data), box, len(data), len(data)
    path = Path(ref).resolve(strict=False)
    if ROOT and not path.is_relative_to(ROOT):
        raise ValueError('frame outside VISUAL_FRAME_ROOT')
    if not path.is_file():
        raise FrameNotFound(str(path))
    if path.suffix.lower() not in {'.jpg', '.jpeg', '.png', '.webp'}:
        raise ValueError('unsupported image')
    stat = path.stat()
    return ('file', str(path)), box, stat.st_mtime_ns, stat.st_size


def crop(source, box):
    kind = source[0]
    value = source[2] if kind == 'http' else source[1]
    stream = BytesIO(value) if kind == 'http' else value
    with Image.open(stream) as frame:
        w, h = frame.size
        x1, y1, x2, y2 = box
        left, top = max(0, math.floor(x1)), max(0, math.floor(y1))
        right, bottom = min(w, math.ceil(x2)), min(h, math.ceil(y2))
        bw, bh = right - left, bottom - top
        if min(bw, bh) < 3:
            raise ValueError('empty or too small bbox')
        return frame.crop((left, top, right, bottom)).convert('RGB'), (math.log(bw / bh), math.log(bw * bh / (w * h)))


def unit(v):
    return v / max(1e-9, np.linalg.norm(v))


@lru_cache(maxsize=4096)
def features(path, box, mtime, size):
    image, geometry = crop(path, box)
    hsv = np.asarray(image.resize((64, 64), Image.Resampling.BILINEAR).convert('HSV'), dtype=np.float32) / 255
    value = hsv[:, :, 2]
    low, high = np.percentile(value, [5, 95])
    value = np.clip((value - low) / max(high - low, .15), 0, 1)
    hue = np.minimum(11, (hsv[:, :, 0] * 12).astype(int))
    sat = np.minimum(3, (hsv[:, :, 1] * 4).astype(int))
    hue[sat == 0] = 0
    color_bins = (hue * 4 + sat) * 4 + np.minimum(3, (value * 4).astype(int))
    dy, dx = np.gradient(value)
    direction = np.minimum(8, (np.mod(np.arctan2(dy, dx), np.pi) * (9 / np.pi)).astype(int))
    magnitude = np.hypot(dx, dy)
    cells = [np.s_[:, :]] + [np.s_[y:y+32, x:x+32] for y in (0, 32) for x in (0, 32)]
    color = [np.sqrt(np.bincount(color_bins[c].ravel(), minlength=192) / color_bins[c].size) for c in cells]
    hog = [unit(np.bincount(direction[c].ravel(), weights=magnitude[c].ravel(), minlength=9)) for c in cells]
    return unit(np.concatenate(color)), unit(np.concatenate(hog)), geometry


def similarity(query, candidate):
    qa, qh, (qr, qs) = query
    ca, ch, (cr, cs) = candidate
    geometry = math.exp(-.50 * abs(qr - cr) - .16 * abs(qs - cs))
    return float(np.clip(.55 * (qa @ ca) + .30 * (qh @ ch) + .15 * geometry, 0, 1))


def encoded_image(image):
    stream = BytesIO()
    image.save(stream, format='JPEG', quality=85)
    data = base64.b64encode(stream.getvalue()).decode('ascii')
    return {'type': 'image_url', 'image_url': {'url': 'data:image/jpeg;base64,' + data}}


def image_part(key):
    image, _ = crop(*key[:2])
    image.thumbnail((384, 384))
    return encoded_image(image)


def comparison_panel(query, candidate):
    left, _ = crop(*query[:2])
    right, _ = crop(*candidate[:2])
    for image in (left, right):
        image.thumbnail((168, 168), Image.Resampling.LANCZOS)
    height = max(left.height, right.height)
    gutter = 12
    panel = Image.new('RGB', (left.width + gutter + right.width, height), (97, 97, 97))
    panel.paste(left, (0, (height - left.height) // 2))
    panel.paste(right, (left.width + gutter, (height - right.height) // 2))
    return encoded_image(panel)


def parse_vlm_scores(content, count):
    if not isinstance(content, str):
        raise ValueError('VLM content must be text')
    text = re.sub(r'```(?:json\b)?', '', content, flags=re.IGNORECASE).strip()
    decoder = json.JSONDecoder()
    offset = 0
    while opening := re.search(r'[\[{]', text[offset:]):
        offset += opening.start()
        try:
            value, offset = decoder.raw_decode(text, offset)
        except ValueError:
            offset += 1
            continue
        if isinstance(value, dict):
            if 'scores' in value:
                value = value['scores']
            elif count == 1:
                value = [value.get('similarity', value.get('score'))]
        if not isinstance(value, list) or len(value) != count:
            continue
        try:
            scores = [float(score) for score in value]
        except (ValueError, TypeError, OverflowError):
            continue
        if all(map(math.isfinite, scores)):
            return [max(0.0, min(1.0, score)) for score in scores]
    raise ValueError('invalid VLM scores')


def vlm_scores(query, candidates, payload):
    count = len(candidates)
    rubric = ('Compare the first vessel crop with each following crop using hull shape, paint and structure. '
              'Account for viewpoint and lighting changes. Score each match independently on the full zero-to-one '
              'scale, from clearly different to strongly supported same vessel. Lower the score when identifying '
              'features are obscured or disagree. Return only a JSON object with no explanation. ')
    if count == 1:
        text = rubric + 'Use the key "similarity" with one numeric score.'
    else:
        text = rubric + f'Use the key "scores" with exactly {count} numeric scores in candidate order.'
    content = [{'type': 'text', 'text': text}, image_part(query), *(image_part(c) for c in candidates)]
    model = os.getenv('VISUAL_VLM_MODEL') or os.getenv('VLM_MODEL') or 'qwen2.5vl:7b'
    body = {'model': model, 'messages': [{'role': 'user', 'content': content}],
            'temperature': 0, 'max_tokens': max(64, count * 16 + 24), 'response_format': {'type': 'json_object'}}
    url = (os.getenv('VISUAL_VLM_URL') or os.getenv('VLM_API_URL')
           or 'http://127.0.0.1:18191/v1/chat/completions')
    headers = {'Content-Type': 'application/json'}
    if os.getenv('VISUAL_VLM_KEY'):
        headers['Authorization'] = 'Bearer ' + os.environ['VISUAL_VLM_KEY']
    start = perf_counter()
    raw = embedded_completion(body, float(os.getenv('VISUAL_VLM_TIMEOUT', '25.0')), payload).decode('utf8')
    content = raw
    try:
        content = json.loads(raw)['choices'][0]['message']['content']
        scores = parse_vlm_scores(content, len(candidates))
    except (ValueError, KeyError, TypeError, IndexError):
        sample = content if isinstance(content, str) else repr(content)
        print('VLM response parse error:', repr(sample[:200]), file=sys.stderr, flush=True)
        raise
    return scores, round((perf_counter() - start) * 1000, 3), model


def unavailable(status):
    return dict(status=status, candidates=[], top1_id=None, top1_score=None, margin=None)


def laplacian_variance(gray):
    center = gray[1:-1, 1:-1]
    laplacian = gray[:-2, 1:-1] + gray[2:, 1:-1] + gray[1:-1, :-2] + gray[1:-1, 2:] - 4 * center
    return float(laplacian.var())


def quality_vector(spec, key):
    confidence = spec.get('detection_confidence')
    confidence = None if confidence is None else float(confidence)
    if confidence is not None and (not math.isfinite(confidence) or not 0 <= confidence <= 1):
        raise ValueError('invalid detection confidence')
    return _quality_vector(key, confidence)


@lru_cache(maxsize=1024)
def _quality_vector(key, confidence):
    source, box, _, _ = key
    stream = BytesIO(source[2]) if source[0] == 'http' else source[1]
    with Image.open(stream) as frame:
        w, h = frame.size
    x1, y1, x2, y2 = box
    raw_area = max(1., (x2 - x1) * (y2 - y1))
    width = max(0., min(w, x2) - max(0., x1))
    height = max(0., min(h, y2) - max(0., y1))
    clipped = max(0., 1. - width * height / raw_area)
    # For an already clamped detector box, missing body area is unobservable.
    edge_sides = sum((x1 <= 1, y1 <= 1, x2 >= w - 1, y2 >= h - 1))
    border = max(clipped, min(1., .25 * edge_sides))
    image, _ = crop(source, box)
    luminance = image.convert('L')
    gray = np.asarray(luminance, dtype=np.float32)
    sharpness = laplacian_variance(gray)
    blurred = np.asarray(luminance.filter(ImageFilter.GaussianBlur(1.25)), dtype=np.float32)
    relative_edge_energy = sharpness / max(1., laplacian_variance(blurred))
    dark, bright = float(np.mean(gray <= 16)), float(np.mean(gray >= 239))
    low, high = np.percentile(gray, [10, 90])
    contrast = float((high - low) / 255)
    normalized_sharpness = math.sqrt(sharpness) / max(24., high - low)
    area = width * height
    horizontal_edge = x1 <= 1 or x2 >= w - 1
    visible_depth = width if horizontal_edge else height
    edge = next((name for name, hit in (('left', x1 <= 1), ('right', x2 >= w - 1),
                                      ('top', y1 <= 1), ('bottom', y2 >= h - 1)) if hit), None)
    intact_edge = (edge_sides == 1 and clipped <= .02 and visible_depth >= 42
                   and min(width, height) >= 18 and area >= 1200
                   and sharpness >= 8 and contrast >= .045 and relative_edge_energy >= 2.75)
    flags = []
    if border >= .20 and not intact_edge:
        flags.append('border_truncation')
    if area < 144 or min(width, height) < 8 or max(width, height) < 16:
        flags.append('small_subject')
    # The train blur control (1.25 px defocus) lost high-frequency energy even at normal exposure.
    if sharpness < 2 or relative_edge_energy < 2.5 or normalized_sharpness < .035:
        flags.append('blur')
    if dark + bright > .65 or contrast < .025:
        flags.append('poor_exposure_or_contrast')
    if confidence is not None and confidence < .30:
        flags.append('low_detector_confidence')
    quality = (min(1., sharpness / 100.) * min(1., area / 256.) * (1. - border)
               * (1. - dark - bright) * min(1., contrast / .20))
    return dict(status='ok', effective_subject_area_px=area, crop_area_px=image.width * image.height,
                visible_width_px=width, visible_height_px=height,
                clipped_area_fraction=clipped, border_truncation=border, edge_sides=edge_sides,
                single_edge_usable=intact_edge, visible_edge=edge if intact_edge else None,
                sharpness=sharpness, relative_edge_energy=relative_edge_energy,
                normalized_sharpness=normalized_sharpness, blur=1. / max(1., relative_edge_energy), dark_fraction=dark,
                bright_fraction=bright, contrast=contrast, detection_confidence=confidence,
                feature_quality=quality, quality_flags=flags, usable=not flags)


def crop_quality(payload):
    return quality_vector(payload, roi(payload))


def pair_evidence(pair):
    q, c = pair['query'], pair['candidate']
    query, candidate = roi(q), roi(c)
    qq, cq = quality_vector(q, query), quality_vector(c, candidate)
    qa, ca = qq['effective_subject_area_px'], cq['effective_subject_area_px']
    scale = abs(math.log(max(qa, 1) / max(ca, 1)))
    qb, cb = query[1], candidate[1]
    aspect = abs(math.log((qb[2]-qb[0]) / (qb[3]-qb[1])) - math.log((cb[2]-cb[0]) / (cb[3]-cb[1])))
    angles = q.get('view_angle_deg'), c.get('view_angle_deg')
    angle = abs((angles[0] - angles[1] + 180) % 360 - 180) if None not in angles else None
    failures = []
    for side, quality in [('query', qq), ('candidate', cq)]:
        failures.extend(side + ':' + flag for flag in quality['quality_flags'])
    partial_edge = qq['single_edge_usable'] or cq['single_edge_usable']
    if scale > math.log(6):
        failures.append('pair:scale')
    if aspect > math.log(3.4 if partial_edge else 2.4):
        failures.append('pair:aspect')
    if angle is not None and angle > 65:
        failures.append('pair:view_angle')
    usable = not failures
    score, aligned = None, False
    if usable:
        score = similarity(features(*query), features(*candidate))
        if pair.get('partial_alignment') and bool(qq['visible_edge']) != bool(cq['visible_edge']):
            cropped, whole = (query, candidate) if qq['visible_edge'] else (candidate, query)
            cropped_q, whole_q = (qq, cq) if qq['visible_edge'] else (cq, qq)
            partial = aligned_edge_similarity(cropped, whole, cropped_q, whole_q)
            if partial is not None:
                score = .15 * score + .85 * partial
                aligned = True
    return dict(pair_id=pair['pair_id'], query_quality=qq, candidate_quality=cq,
                log_scale_difference=scale, log_aspect_difference=aspect, view_angle_difference_deg=angle,
                usable=usable, rejection_reasons=failures,
                local_similarity=score, edge_aligned=aligned)


def aligned_edge_similarity(cropped, whole, cropped_q, whole_q):
    edge = cropped_q['visible_edge']
    horizontal = edge in ('left', 'right')
    axis, cross = ('visible_width_px', 'visible_height_px') if horizontal else ('visible_height_px', 'visible_width_px')
    scale = cropped_q[cross] / whole_q[cross]
    visible_fraction = cropped_q[axis] / (whole_q[axis] * scale)
    if not .45 <= scale <= 2.2 or not .30 <= visible_fraction <= .80:
        return None
    x1, y1, x2, y2 = whole[1]
    if edge == 'left':
        x1 = x2 - (x2 - x1) * visible_fraction
    elif edge == 'right':
        x2 = x1 + (x2 - x1) * visible_fraction
    elif edge == 'top':
        y1 = y2 - (y2 - y1) * visible_fraction
    else:
        y2 = y1 + (y2 - y1) * visible_fraction
    return similarity(features(*cropped), features(whole[0], (x1, y1, x2, y2), *whole[2:]))


def prefetch_frames(crops):
    if not HTTP_PREFIX.startswith('http://'):
        return set()
    refs = dict.fromkeys(crop['frame_ref'] for crop in crops
                        if isinstance(crop, dict) and isinstance(crop.get('frame_ref'), str)
                        and crop['frame_ref'].startswith(HTTP_PREFIX))
    fetches = {ref: _frame_fetch_pool.submit(fetch_frame, ref) for ref in refs}
    unavailable_frames = set()
    for ref, future in fetches.items():
        try:
            future.result()
        except (OSError, ValueError):
            unavailable_frames.add(ref)
    return unavailable_frames


def local_evidence(payload):
    pairs = payload['pairs']
    if not isinstance(pairs, list) or not 1 <= len(pairs) <= 24:
        raise ValueError('expected 1 to 24 representative pairs')
    unavailable_frames = prefetch_frames(
        crop for pair in pairs if isinstance(pair, dict) for crop in (pair.get('query'), pair.get('candidate')))
    evidence = []
    for pair in pairs:
        try:
            if any(pair[side].get('frame_ref') in unavailable_frames for side in ('query', 'candidate')):
                raise ValueError('frame fetch failed')
            evidence.append(pair_evidence(dict(pair, partial_alignment=payload.get('partial_alignment') is True)))
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            evidence.append(dict(pair_id=pair['pair_id'], usable=False, reason='crop_unavailable'))
    return dict(status='ok', pairs=evidence)


def gallery_evidence(payload):
    refs = payload['crops']
    if not isinstance(refs, list) or len(refs) > 64:
        raise ValueError('too many gallery crops')
    query_id = payload['query_id']
    unavailable_frames = prefetch_frames(refs)
    frames = {}
    for ref in refs:
        try:
            if ref.get('frame_ref') in unavailable_frames:
                continue
            key = roi(ref)
            quality = quality_vector(ref, key)
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            continue
        if quality['usable']:
            frames.setdefault(ref['owner'], []).append((ref, quality))
    results = []
    for owner, candidates in frames.items():
        if owner == query_id:
            continue
        choices = []
        for q, qq in frames.get(query_id, ()):
            for c, cq in candidates:
                aspect = abs(math.log((qq['visible_width_px'] / qq['visible_height_px']) /
                                      (cq['visible_width_px'] / cq['visible_height_px'])))
                scale = abs(math.log(qq['effective_subject_area_px'] / cq['effective_subject_area_px']))
                partial_edge = qq['single_edge_usable'] or cq['single_edge_usable']
                if scale > math.log(6) or aspect > math.log(3.4 if partial_edge else 2.4):
                    continue
                quality = min(qq['feature_quality'], cq['feature_quality'])
                choices.append((quality / (1 + .20 * aspect + .10 * scale), q, c))
        query_used, candidate_used = [], []
        for _, q, c in sorted(choices, key=lambda row: row[0], reverse=True):
            qt, ct = q['event_time_us'], c['event_time_us']
            if (any(abs(qt - t) < 40_000 for t in query_used)
                    or any(abs(ct - t) < 70_000 for t in candidate_used)):
                continue
            row = pair_evidence(dict(pair_id=f'gallery/{len(results)}', query=q, candidate=c,
                                     partial_alignment=payload.get('partial_alignment') is True))
            row.update(query_id=q['track_id'], candidate_id=c['track_id'])
            results.append(row)
            query_used.append(qt)
            candidate_used.append(ct)
            if len(query_used) == 5:
                break
    return dict(status='ok', pairs=results)

_VLM_SLOT = Lock()
_LIVE_RELINK_SLOTS = BoundedSemaphore(2)  # Same upper bound as FusionConfig.slowConcurrency.
_INSPECTION_SLOT = Lock()

_INSPECTION_VALUES = {
    'verdict': ('vessel', 'non_vessel', 'uncertain'),
    'vessel_type': ('motorboat', 'cargo', 'passenger', 'fishing', 'other', 'unknown'),
    'aspect': ('bow', 'stern', 'side', 'oblique', 'unknown'),
    'visibility': ('clear', 'partial', 'insufficient'),
    'risk_cue': ('visible_wake', 'occluded', 'none', 'unknown'),
}


def inspection_images(spec):
    """Return the measured crop and its original scene, never an extrapolated box."""
    source, box, *_ = roi(spec)
    patch, _ = crop(source, box)
    patch.thumbnail((384, 384))
    with Image.open(BytesIO(source[2]) if source[0] == 'http' else source[1]) as src:
        context = src.convert('RGB')
    original = context.size
    context.thumbnail((768, 432))
    marked = [round(v * context.size[i % 2] / original[i % 2]) for i, v in enumerate(box)]
    ImageDraw.Draw(context).rectangle(marked, outline=(255, 225, 0), width=2)
    return [encoded_image(patch), encoded_image(context)]


def inspect_vessel(payload):
    start = perf_counter()
    meta = payload['live_review']
    reason = meta['reason']
    if reason not in {'near_50m', 'cross_modal_conflict', 'vision_only', 'radar_only'}:
        raise ValueError('unknown inspection reason')
    model = os.getenv('VISUAL_VLM_MODEL') or os.getenv('VLM_MODEL') or 'qwen2.5vl:7b'
    if BACKEND not in {'openai_vlm', 'vlm_hybrid'} or payload.get('model_version') != model:
        return dict(status='model_unavailable')
    timeout = min(8., max(0., float(payload['budget_ms']) / 1000))
    if timeout <= 0 or not _INSPECTION_SLOT.acquire(blocking=False):
        return dict(status='inspection_busy')
    try:
        # Keep the identity comparator available. This endpoint never issues a
        # merge, suppression or navigation command, even on a confident verdict.
        rubric = ('Inspect the measured crop and the same target outlined in yellow in the full scene. '
                  'Decide whether it is a vessel or clutter and assess the visible evidence, vessel type, '
                  'aspect and visible risk cue. Confidence is for that visual verdict only. '
                  'If details are insufficient, choose uncertain and unknown. Do not infer motion, '
                  'identity, safe distance or radar reliability from one image. Return compact JSON.')
        if reason == 'radar_only':
            rubric += ' This is the most recent earlier visual observation, not a current detection.'
        properties = {k: {'enum': list(v)} for k, v in _INSPECTION_VALUES.items()}
        properties['confidence'] = {'type': 'number', 'minimum': 0, 'maximum': 1}
        schema = dict(type='object', properties=properties, required=list(properties), additionalProperties=False)
        content = [{'type': 'text', 'text': rubric}, *inspection_images(payload['query'])]
        body = dict(model=model, messages=[dict(role='user', content=content)], temperature=0, max_tokens=96,
                    response_format=dict(type='json_schema', json_schema=dict(
                        name='vessel_inspection', strict=True, schema=schema)))
        remaining = timeout - (perf_counter() - start)
        if remaining <= 0:
            return dict(status='timeout')
        raw = embedded_completion(body, remaining, payload)
        item = json.loads(json.loads(raw)['choices'][0]['message']['content'], object_pairs_hook=unique_keys)
        if (not isinstance(item, dict) or set(item) != set(properties)
                or any(item[k] not in choices for k, choices in _INSPECTION_VALUES.items())
                or type(item['confidence']) not in (int, float) or not 0 <= item['confidence'] <= 1):
            raise ValueError('invalid vessel inspection')
        return item
    except TimeoutError:
        return dict(status='timeout')
    finally:
        _INSPECTION_SLOT.release()
VERDICTS = {'support', 'contradict', 'uninformative'}
REASONS = ('matching_visible_features', 'conflicting_visible_features',
           'insufficient_visible_detail', 'viewpoint_or_lighting_change', 'crop_quality_limits')
CUES = {'hull_shape', 'paint_pattern', 'superstructure', 'markings', 'deck_layout'}
FLAGS = {'border_truncation', 'blur', 'small_subject', 'poor_exposure_or_contrast',
         'view_change', 'occluded', 'low_detector_confidence'}


def uninformative(reason, query_frame, candidate_frame):
    return dict(verdict='uninformative', confidence=None, visible_cues=[], quality_flags=[],
                reason=reason, query_frame=query_frame, candidate_frame=candidate_frame)


def unique_keys(items):
    result = {}
    for name, value in items:
        if name in result:
            raise ValueError('duplicate JSON property')
        result[name] = value
    return result


def parse_vlm_verdict(content, query_frame, candidate_frame):
    try:
        if not isinstance(content, str) or len(content) > 4096:
            raise ValueError('invalid response')
        fence = chr(96) * 3
        text = content.strip()
        if text.startswith(fence) and text.endswith(fence):
            text = text[3:-3].removeprefix('json').strip()
        value = json.loads(text, object_pairs_hook=unique_keys)
        fields = {'verdict', 'confidence', 'visible_cues', 'quality_flags', 'reason',
                  'query_frame', 'candidate_frame'}
        if not isinstance(value, dict) or not fields <= value.keys():
            return uninformative('legacy_or_incomplete_response', query_frame, candidate_frame)
        if (set(value) != fields or value['verdict'] not in VERDICTS or value['query_frame'] != query_frame
                or value['candidate_frame'] != candidate_frame or not isinstance(value['reason'], str)
                or not 0 < len(value['reason']) <= 240):
            raise ValueError('invalid verdict or reference')
        for key, allowed in [('visible_cues', CUES), ('quality_flags', FLAGS)]:
            items = value[key]
            if not isinstance(items, list) or len(items) > len(allowed) or not set(items) <= allowed:
                raise ValueError('invalid cues or flags')
        confidence = value['confidence']
        if confidence is not None or value['verdict'] != 'uninformative':
            if type(confidence) not in {int, float} or not math.isfinite(confidence) or not 0 <= confidence <= 1:
                raise ValueError('invalid confidence')
        if value['verdict'] == 'uninformative':
            value['confidence'] = None
        elif not value['visible_cues']:
            return uninformative('insufficient_visible_cues', query_frame, candidate_frame)
        return value
    except (ValueError, TypeError, OverflowError):
        return uninformative('invalid_structured_response', query_frame, candidate_frame)


def structured_vlm(payload):
    q, c = payload['query'], payload['candidate']
    qid, cid = q['track_id'], c['track_id']
    if BACKEND not in {'openai_vlm', 'vlm_hybrid'}:
        return uninformative('model_disabled', qid, cid)
    start = perf_counter()
    live = payload.get('live_review') or {}
    relink = live.get('reason') == 'occlusion_relink'
    budget = max(0., float(payload['budget_ms']) / 1000)
    # Leave time for transport and the authority's version/lease check.
    timeout = min(8., max(0., budget - .12)) if relink else min(5. if live else 3., budget)
    slot = _LIVE_RELINK_SLOTS if relink else _VLM_SLOT
    request_id = None
    verdict = uninformative('model_or_crop_unavailable', qid, cid)
    raw_content = None
    try:
        if not pair_evidence(dict(pair_id='gate', query=q, candidate=c))['usable']:
            return uninformative('crop_quality_gate', qid, cid)
        rubric = ('Compare left and right vessel crops. Use only visible identity cues. Viewpoint or lighting '
                  'alone cannot contradict identity. If details are missing, choose uninformative with null confidence. '
                  'Return compact JSON and choose one reason code from the schema.')
        content = [{'type': 'text', 'text': rubric}, comparison_panel(roi(q), roi(c))]
        model = os.getenv('VISUAL_VLM_MODEL') or os.getenv('VLM_MODEL') or 'qwen2.5vl:7b'
        if payload.get('model_version') != model:
            return uninformative('model_version_mismatch', qid, cid)
        properties = {
            'verdict': {'enum': sorted(VERDICTS)},
            'confidence': {'type': ['number', 'null'], 'minimum': 0, 'maximum': 1},
            'visible_cues': {'type': 'array', 'maxItems': len(CUES), 'items': {'enum': sorted(CUES)}},
            'quality_flags': {'type': 'array', 'maxItems': len(FLAGS), 'items': {'enum': sorted(FLAGS)}},
            'reason': {'enum': list(REASONS)},
        }
        schema = dict(type='object', properties=properties, required=list(properties), additionalProperties=False)
        body = {'model': model, 'messages': [{'role': 'user', 'content': content}], 'temperature': 0,
                'max_tokens': 96, 'response_format': {'type': 'json_schema', 'json_schema':
                    dict(name='vessel_comparison', strict=True, schema=schema)}}
        url = (os.getenv('VISUAL_VLM_URL') or os.getenv('VLM_API_URL')
               or 'http://127.0.0.1:18191/v1/chat/completions')
        headers = {'Content-Type': 'application/json'}
        if os.getenv('VISUAL_VLM_KEY'):
            headers['Authorization'] = 'Bearer ' + os.environ['VISUAL_VLM_KEY']
        remaining = timeout - (perf_counter() - start)
        if remaining <= 0:
            return uninformative('timeout', qid, cid)
        if not slot.acquire(blocking=False):
            return uninformative('model_busy', qid, cid)
        try:
            request_id = uuid4().hex
            print(json.dumps(dict(event='structured_vlm_request', request_id=request_id, model=model, query_frame=qid,
                                  candidate_frame=cid, budget_ms=remaining * 1000)), flush=True)
            raw = embedded_completion(body, remaining, payload)
        finally:
            slot.release()
        if perf_counter() - start >= timeout:
            verdict = uninformative('timeout', qid, cid)
            return verdict
        content = json.loads(raw)['choices'][0]['message']['content']
        try:
            response = json.loads(content, object_pairs_hook=unique_keys)
            if isinstance(response, dict) and set(response) == set(properties):
                content = json.dumps(dict(response, query_frame=qid, candidate_frame=cid))
        except (ValueError, TypeError):
            pass
        raw_content = str(content)[:2048]
        verdict = parse_vlm_verdict(content, qid, cid)
        return verdict
    except TimeoutError:
        verdict = uninformative('timeout', qid, cid)
        return verdict
    except (OSError, ValueError, TypeError, KeyError, IndexError):
        return verdict
    finally:
        if request_id is not None:
            print(json.dumps(dict(event='structured_vlm_response', request_id=request_id, model=model,
                                  elapsed_ms=(perf_counter() - start) * 1000, query_frame=qid, candidate_frame=cid,
                                  raw_response=raw_content, verdict=verdict['verdict'], reason=verdict['reason'])),
                  flush=True)


def compare(payload):
    items = payload['candidates']
    if not isinstance(items, list) or not 1 <= len(items) <= 32:
        raise ValueError('expected 1 to 32 candidates')
    ids = [item['track_id'] for item in items]
    if any(not isinstance(i, str) or not i for i in ids) or len(set(ids)) != len(ids):
        raise ValueError('invalid or duplicate track_id')
    query, candidates = roi(payload['query']), [roi(item) for item in items]
    local_only = payload.get('local_only') is True
    if local_only or BACKEND in {'local_multicue', 'vlm_hybrid'}:
        q = features(*query)
        multicue = [similarity(q, features(*key)) for key in candidates]
    else:
        multicue = [None] * len(candidates)
    vlm = None
    vlm_latency = 0.0
    vlm_model = None
    vlm_reason = 'not_requested'
    if not local_only and BACKEND in {'openai_vlm', 'vlm_hybrid'}:
        try:
            vlm, vlm_latency, vlm_model = vlm_scores(query, candidates, payload)
            vlm_reason = 'ok'
        except (OSError, ValueError, KeyError, TypeError, IndexError) as exc:
            if BACKEND == 'openai_vlm':
                raise
            vlm_reason = type(exc).__name__
    elif not local_only and BACKEND != 'local_multicue':
        return unavailable('backend_unavailable')
    scores = ([0.5 * a + 0.5 * b for a, b in zip(multicue, vlm)] if vlm is not None else
              multicue if local_only or BACKEND == 'local_multicue' else [x if x is not None else 0.0 for x in multicue])
    ranked_indices = sorted(range(len(ids)), key=lambda i: (-scores[i], ids[i]))
    ranked = [dict(track_id=ids[i], visual_score=scores[i], score=scores[i],
                   multicue_score=multicue[i], vlm_used=vlm is not None, vlm_model=vlm_model,
                   vlm_score=vlm[i] if vlm is not None else None, vlm_latency_ms=vlm_latency,
                   vlm_reason=vlm_reason) for i in ranked_indices]
    top, second = scores[ranked_indices[0]], (scores[ranked_indices[1]] if len(ids) > 1 else 0.0)
    return dict(status='ok', candidates=ranked, top1_id=ranked[0]['track_id'], top1_score=top, margin=top-second)


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body, allow_nan=False).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        self.reply(200 if self.path == '/health' else 404, dict(backend=BACKEND))

    def do_POST(self):
        if self.path not in {'/compare', '/quality', '/evidence/local', '/evidence/vlm', '/evidence/gallery', '/evidence/inspection'}:
            self.reply(404, dict(status='not_found'))
            return
        start, payload, code = perf_counter(), {}, 200
        try:
            self.connection.settimeout(2)
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 128 * 1024:
                raise ValueError('invalid body length')
            payload = json.loads(self.rfile.read(length))
            if isinstance(payload, dict) and self.headers.get('X-Desktop-Review'):
                payload['_review'] = self.headers['X-Desktop-Review']
            result = {'/quality': crop_quality, '/compare': compare, '/evidence/local': local_evidence,
                      '/evidence/inspection': inspect_vessel,
                      '/evidence/vlm': structured_vlm, '/evidence/gallery': gallery_evidence}[self.path](payload)
        except FrameNotFound as exc:
            print(f"/compare: {exc!r}", file=sys.stderr, flush=True)
            code, result = 404, unavailable('frame_not_found')
        except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
            print(f"/compare: {exc!r}", file=sys.stderr, flush=True)
            code = 200 if BACKEND == 'openai_vlm' else 422
            result = unavailable('evidence_unavailable')
        self.reply(code, dict(result, backend=BACKEND,
                              run_id=payload.get('run_id') if isinstance(payload, dict) else None,
                              inference_ms=round((perf_counter() - start) * 1000, 3)))


if __name__ == '__main__':
    if BACKEND not in {'local_multicue', 'openai_vlm', 'vlm_hybrid', 'torch_embed'}:
        raise SystemExit('unsupported VISUAL_BACKEND')
    with ThreadingHTTPServer((os.getenv('VISUAL_HOST', '127.0.0.1'), int(os.getenv('VISUAL_PORT', '18191'))), Handler) as server:
        server.serve_forever()
