"""One photo per ordered report using llama.cpp's in-process mtmd library."""
import ctypes
import hashlib
import io
import re
from contextlib import ExitStack
from pathlib import Path

from marine_native import BatchDecoder, digest, encode, file_digest, prompt_tokens


class PhotoDecoder(BatchDecoder):
    def __init__(self, config):
        if config["batchSlots"] != 1:
            raise ValueError("The ordered photo report requires a single active sequence")
        from llama_cpp import mtmd_cpp as mtmd
        self.mtmd = mtmd
        self.photos = Path(config["photoDirectory"])
        self.edge = int(config["photoMaxEdge"])
        projector = config["mmproj"]
        if self.edge < 28 or file_digest(projector) != config["mmprojSha256"]:
            raise ValueError("Invalid vision configuration or projector checksum")
        super().__init__(config)
        try:
            params = mtmd.mtmd_context_params_default()
            params.use_gpu = True
            params.n_threads = config.get("cpuThreads", 2)
            self.encoder = mtmd.mtmd_init_from_file(projector.encode(), self.model.model, params)
            if not self.encoder:
                raise RuntimeError("Vision encoder failed to load")
            self.resources.callback(mtmd.mtmd_free, self.encoder)
            if not mtmd.mtmd_support_vision(self.encoder):
                raise RuntimeError("Projector does not support images")
            lib = mtmd._libmtmd
            self.chunk_positions = lib.mtmd_input_chunk_get_n_pos
            self.chunk_positions.argtypes = [ctypes.c_void_p]
            self.chunk_positions.restype = self.api.llama_pos
            self.format = digest(encode([self.format,config["mmprojSha256"],self.edge,"rgb-lanczos-v1"]).encode())
            self.frame = self.resources.enter_context(ExitStack())
        except BaseException:
            self.resources.close()
            raise

    def _prompt(self, request):
        from PIL import Image
        mtmd = self.mtmd
        photo = request["photo"]
        sha = photo["sha256"]
        if not re.fullmatch("[0-9a-f]{64}",sha) or photo["eventId"] != request["imageId"]:
            raise ValueError("Photo identity mismatch")
        data = (self.photos / (sha + ".png")).read_bytes()
        if hashlib.sha256(data).hexdigest() != sha:
            raise ValueError("Original photo checksum mismatch")
        self.frame.close()
        with Image.open(io.BytesIO(data)) as src:
            image = src.convert("RGB")
        original = list(image.size)
        image.thumbnail((self.edge,self.edge),Image.Resampling.LANCZOS)
        rgb = image.tobytes()
        pixel_buffer = (ctypes.c_uint8 * len(rgb)).from_buffer_copy(rgb)
        bitmap = mtmd.mtmd_bitmap_init(*image.size, pixel_buffer)
        if not bitmap:
            raise RuntimeError("mtmd could not create an RGB bitmap")
        self.frame.callback(mtmd.mtmd_bitmap_free,bitmap)
        chunks = mtmd.mtmd_input_chunks_init()
        if not chunks:
            raise RuntimeError("mtmd could not create input chunks")
        self.frame.callback(mtmd.mtmd_input_chunks_free,chunks)
        marker = mtmd.mtmd_default_marker()
        inp = mtmd.mtmd_input_text(marker,False,True)
        bitmaps = (mtmd.mtmd_bitmap_p_ctypes * 1)(bitmap)
        if mtmd.mtmd_tokenize(self.encoder,chunks,ctypes.byref(inp),bitmaps,1):
            raise RuntimeError("mtmd could not tokenize the photo")
        head,tail = prompt_tokens(self.model.tokenize,request,split_user=True)
        self.image_chunk = None
        for i in range(mtmd.mtmd_input_chunks_size(chunks)):
            chunk = mtmd.mtmd_input_chunks_get(chunks,i)
            kind = mtmd.mtmd_input_chunk_get_type(chunk)
            if kind == mtmd.MTMD_INPUT_CHUNK_TYPE_TEXT:
                size = ctypes.c_size_t()
                ptr = mtmd.mtmd_input_chunk_get_tokens_text(chunk,ctypes.byref(size))
                head.extend(ptr[j] for j in range(size.value))
            elif kind == mtmd.MTMD_INPUT_CHUNK_TYPE_IMAGE and self.image_chunk is None:
                self.image_chunk = chunk
                self.image_start = len(head)
                self.image_tokens = mtmd.mtmd_input_chunk_get_n_tokens(chunk)
                self.image_span = self.chunk_positions(chunk)
                if not (0 < self.image_span <= self.image_tokens):
                    raise RuntimeError("Invalid image positions")
                # These positions identify an embedding in the checkpoint digest.
                # _prefill submits the corresponding image chunk to the native encoder.
                head.extend([-1-int(sha,16)] * self.image_span)
            else:
                raise ValueError("Expected one image")
        if self.image_chunk is None:
            raise ValueError("Missing image chunk")
        self.evidence = dict(photoSha256=sha, sourceSize=original, inputSize=list(image.size),
                             visualTokens=self.image_tokens, visualPositions=self.image_span,
                             inputPixelSha256=digest(rgb),encoder="llama.cpp/mtmd",source="checkpoint")
        ids = head + tail
        if len(ids) + self.image_tokens - self.image_span + self.limit > self.context:
            raise ValueError("Photo, prompt and generation exceed context")
        return ids

    def _reuse_limit(self, prompt):
        return self.image_start

    def _prefill(self, seq):
        while seq.pos < len(seq.ids)-1:
            if seq.pos == self.image_start:
                new_pos = self.api.llama_pos()
                rc = self.mtmd.mtmd_helper_eval_chunk_single(
                    self.encoder,self.ctx.ctx,self.image_chunk,seq.pos,seq.slot,self.width,
                    False,ctypes.byref(new_pos))
                if rc != 0 or new_pos.value != seq.pos + self.image_span:
                    raise RuntimeError(f"Failed visual prefill rc={rc}, position={new_pos.value}")
                seq.pos = new_pos.value
                self.evidence["source"] = "photo"
                print(f"photo_encoded phase={seq.phase_id} sha={self.evidence['photoSha256']} "
                      f"tokens={self.image_tokens} positions={self.image_span}",flush=True)
            else:
                end = min(seq.pos+self.width,len(seq.ids)-1)
                if seq.pos < self.image_start:
                    end = min(end,self.image_start)
                if self.image_start < seq.pos < self.image_start+self.image_span:
                    raise RuntimeError("Incomplete image embedding prefix")
                self._decode([(seq,i,False) for i in range(seq.pos,end)])
                seq.pos = end

    def _completed(self, result):
        result["visualInput"] = dict(self.evidence)
