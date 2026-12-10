from pathlib import Path
import hashlib
import importlib.util
import json
import sys
import threading

class Resident:
    def __init__(self, root):
        import numpy as np
        self.owner = threading.get_ident()
        root = Path(root)
        cfg = json.loads((root/'job.json').read_bytes())
        cfg.update(bounded=False, mediaMode='live', liveCoordinator=True)
        self.base = cfg
        directory = root/'warm-standby'
        sys.path.insert(0,cfg['moduleDir'])
        spec = importlib.util.spec_from_file_location('resident_fastslow_camera',directory/'fastslow_camera.py')
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        self.digest = hashlib.sha256(Path(spec.origin).read_bytes()).digest()
        self.camera = mod.CameraDetector(cfg)
        session = self.camera.session
        self.sid = id(session)
        session.run(None, {self.camera.input:np.zeros((1,3,*self.camera.size),dtype=np.float32)})

    def activate(self, config):
        cfg = json.loads(config)
        for key, default in [('python',None),('cameraDetectorModel',None),('cameraDetectorSha256',None),
                             ('frames',None),('cameraDetectorThreads',4),('cameraConfidence',0.40),
                             ('cameraNmsIou',0.45),('mediaMode',None),('bounded',True),('liveCoordinator',False)]:
            if self.base.get(key,default) != cfg.get(key,default):
                raise ValueError('Resident detector configuration mismatch: '+key)
        if hashlib.sha256((Path(cfg['moduleDir'])/'fastslow_camera.py').read_bytes()).digest()!=self.digest:
            raise ValueError('Resident module changed')
        self.check()
        self.camera.recent.clear()
        cache=cfg.get('liveMotionCacheDirectory')
        self.camera.motion_boxes=Path(cache).resolve(strict=True) if cache else None

    def check(self):
        if threading.get_ident()!=self.owner or id(self.camera.session)!=self.sid:
            raise RuntimeError('Detector owner or session changed')

    def infer(self, frame):
        self.check()
        return self.camera.infer(frame)

    def release(self):
        self.check()
        self.camera.recent.clear()
        self.camera.motion_boxes=None
