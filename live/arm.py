"""Run-local Flink configuration shared by the lab's ARM and GPU processes."""
import json
import os
from pathlib import Path
import shutil
import sys

ROOT = Path('/home/wyh/716-flink')
RUN = Path.cwd().resolve()
assert RUN.parent == ROOT / 'runs'
HOSTS = json.loads((RUN / 'hosts.json').read_bytes())
ACTUAL = dict(gpu='ftcl189', manager='ftcl203', primary='ftcl201', source='ftcl59')
PORTS = dict(jm=42624, blob=42625, rest=17481, kafka=42610, visual=42612,
             frames=42614, s3=42616)


def read(path):
    return json.loads(path.read_bytes())


def settings(common, host, role, rpc=None, data=None):
    hosts = RUN / 'lab-hosts'
    hosts.write_text('127.0.0.1 localhost\n::1 localhost\n' + ''.join(
        f'{address} lab716-{name} {ACTUAL[name]}\n' for name, address in HOSTS.items()))
    conf = dict(common)
    if role == 'manager':
        conf['jobmanager.bind-host'] = HOSTS['manager']
    else:
        conf.update({'taskmanager.host': f'lab716-{host}', 'taskmanager.bind-host': HOSTS[host],
                     'taskmanager.resource-id': role, 'taskmanager.numberOfTaskSlots': 1,
                     'taskmanager.rpc.port': str(rpc), 'taskmanager.data.port': data})
        resource = role.split('-')[0]
        conf.update({'external-resources': resource, f'external-resource.{resource}.amount': 1})
    work = RUN / (role + '-work')
    tmp = RUN / (role + '-tmp')
    work.mkdir(exist_ok=True)
    tmp.mkdir(exist_ok=True)
    key = RUN / 'link.p12'
    password = (RUN / 'link.pin').read_text().strip()
    java_opts = ' '.join(opt for opt in common.get('env.java.opts.all','').split()
                         if opt.startswith(('--add-exports=', '--add-opens=', '-Djava.net.')))
    conf.update({'jobmanager.rpc.address': 'lab716-manager', 'jobmanager.rpc.port': PORTS['jm'],
                 'blob.server.port': str(PORTS['blob']), 'rest.address': '127.0.0.1',
                 'rest.bind-address': '127.0.0.1', 'rest.port': PORTS['rest'],
                 'rest.bind-port': str(PORTS['rest']), 'process.working-dir': str(work),
                 'io.tmp.dirs': str(tmp), 'web.tmpdir': str(tmp), 'web.upload.dir': str(tmp/'web'),
                 'user.artifacts.base-dir': str(tmp/'artifacts'), 's3.endpoint': f"http://127.0.0.1:{PORTS['s3']}",
                 's3.path.style.access': True, 'flink.hadoop.fs.s3a.path.style.access': True,
                 'security.ssl.internal.enabled': True, 'security.ssl.internal.keystore': str(key),
                 'security.ssl.internal.truststore': str(key), 'security.ssl.internal.keystore-type': 'PKCS12',
                 'security.ssl.internal.truststore-type': 'PKCS12', 'security.ssl.internal.keystore-password': password,
                 'security.ssl.internal.key-password': password, 'security.ssl.internal.truststore-password': password,
                 'env.java.opts.all': f'{java_opts} -XX:-UsePerfData -Djava.io.tmpdir={tmp} -Djdk.net.hosts.file={hosts} -Duser.home={RUN}/home'})
    return conf


def launch(host, role):
    cfg = settings(read(RUN / 'base-settings.json'), host, role, 0, 0)
    dist = RUN / 'dist'
    dist.mkdir(exist_ok=True)
    lib = ROOT/'releases/flink-2.3.0/lib'
    if not (lib/'pemja.jar').is_file():
        local=dist/'lib'
        local.mkdir(exist_ok=True)
        for library in (*lib.glob('*.jar'),RUN/'pemja.jar'):
            link=local/library.name
            if not link.exists():
                link.symlink_to(library.resolve(strict=True))
        lib=local
    for name in ('opt', 'plugins'):
        if not (dist / name).exists():
            (dist / name).symlink_to(ROOT / 'releases/flink-2.3.0' / name)
    if not (dist / 'bin').exists():
        shutil.copytree(ROOT / 'releases/flink-2.3.0/bin', dist / 'bin')
    (dist / 'usrlib').mkdir(exist_ok=True)
    if not (dist / 'usrlib/fast-slow.jar').exists():
        (dist / 'usrlib/fast-slow.jar').symlink_to(RUN / 'fast-slow.jar')
    conf = RUN / ('conf-' + role)
    conf.mkdir(exist_ok=True)
    for config_file in (ROOT/'releases/flink-2.3.0/conf').glob('log4j*.properties'):
        shutil.copyfile(config_file,conf/config_file.name)
    (conf / 'config.yaml').write_text(''.join(k + ': ' + json.dumps(v) + '\n' for k, v in cfg.items()))
    java = ROOT / 'releases/jre17'
    py = RUN / 'python312'
    packages = ROOT / 'packages312-pool-standby' if host != 'primary' else ROOT / 'packages312'
    env = dict(os.environ, JAVA_HOME=str(java), FLINK_HOME=str(dist), FLINK_CONF_DIR=str(conf),
               FLINK_LOG_DIR=str(RUN / 'logs'), FLINK_PID_DIR=cfg['io.tmp.dirs'],
               FLINK_IDENT_STRING=RUN.name + '-' + role, PYTHONDONTWRITEBYTECODE='1',
               FLINK_LIB_DIR=str(lib), FLINK_OPT_DIR=str(ROOT/'releases/flink-2.3.0/opt'),
               FLINK_PLUGINS_DIR=str(ROOT/'releases/flink-2.3.0/plugins'), FLINK_USR_LIB_DIR=str(dist/'usrlib'),
               PYTHONHOME=str(py), PYTHONPATH=f'{RUN}/job:{packages}', LD_LIBRARY_PATH=str(py/'lib'),
               PATH=f'{py}/bin:{os.defpath}', CUDA_VISIBLE_DEVICES='', OPENBLAS_NUM_THREADS='1',
               OMP_NUM_THREADS='2', ARM_DETECT_AUDIT=str(RUN/'audit/camera.jsonl'))
    env.update(read(RUN / 's3-env.json'))
    if host == 'source' and (RUN/'clock-offset').exists():
        env.update(LD_PRELOAD=str(RUN/'test-clock.so'),FLINK_TEST_CLOCK_OFFSET=(RUN/'clock-offset').read_text().strip())
    if role == 'manager':
        argv = [dist/'bin/jobmanager.sh','start-foreground']
    else:
        argv = [dist/'bin/taskmanager.sh','start-foreground']
    os.execve(str(argv[0]), [str(v) for v in argv], env)


if __name__ == '__main__':
    launch(*sys.argv[1:])
