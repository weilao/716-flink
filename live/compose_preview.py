"""Rebuild live.html without an archived copy of an old deployment."""
from pathlib import Path
import json
from replay_catalog import CATALOG

root = Path(__file__).resolve().parent

def read(name):
    return (root / name).read_text(encoding="utf-8")

def replace_once(s, a, b):
    if s.count(a) != 1:
        raise ValueError("template mismatch: " + a[:80])
    return s.replace(a, b, 1)

shell = read("preview_shell.source.html")
app = read("preview_app.source.js")
app=replace_once(app,"const data = JSON.parse($('data').textContent);","const data={clips:[{name:'在线实跑',count:0,scenario:''}],frames:[],radar:{},finalAliases:{}};")
app=app.replace('const store = createIdentityStore();\n  const visionHits','let store = createIdentityStore();\n  const visionHits')
app=replace_once(app,'image.src = `data:image/jpeg;base64,${$(`jpeg-${key}`).textContent}`;','image.src = "/api/frames/"+encodeURIComponent(key);')
app=replace_once(app,'if (image.naturalWidth !== 1920 || image.naturalHeight !== 1080)','if (!image.naturalWidth || !image.naturalHeight)')
p=app.index('    const identityFrame = chosenView')
app=app[:p]+"""    const identityFrame = chosenView==='post-commit' && snapshot.corrected ? {...snapshot,...snapshot.corrected} : snapshot;
"""+app[app.index('    let image;',p):]
app=app.replace("  function seek(position) {","  function seek(position) {\n    if(!list.length)return;")
app=app.replace("(frame.exact ? '配对雷达扫描' : '邻近扫描，仅显示原始回波')","(frame.radar && Array.isArray(data.radar[frame.radar]) ? '配对雷达扫描 · '+points.length+' 个回波' : '本帧暂无配对扫描')")
app=app.replace("[vision, vision.onclick], ","")
app=app[:app.index('  // Check actual canvas pixels')]+read('preview_live.js')
catalog = json.dumps(CATALOG,ensure_ascii=False,separators=(",",":")).replace("<",r"\u003c")
control = replace_once(read("preview_panel.js"), "/* USVTRACK_CATALOG */ []", catalog)
out = shell + "<script>\n" + app + "\n</script><script>\n" + control + "\n</script></html>"
(root / "live.html").write_bytes(out.encode("utf-8"))
