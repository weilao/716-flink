package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionBox;
import java.awt.Rectangle;
import java.awt.image.BufferedImage;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import javax.imageio.ImageIO;
import javax.imageio.stream.FileImageInputStream;

/** A small, optional tie-breaker for a unique, physically plausible return.
 * Compare measured crops only, never predicted pixels. No image data in Flink state. */
final class LiveHullAppearance {
    private static final int W=16, H=8;
    record Sample(double[] values, double r, double g, double b) {
        double similarity(Sample other) {
            double dr=r-other.r, dg=g-other.g, db=b-other.b;
            if (dr*dr + dg*dg + db*db > 48*48 || Math.abs(dr-dg)>12 || Math.abs(db-dg)>12) return -1;
            double dot=0;
            for(int i=0;i<values.length;i++) dot+=values[i]*other.values[i];
            // Permit a small detector crop displacement. Normalize over the shared
            // rectangle and penalize any shift so a partial match cannot win cheaply.
            if (dot >= .86 || dot < .30 || values.length != W*H) return dot;
            double best = dot;
            for (int dy=-1;dy<=1;dy++) for (int dx=-1;dx<=1;dx++) {
                if (dx==0 && dy==0) continue;
                double ab=0, aa=0, bb=0;
                for(int y=Math.max(0,-dy);y<H-Math.max(0,dy);y++)
                    for(int x=Math.max(0,-dx);x<W-Math.max(0,dx);x++) {
                        double a=values[y*W+x], b=other.values[(y+dy)*W+x+dx];
                        ab+=a*b; aa+=a*a; bb+=b*b;
                    }
                if (aa>.55 && bb>.55)
                    best=Math.max(best,ab/Math.sqrt(aa*bb)-.035*(Math.abs(dx)+Math.abs(dy)));
            }
            return best;
        }
    }
    static Sample describe(BufferedImage img) {
        int w=img.getWidth(), h=img.getHeight();
        if(w<W || h<H) return null;
        double[] v=new double[W*H];
        double r=0,g=0,b=0;
        for(int y=0;y<H;y++) for(int x=0;x<W;x++) {
            int n=0;
            for(int j=y*h/H;j<(y+1)*h/H;j++) for(int i=x*w/W;i<(x+1)*w/W;i++) {
                int rgb=img.getRGB(i,j), red=(rgb>>16)&255, green=(rgb>>8)&255, blue=rgb&255;
                v[y*W+x]+= .299*red+.587*green+.114*blue;
                r+=red;g+=green;b+=blue;n++;
            }
            v[y*W+x]/=n;
        }
        double mean=Arrays.stream(v).average().orElseThrow(), norm=0;
        for(int i=0;i<v.length;i++){v[i]-=mean;norm+=v[i]*v[i];}
        if(norm<25*v.length) return null;
        norm=Math.sqrt(norm);
        for(int i=0;i<v.length;i++)v[i]/=norm;
        return new Sample(v,r/(w*h),g/(w*h),b/(w*h));
    }
    // Decode only the region being compared. The larger, downsampled region
    // is used on a failed single-target assignment, never on every live frame.
    private record Crop(BufferedImage pixels, int x, int y) {}
    private static Crop readRegion(String root, String name, DetectionBox box, boolean background) {
        if(root==null || name==null || box==null || box.confidence()<.30)return null;
        try {
            Path path=Path.of(name);
            if(!path.isAbsolute() || !path.getFileName().toString().matches("[0-9a-f]{64}[.]jpg")
                    || !path.getParent().equals(Path.of(root)) || Files.isSymbolicLink(path))return null;
            int x=(int)Math.round(box.x1()),y=(int)Math.round(box.y1());
            int w=(int)Math.round(box.x2())-x,h=(int)Math.round(box.y2())-y;
            if(w<32 || h<16 || w>1024 || h>512 || x<0 || y<0)return null;
            try(var stream=new FileImageInputStream(path.toFile())) {
                var decoder=ImageIO.getImageReadersByFormatName("JPEG").next();
                try {
                    decoder.setInput(stream,true,true);
                    int width=decoder.getWidth(0),height=decoder.getHeight(0);
                    if(x+w>width || y+h>height)return null;
                    if(!background && (x==0 || y==0 || x+w==width || y+h==height))return null;
                    var params=decoder.getDefaultReadParam();
                    var area=new Rectangle(x,y,w,h);
                    if(background) {
                        area.grow(420,220);
                        area=area.intersection(new Rectangle(0,0,width,height));
                        params.setSourceSubsampling(4,4,0,0);
                    }
                    params.setSourceRegion(area);
                    return new Crop(decoder.read(0,params),area.x,area.y);
                } finally {decoder.dispose();}
            }
        } catch(IOException | IllegalArgumentException | NoSuchElementException ex) {
            return null; // missing or corrupt crop: let the regular review path decide
        }
    }
    private static Sample read(String root,String name,DetectionBox box) {
        var crop=readRegion(root,name,box,false);
        return crop==null ? null : describe(crop.pixels);
    }

    // Horizontal contrast avoids treating two views of flat water and sky as
    // proof of motion. The ship and the area swept by the search are masked.
    private static int[][] contrast(Crop c) {
        var img=c.pixels;
        int w=img.getWidth()/2,h=img.getHeight()/2;
        int[][] edges=new int[h][w];
        int[] row=new int[w];
        for(int y=0;y<h;y++) {
            for(int x=0;x<w;x++) {
                int sum=0;
                for(int i=0;i<2;i++) for(int j=0;j<2;j++) sum+=(img.getRGB(2*x+i,2*y+j)>>8)&255;
                row[x]=sum/4;
            }
            for(int x=1;x<w-1;x++) edges[y][x]=row[x+1]-row[x-1];
        }
        return edges;
    }
    static boolean pan(String root,String oldRef,DetectionBox a,String ref,DetectionBox b) {
        var first=readRegion(root,oldRef,a,true);
        var last=readRegion(root,ref,b,true);
        if(first==null || last==null)return false;
        double w=a.x2()-a.x1(), h=a.y2()-a.y1();
        int x=(int)Math.round((a.x1()+w/2-first.x)/8);
        int y=(int)Math.round((a.y1()+h/2-first.y)/8);
        int u=(int)Math.round(((b.x1()+b.x2())/2-last.x)/8);
        int v=(int)Math.round(((b.y1()+b.y2())/2-last.y)/8);
        int[][] p=contrast(first), q=contrast(last);
        int dx=u-x, dy=v-y;
        int left=Math.max(1,7-dx),right=Math.min(p[0].length-1,q[0].length-dx-7);
        int top=Math.max(0,4-dy),bottom=Math.min(p.length,q.length-dy-4);
        int maskX=(int)Math.ceil(Math.max(w,b.x2()-b.x1())/16)+7;
        int maskY=(int)Math.ceil(Math.max(h,b.y2()-b.y1())/16)+4;
        if((right-left)*(bottom-top)<1200)return false;
        double best=0;
        int residualX=0,residualY=0;
        for(int j=-4;j<=4;j++)for(int i=-6;i<=6;i++){
            long aa=0,bb=0,ab=0;
            int count=0;
            for(int r=top;r<bottom;r++)for(int c=left;c<right;c++){
                if(Math.abs(c-x)<=maskX && Math.abs(r-y)<=maskY)continue;
                int a1=p[r][c],b1=q[r+dy+j][c+dx+i];
                aa+=a1*a1; bb+=b1*b1; ab+=a1*b1;
                count++;
            }
            if(count<850 || Math.min(aa,bb)<count*64L)continue;
            double corr=ab/Math.sqrt((double)aa*bb);
            if(corr>best){best=corr;residualX=i*8;residualY=j*8;}
        }
        return best>=.22 && Math.hypot(residualX/w,residualY/h)<.62;
    }
    // Use both the image and ROI as a key. Two vessels can occupy one photograph.
    static final class Views {
        private record Key(String ref,DetectionBox box) {}
        private final Map<Key,Sample> cache=new LinkedHashMap<>();
        Sample get(String root,String ref,DetectionBox box) {
            Key key=new Key(ref,box);
            if(cache.containsKey(key))return cache.get(key);
            Sample s=read(root,ref,box);
            if(cache.size()>=64)cache.remove(cache.keySet().iterator().next());
            cache.put(key,s);
            return s;
        }
    }

    private static List<Sample> gallery(Views views,String root, Collection<EvidenceRingBuffer.Evidence> history, int max) {
        List<Sample> samples=new ArrayList<>();
        if(history==null)return samples;
        Set<String> seen=new HashSet<>();
        for(var crop:history) {
            if(!seen.add(crop.frameRef()))continue;
            Sample sample=views.get(root,crop.frameRef(),crop.bbox());
            if(sample!=null)samples.add(sample);
            if(samples.size()==max || seen.size()>=max+2)break;
        }
        return samples;
    }
    static boolean consistent(List<Sample> older,List<Sample> newer) {
        return consistent(older,newer,false,false);
    }
    private static boolean consistent(List<Sample> older,List<Sample> newer,boolean motion,boolean corroborated) {
        double bestRequired = corroborated ? .72 : motion ? .76 : .86;
        return consistent(older,newer,bestRequired,motion?.69:.78);
    }
    private static boolean consistent(List<Sample> older,List<Sample> newer,double bestRequired,double secondRequired) {
        for(int i=0;i<newer.size();i++)for(int j=0;j<older.size();j++)
            if(newer.get(i).similarity(older.get(j))>=bestRequired)
                for(int k=0;k<newer.size();k++)for(int l=0;l<older.size();l++)
                    if(k!=i && l!=j && newer.get(k).similarity(older.get(l))>=secondRequired)return true;
        return false;
    }
    static boolean strongReturn(Views views,String root,Collection<EvidenceRingBuffer.Evidence> history,
                                Collection<EvidenceRingBuffer.Evidence> recent,String ref,DetectionBox box) {
        if(root==null || history==null || recent==null || ref==null)return false;
        var query=gallery(views,root,recent,6);
        var latest=views.get(root,ref,box);
        if(latest!=null && recent.stream().noneMatch(e->ref.equals(e.frameRef())))query.add(latest);
        return query.size()>=2 && consistent(gallery(views,root,history,16),query,.90,.90);
    }

    /** Independent measured image pairs. No repeated photograph can vote twice. */
    record ReturnProof(double similarity, List<String> references) {}

    /** If the view scales as 1/range, each projected side times its measured
     * range stays similar. This check is only corroboration, never an ID. */
    static double rangeScale(DetectionBox exit, double before, DetectionBox entry, double after) {
        if (!(before > 0 && after > 0) || exit == null || entry == null) return 0;
        double u = (entry.x2()-entry.x1()) * after / ((exit.x2()-exit.x1()) * before);
        double v = (entry.y2()-entry.y1()) * after / ((exit.y2()-exit.y1()) * before);
        if (!Double.isFinite(u) || !Double.isFinite(v) || u <= 0 || v <= 0) return 0;
        return Math.min(Math.min(u, 1/u), Math.min(v, 1/v));
    }

    static ReturnProof measuredReturn(Views views, String root,
                                      Collection<EvidenceRingBuffer.Evidence> history,
                                      Collection<EvidenceRingBuffer.Evidence> recent) {
        return measuredReturn(views, root, history, recent, 0);
    }

    static ReturnProof measuredReturn(Views views, String root,
                                      Collection<EvidenceRingBuffer.Evidence> history,
                                      Collection<EvidenceRingBuffer.Evidence> recent, double scale) {
        boolean corroborated = scale >= .85 && scale <= 1;
        record Pair(String prior, String current, double score) {}
        var pairs = new ArrayList<Pair>();
        var seen = new HashSet<String>();
        for (var a : history) {
            if (!seen.add(a.frameRef())) continue;
            if (seen.size() > 24) break;
            var before = views.get(root, a.frameRef(), a.bbox());
            if (before == null) continue;
            for (var b : recent) {
                if (a.frameRef().equals(b.frameRef())) continue;
                var after = views.get(root, b.frameRef(), b.bbox());
                if (after == null) continue;
                double score = before.similarity(after);
                if (score >= (corroborated ? .65 : .72))
                    pairs.add(new Pair(a.frameRef(), b.frameRef(), Math.min(score, 1)));
            }
        }
        pairs.sort(Comparator.comparingDouble(Pair::score).reversed());
        if (pairs.size() < 3 || pairs.get(0).score() < (corroborated ? .75 : .82)) return null;
        var chosen = new HashSet<String>();
        var refs = new ArrayList<String>();
        double score = 0;
        for (var p : pairs) {
            if (chosen.contains(p.prior()) || chosen.contains(p.current())) continue;
            chosen.add(p.prior());
            chosen.add(p.current());
            refs.add(p.prior() + "|" + p.current() + "|" + Double.toHexString(p.score()));
            score += p.score();
            if (refs.size() == 3) {
                double mean = score / 3;
                if (corroborated && mean < .70) return null;
                return new ReturnProof(corroborated ? (mean + scale) * .5 : mean, List.copyOf(refs));
            }
        }
        return null;
    }
    static boolean supports(Views views,String root,Collection<EvidenceRingBuffer.Evidence> history,
                            Collection<EvidenceRingBuffer.Evidence> recent,String ref,DetectionBox box,boolean motion,
                            boolean corroborated, boolean nearby) {
        if(root==null || history==null || recent==null)return false;
        var query=gallery(views,root,recent,6);
        var latest=views.get(root,ref,box);
        if(latest!=null && recent.stream().noneMatch(e->ref.equals(e.frameRef())))query.add(latest);
        if(query.size()<2)return false;
        // Search the best ten views first. Broaden the search to earlier
        // viewing angles of that same identity only when this is inconclusive.
        var older=gallery(views,root,history,10);
        if(consistent(older,query,motion,corroborated))return true;
        older=gallery(views,root,history,32);
        return consistent(older,query,motion,corroborated) || nearby && multipleViews(older,query);
    }

    /** Only called for a single uncontested return during the recovery window.
     * Require three distinct view pairs, including one strong and a second
     * good match. Greedy matching can discard the only compatible third view. */
    static boolean supportsTurn(Views views,String root,Collection<EvidenceRingBuffer.Evidence> history,
                                Collection<EvidenceRingBuffer.Evidence> recent,String ref,DetectionBox box) {
        if (recent==null || ref==null) return false;
        var query=gallery(views,root,recent,6);
        var latest=views.get(root,ref,box);
        if (latest!=null && recent.stream().noneMatch(e->ref.equals(e.frameRef()))) query.add(latest);
        if (query.size()<3) return false;
        var older=gallery(views,root,history,32);
        if (older.size()<3) return false;
        record Pair(int prior,int current,double score) {
            boolean separate(Pair other) {return prior!=other.prior && current!=other.current;}
        }
        var pairs=new ArrayList<Pair>();
        for(int i=0;i<older.size();i++)for(int j=0;j<query.size();j++) {
            double score=older.get(i).similarity(query.get(j));
            if(score>=.70) pairs.add(new Pair(i,j,score));
        }
        pairs.sort(Comparator.comparingDouble(Pair::score).reversed());
        for (var a:pairs) {
            if (a.score()<.80) break;
            for (var b:pairs) {
                if (b.score()<.75) break;
                if (a.separate(b))
                    for(var c:pairs) if(a.separate(c) && b.separate(c)) return true;
            }
        }
        return false;
    }

    // For a unique, spatially close return with no reliable motion vector, require
    // three independent pairings. A single similar picture must never supply all votes.
    static boolean multipleViews(List<Sample> older,List<Sample> newer) {
        if (older.size()<3 || newer.size()<3) return false;
        record Pair(int oldIndex,int newIndex,double similarity) {}
        var pairs=new ArrayList<Pair>();
        for(int i=0;i<older.size();i++)for(int j=0;j<newer.size();j++) {
            double s=older.get(i).similarity(newer.get(j));
            if(s>=.75)pairs.add(new Pair(i,j,s));
        }
        pairs.sort(Comparator.comparingDouble(Pair::similarity).reversed());
        if(pairs.size()<3 || pairs.get(0).similarity()<.80)return false;
        var left=new BitSet();
        var right=new BitSet();
        for(var p:pairs) {
            if(left.get(p.oldIndex()) || right.get(p.newIndex()))continue;
            left.set(p.oldIndex());
            right.set(p.newIndex());
            if(left.cardinality()>=3)return true;
        }
        return false;
    }
}
