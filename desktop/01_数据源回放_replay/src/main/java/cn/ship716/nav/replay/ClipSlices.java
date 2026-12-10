package cn.ship716.nav.replay;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Parsed 1-based inclusive frame ranges keyed by clip directory name. */
public final class ClipSlices {
    public record Range(int first, int last) {
        public Range { if (first < 1 || last < first) throw new IllegalArgumentException("Invalid clip frame range"); }
        public boolean contains(int frame) { return first <= frame && frame <= last; }
    }
    private final Map<String, List<Range>> ranges;
    private ClipSlices(Map<String, List<Range>> ranges) { this.ranges = Map.copyOf(ranges); }
    public static ClipSlices parse(String text) {
        if (text == null || text.isBlank()) return new ClipSlices(Map.of());
        var result = new LinkedHashMap<String, List<Range>>();
        for (String item : text.split(";", -1)) {
            String[] parts = item.trim().split(":", 2);
            if (parts.length != 2 || !parts[0].matches("[A-Za-z0-9_.-]+")) throw new IllegalArgumentException("Invalid clip slice: " + item);
            var list = result.computeIfAbsent(parts[0], ignored -> new ArrayList<>());
            for (String range : parts[1].split(",", -1)) {
                String[] ends = range.trim().split("-", 2);
                try { list.add(new Range(Integer.parseInt(ends[0]), ends.length == 1 ? Integer.parseInt(ends[0]) : Integer.parseInt(ends[1]))); }
                catch (NumberFormatException ex) { throw new IllegalArgumentException("Invalid clip range: " + range, ex); }
            }
        }
        result.replaceAll((clip, values) -> values.stream().sorted(java.util.Comparator.comparingInt(Range::first)).toList());
        return new ClipSlices(result);
    }
    public boolean selects(String clip, int frame) {
        List<Range> selected = ranges.get(clip);
        return selected == null || selected.stream().anyMatch(range -> range.contains(frame));
    }
    public boolean includes(String clip) { return ranges.isEmpty() || ranges.containsKey(clip); }
    public int selectedFrameCount(Map<String, Integer> clipFrameCounts) {
        int total = 0;
        for (var entry : clipFrameCounts.entrySet()) {
            List<Range> selected = ranges.get(entry.getKey());
            if (selected == null) continue;
            for (Range range : selected) total += Math.max(0, Math.min(entry.getValue(), range.last()) - range.first() + 1);
        }
        return total;
    }
}
