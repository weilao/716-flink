package cn.ship716.nav.replay;

import cn.ship716.nav.contract.EventTime;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.RadarPoint;
import cn.ship716.nav.contract.RadarSweepEvent;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class UsvTrackClipReader {
    private record FrameFile(long timeUs, Path path) {}
    private static final List<String> RADAR_COLUMNS = List.of("timestamp", "range", "doppler", "comp_velocity",
            "azimuth", "elevation", "power", "x", "y", "z", "u", "v");

    public List<NavInputEvent> read(Path directory, String sequence, String scenarioId, String runId,
                                    FaultInjectionConfig faults) throws IOException {
        return read(directory, sequence, scenarioId, runId, faults, ClipSlices.parse(null));
    }

    public List<NavInputEvent> read(Path directory, String sequence, String scenarioId, String runId,
                                    FaultInjectionConfig faults, ClipSlices slices) throws IOException {
        Path clip = directory.toAbsolutePath().normalize();
        String clipId = clip.getFileName().toString();
        List<FrameFile> frames = readFrames(clip.resolve("img1"));
        if (!slices.includes(clipId)) return List.of();
        TreeMap<Long, List<RadarPoint>> sweeps = readSweeps(radarFile(clip, sequence));
        long origin = sweeps.isEmpty() ? frames.get(0).timeUs : Math.min(frames.get(0).timeUs, sweeps.firstKey());
        var selected = new ArrayList<FrameFile>();
        var indices = new ArrayList<Integer>();
        for (int i = 0; i < frames.size(); i++) if (slices.selects(clipId, i + 1)) { selected.add(frames.get(i)); indices.add(i + 1); }
        if (selected.isEmpty()) throw new IOException("Clip slice selected no frames: " + clipId);
        long first = selected.get(0).timeUs, last = selected.get(selected.size() - 1).timeUs;
        List<NavInputEvent> events = new ArrayList<>(selected.size() + sweeps.size() + 2);
        for (int i = 0; i < selected.size(); i++) {
            FrameFile frame = selected.get(i);
            String frameRef = clipId + "/img1/" + frame.path.getFileName();
            events.add(NavInputEvent.image(new ImageFrameEvent(scenarioId, runId, clipId, frame.timeUs,
                    frame.timeUs, frameRef, indices.get(i)), faults.detectionTimeout(clipId, frame.timeUs - origin)));
        }
        sweeps.subMap(first, true, last, true).forEach((time, points) -> {
            long offset = time - origin;
            if (!faults.dropRadar(clipId, offset)) {
                long arrival = Math.addExact(time, faults.radarDelayUs(clipId, offset));
                events.add(NavInputEvent.radar(new RadarSweepEvent(scenarioId, runId, clipId, time, arrival, points)));
            }
        });
        events.sort(Comparator.comparingLong(NavInputEvent::emittedAtUs)
                .thenComparingLong(NavInputEvent::eventTimeUs).thenComparing(e -> e.sweep() == null));
        long endArrival = Math.max(last, events.get(events.size() - 1).emittedAtUs());
        events.add(0, NavInputEvent.boundary(new ClipBoundaryEvent(scenarioId, runId, clipId, first, first,
                ClipBoundaryEvent.Phase.START)));
        events.add(NavInputEvent.boundary(new ClipBoundaryEvent(scenarioId, runId, clipId, last, endArrival,
                ClipBoundaryEvent.Phase.END)));
        return List.copyOf(events);
    }

    private static List<FrameFile> readFrames(Path imageDirectory) throws IOException {
        List<FrameFile> frames = new ArrayList<>();
        try (var files = Files.list(imageDirectory)) {
            for (Path path : files.filter(Files::isRegularFile).filter(p -> p.getFileName().toString()
                    .toLowerCase(java.util.Locale.ROOT).endsWith(".jpg")).toList()) {
                String name = path.getFileName().toString();
                try {
                    frames.add(new FrameFile(EventTime.secondsToMicros(name.substring(0, name.length() - 4)), path));
                } catch (IllegalArgumentException | ArithmeticException ex) {
                    throw new IOException("Invalid JPEG timestamp: " + path, ex);
                }
            }
        }
        if (frames.isEmpty()) throw new IOException("No timestamped JPEGs in " + imageDirectory);
        frames.sort(Comparator.comparingLong(FrameFile::timeUs).thenComparing(FrameFile::path));
        return frames;
    }

    private static Path radarFile(Path clip, String sequence) throws IOException {
        Path radarDirectory = clip.resolve("radar");
        if (sequence != null) {
            if (!sequence.matches("[0-9]+")) throw new IllegalArgumentException("Invalid radar sequence: " + sequence);
            return radarDirectory.resolve(sequence + ".csv");
        }
        Path config = clip.resolve("seqinfo.ini");
        if (Files.isRegularFile(config)) {
            for (String line : Files.readAllLines(config, StandardCharsets.UTF_8)) {
                String[] setting = line.trim().split("=", 2);
                if (setting.length == 2 && setting[0].trim().equals("name") && setting[1].trim().matches("[0-9]+")) {
                    return radarFile(clip, setting[1].trim());
                }
            }
        }
        try (var files = Files.list(radarDirectory)) {
            List<Path> csv = files.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".csv")).toList();
            if (csv.size() == 1) return csv.get(0);
        }
        throw new IOException("Cannot determine radar CSV in " + radarDirectory);
    }

    private static TreeMap<Long, List<RadarPoint>> readSweeps(Path path) throws IOException {
        TreeMap<Long, List<RadarPoint>> result = new TreeMap<>();
        try (var reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String header = reader.readLine();
            if (header == null) throw new IOException("Missing radar CSV header: " + path);
            Map<String, Integer> columns = new HashMap<>();
            String[] names = header.replace("\uFEFF", "").split(",", -1);
            for (int i = 0; i < names.length; i++) columns.put(names[i].trim(), i);
            if (!columns.keySet().containsAll(RADAR_COLUMNS)) throw new IOException("Missing radar CSV columns: " + path);
            int lineNumber = 1;
            for (String line; (line = reader.readLine()) != null;) {
                lineNumber++;
                if (line.isBlank()) continue;
                try {
                    String[] fields = line.split(",", -1);
                    long time = EventTime.secondsToMicros(fields[columns.get("timestamp")].trim());
                    double u = number(fields, columns, "u"), v = number(fields, columns, "v");
                    RadarPoint point = new RadarPoint(time, number(fields, columns, "range"),
                            number(fields, columns, "doppler"), number(fields, columns, "comp_velocity"),
                            number(fields, columns, "azimuth"), number(fields, columns, "elevation"),
                            number(fields, columns, "power"), number(fields, columns, "x"),
                            number(fields, columns, "y"), number(fields, columns, "z"), u, v,
                            u >= 0 && u < 1920 && v >= 0 && v < 1080);
                    result.computeIfAbsent(time, ignored -> new ArrayList<>()).add(point);
                } catch (RuntimeException ex) {
                    throw new IOException("Invalid radar CSV row " + path + ":" + lineNumber, ex);
                }
            }
        }
        return result;
    }

    private static double number(String[] fields, Map<String, Integer> columns, String name) {
        return Double.parseDouble(fields[columns.get(name)].trim());
    }
}
