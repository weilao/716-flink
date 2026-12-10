package cn.ship716.nav.fusion;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/** Lossless internal representation of diagnostic clusters for the result writer. */
final class RadarClusterJournal {
    private RadarClusterJournal() {}

    static String encode(List<RadarBoxClusterer.Cluster> clusters) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var output = new DataOutputStream(bytes)) {
            output.writeInt(clusters.size());
            for (var cluster : clusters) writeCluster(output, cluster);
        }
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    static List<RadarBoxClusterer.Cluster> decode(String encoded) throws IOException {
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException invalid) {
            throw new IOException("Invalid cluster journal encoding", invalid);
        }
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            int count = count(input, 28);
            var clusters = new ArrayList<RadarBoxClusterer.Cluster>(count);
            for (int i = 0; i < count; i++) clusters.add(readCluster(input));
            if (input.available() != 0) throw new IOException("Trailing cluster journal bytes");
            return clusters;
        }
    }

    private static void writeCluster(DataOutputStream output, RadarBoxClusterer.Cluster cluster) throws IOException {
        output.writeLong(cluster.radarSweepTimeUs());
        output.writeDouble(cluster.rangeM());
        output.writeInt(cluster.pointCount());
        output.writeDouble(cluster.widthM());
        writeNumber(output, cluster.dopplerMps());
        writeNumber(output, cluster.compVelocityMps());
        writeNumber(output, cluster.u());
        writeNumber(output, cluster.v());
        writeNumber(output, cluster.bearingDeg());
        writeNumber(output, cluster.powerDb());
        output.writeInt(cluster.pointIndices().size());
        for (int index : cluster.pointIndices()) output.writeInt(index);
        writeNumber(output, cluster.minRangeM());
        writeNumber(output, cluster.maxRangeM());
        writeNumber(output, cluster.centerXM());
        writeNumber(output, cluster.centerZM());
        writeNumber(output, cluster.compactnessM());
        writeNumber(output, cluster.rangeVarianceM2());
        writeNumber(output, cluster.quality());
        writeNumber(output, cluster.backgroundProbability());
        output.writeBoolean(cluster.source() != null);
        if (cluster.source() != null) output.writeUTF(cluster.source());
    }

    private static RadarBoxClusterer.Cluster readCluster(DataInputStream input) throws IOException {
        long sweep = input.readLong();
        double range = input.readDouble();
        int points = input.readInt();
        double width = input.readDouble();
        Double doppler = readNumber(input), velocity = readNumber(input);
        Double u = readNumber(input), v = readNumber(input);
        Double bearing = readNumber(input), power = readNumber(input);
        int count = count(input, Integer.BYTES);
        var indices = new ArrayList<Integer>(count);
        for (int i = 0; i < count; i++) indices.add(input.readInt());
        return new RadarBoxClusterer.Cluster(sweep, range, points, width, doppler, velocity, u, v, bearing, power,
                indices, readNumber(input), readNumber(input), readNumber(input), readNumber(input),
                readNumber(input), readNumber(input), readNumber(input), readNumber(input),
                input.readBoolean() ? input.readUTF() : null);
    }

    private static void writeNumber(DataOutputStream output, Double value) throws IOException {
        output.writeBoolean(value != null);
        if (value != null) output.writeDouble(value);
    }

    private static Double readNumber(DataInputStream input) throws IOException {
        return input.readBoolean() ? input.readDouble() : null;
    }

    private static int count(DataInputStream input, int minimumBytes) throws IOException {
        int count = input.readInt();
        if (count < 0 || count > input.available() / minimumBytes) throw new IOException("Invalid cluster journal length");
        return count;
    }
}
