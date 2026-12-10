package cn.ship716.nav.fusion;

import java.util.ArrayList;
import java.util.Arrays;

/** Assignment in independent competition components with explicit birth and miss. */
final class CompetitionAssignment {
    private static final int MAX_COMPONENT_VERTICES = 20;

    record Result(int[] matches, boolean[] ambiguousDetections) {}

    private CompetitionAssignment() {}

    static Result resolve(double[][] costs, int columns, double replacement, double margin) {
        int[] chosen = new int[costs.length];
        Arrays.fill(chosen, -1);
        boolean[] ambiguous = new boolean[columns];
        boolean[] seenRows = new boolean[costs.length], seenColumns = new boolean[columns];
        for (int start = 0; start < costs.length; start++) {
            if (seenRows[start]) continue;
            var rows = new ArrayList<Integer>();
            var detections = new ArrayList<Integer>();
            rows.add(start);
            seenRows[start] = true;
            for (int r = 0, c = 0; r < rows.size() || c < detections.size();) {
                if (r < rows.size()) {
                    int row = rows.get(r++);
                    for (int j = 0; j < columns; j++) if (!seenColumns[j] && costs[row][j] < replacement) {
                        seenColumns[j] = true;
                        detections.add(j);
                    }
                } else {
                    int col = detections.get(c++);
                    for (int i = 0; i < costs.length; i++) if (!seenRows[i] && costs[i][col] < replacement) {
                        seenRows[i] = true;
                        rows.add(i);
                    }
                }
            }
            if (detections.isEmpty()) continue;
            if (rows.size() + detections.size() > MAX_COMPONENT_VERTICES) {
                detections.forEach(j -> ambiguous[j] = true);
                continue;
            }
            int count = detections.size();
            double[][] matrix = new double[rows.size()][count + rows.size()];
            for (int i = 0; i < rows.size(); i++) {
                Arrays.fill(matrix[i], Double.POSITIVE_INFINITY);
                matrix[i][count + i] = replacement;
                for (int j = 0; j < count; j++) {
                    double value = costs[rows.get(i)][detections.get(j)];
                    if (value < replacement) matrix[i][j] = value;
                }
            }
            int[] best = HungarianMatcher.match(matrix);
            double bestCost = cost(matrix, best);
            for (int i = 0; i < best.length; i++) {
                int j = best[i];
                if (j >= count) continue;
                double value = matrix[i][j];
                matrix[i][j] = Double.POSITIVE_INFINITY;
                int[] alternate = HungarianMatcher.match(matrix);
                boolean unstable = cost(matrix, alternate) - bestCost < margin;
                matrix[i][j] = value;
                if (unstable) ambiguous[detections.get(j)] = true;
                else chosen[rows.get(i)] = detections.get(j);
            }
        }
        return new Result(chosen, ambiguous);
    }

    private static double cost(double[][] matrix, int[] choices) {
        double total = 0;
        for (int i = 0; i < choices.length; i++) total += matrix[i][choices[i]];
        return total;
    }
}
