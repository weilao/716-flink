package cn.ship716.nav.fusion;

import java.util.Arrays;

public final class HungarianMatcher {
    private HungarianMatcher() {}

    /** Min-cost maximum-cardinality assignment. Infinity marks a gated pair; -1 marks an unmatched row. */
    public static int[] match(double[][] costs) {
        int rows = costs.length;
        if (rows == 0) return new int[0];
        int columns = costs[0].length;
        double scale = 1;
        for (double[] row : costs) {
            if (row.length != columns) throw new IllegalArgumentException("Ragged assignment matrix");
            for (double cost : row) {
                if (Double.isNaN(cost) || cost < 0) throw new IllegalArgumentException("Invalid assignment cost");
                if (Double.isFinite(cost)) scale = Math.max(scale, cost);
            }
        }
        // Normalize admissible costs to [0,1]. Giving up any match costs more than every possible admissible cost combined.
        int augmented = columns + rows;
        double unmatched = rows + 1.0;
        double blocked = 2 * unmatched;
        double[] rowPotential = new double[rows + 1], columnPotential = new double[augmented + 1];
        int[] owner = new int[augmented + 1], previous = new int[augmented + 1];
        for (int row = 1; row <= rows; row++) {
            owner[0] = row;
            double[] slack = new double[augmented + 1];
            Arrays.fill(slack, Double.POSITIVE_INFINITY);
            boolean[] used = new boolean[augmented + 1];
            int column = 0;
            do {
                used[column] = true;
                int activeRow = owner[column];
                double delta = Double.POSITIVE_INFINITY;
                int nextColumn = 0;
                for (int candidate = 1; candidate <= augmented; candidate++) {
                    if (used[candidate]) continue;
                    double value = candidate <= columns ? costs[activeRow - 1][candidate - 1] / scale : unmatched;
                    if (!Double.isFinite(value)) value = blocked;
                    double reduced = value - rowPotential[activeRow] - columnPotential[candidate];
                    if (reduced < slack[candidate]) {
                        slack[candidate] = reduced;
                        previous[candidate] = column;
                    }
                    if (slack[candidate] < delta) {
                        delta = slack[candidate];
                        nextColumn = candidate;
                    }
                }
                for (int candidate = 0; candidate <= augmented; candidate++) {
                    if (used[candidate]) {
                        rowPotential[owner[candidate]] += delta;
                        columnPotential[candidate] -= delta;
                    } else {
                        slack[candidate] -= delta;
                    }
                }
                column = nextColumn;
            } while (owner[column] != 0);
            do {
                int predecessor = previous[column];
                owner[column] = owner[predecessor];
                column = predecessor;
            } while (column != 0);
        }
        int[] matches = new int[rows];
        Arrays.fill(matches, -1);
        for (int column = 1; column <= columns; column++) {
            if (owner[column] != 0 && Double.isFinite(costs[owner[column] - 1][column - 1]))
                matches[owner[column] - 1] = column - 1;
        }
        return matches;
    }
}
