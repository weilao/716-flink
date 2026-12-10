package cn.ship716.nav.contract;

import com.fasterxml.jackson.annotation.JsonCreator;
import java.util.Locale;

/** Track lifecycle is independent of sensor coverage and entity identity. */
public enum TrackLifecycle {
    TENTATIVE, TRACKED, COASTING, LOST, RETIRED, UNKNOWN;
    @JsonCreator public static TrackLifecycle fromJson(String value) {
        if (value == null) return UNKNOWN;
        try { return valueOf(value.trim().toUpperCase(Locale.ROOT)); }
        catch (IllegalArgumentException e) { return UNKNOWN; }
    }
}
