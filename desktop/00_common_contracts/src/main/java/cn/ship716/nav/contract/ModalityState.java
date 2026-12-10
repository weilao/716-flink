package cn.ship716.nav.contract;



import com.fasterxml.jackson.annotation.JsonCreator;

import java.util.Locale;



/** Modality evidence and alert lifecycle vocabulary. */

public enum ModalityState {

    BIMODAL_CONFIRMED, RADAR_SUSTAINED, VISION_HOLD_ESTIMATE, CROSS_MODAL_CONFLICT,

    DUAL_COAST_REACHABLE, BLIND_DEGRADED, SUPPRESSED, UNKNOWN;

    @JsonCreator public static ModalityState fromJson(String value) { return parse(value, ModalityState.class, UNKNOWN); }



    public enum EvidenceGateStatus {

        PASSED, WEAK, MISSING, NO_RETURN, LATE, PRESENT_CONFLICT, UNKNOWN;

        @JsonCreator public static EvidenceGateStatus fromJson(String value) { return parse(value, EvidenceGateStatus.class, UNKNOWN); }

    }

    public enum AlertQuality {

        UNKNOWN, CONFIRMED, ESTIMATED, DEGRADED, UNVERIFIED;

        @JsonCreator public static AlertQuality fromJson(String value) { return parse(value, AlertQuality.class, UNKNOWN); }

    }

    public enum AlertTransition {

        ACTIVE, HELD, DEGRADED, CLEARED, LEGACY;

        @JsonCreator public static AlertTransition fromJson(String value) { return parse(value, AlertTransition.class, LEGACY); }

    }

    private static <E extends Enum<E>> E parse(String value, Class<E> type, E fallback) {

        if (value == null) return fallback;

        try { return Enum.valueOf(type, value.trim().toUpperCase(Locale.ROOT)); }

        catch (IllegalArgumentException ex) { return fallback; }

    }

}

