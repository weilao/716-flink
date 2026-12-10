package cn.ship716.nav.contract;

import java.io.Serializable;

/** Stable fragment identity; revision and canonical entity versions use separate clocks. */
public record TrackletIdentity(String trackletId, long trackletVersion, long createdAtUs,
                               String source) implements Serializable {}
