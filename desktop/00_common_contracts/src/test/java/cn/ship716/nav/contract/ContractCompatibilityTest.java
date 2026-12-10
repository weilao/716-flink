package cn.ship716.nav.contract;



import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.Test;

import static org.junit.Assert.*;



public class ContractCompatibilityTest {

    private final ObjectMapper mapper = new ObjectMapper();



    @Test public void legacyJsonDefaultsAndUnknownProperties() throws Exception {

        TrackState track = mapper.readValue("{\"scenarioId\":\"s\",\"runId\":\"r\",\"targetId\":\"t\",\"eventTimeUs\":1,\"centerX\":0,\"centerY\":0,\"width\":1,\"height\":1,\"velocityX\":0,\"velocityY\":0,\"age\":1,\"missedFrames\":0,\"futureField\":9}", TrackState.class);

        assertEquals(EntityIdentity.TrackPhase.TENTATIVE, track.trackPhase());

        assertNull(track.rangeUncertaintyM());

        assertEquals(ModalityState.UNKNOWN, mapper.readValue("\"FUTURE_MODALITY\"", ModalityState.class));

        assertEquals(ModalityState.AlertQuality.UNKNOWN, mapper.readValue("\"FUTURE_QUALITY\"", ModalityState.AlertQuality.class));

        assertEquals(ModalityState.AlertTransition.LEGACY, mapper.readValue("\"FUTURE_TRANSITION\"", ModalityState.AlertTransition.class));

        assertEquals(EntityIdentity.TrackPhase.LEGACY, mapper.readValue("\"FUTURE_PHASE\"", EntityIdentity.TrackPhase.class));

        assertEquals(AnomalyEvent.Type.LEGACY, mapper.readValue("\"FUTURE_TYPE\"", AnomalyEvent.Type.class));

    }



    @Test public void rangeUncertaintyStaysNullAndFusionConfigRoundTrips() throws Exception {

        AlertState alert = new AlertState("s","r","t",1,true,2.0,"x",1);

        assertNull(alert.rangeUncertaintyM());

        FusionConfig a = new FusionConfig(); a.policyVersion="roundtrip"; a.maxCoastFrames=4;

        FusionConfig b = mapper.readValue(mapper.writeValueAsString(a), FusionConfig.class);

        assertEquals(a.policyVersion,b.policyVersion); assertEquals(a.maxCoastFrames,b.maxCoastFrames);

    }



    @Test public void anomalyTypesAndRevisionMetadataRoundTrip() throws Exception {

        for (AnomalyEvent.Type type : new AnomalyEvent.Type[]{AnomalyEvent.Type.BOTH_SUPPORTED, AnomalyEvent.Type.VISION_ONLY, AnomalyEvent.Type.RADAR_ONLY, AnomalyEvent.Type.NEITHER_SUPPORTED, AnomalyEvent.Type.LEGACY})

            assertEquals(type, mapper.readValue(mapper.writeValueAsString(type), AnomalyEvent.Type.class));

        RevisionCommand cmd = new RevisionCommand("s","r","t",1,2,RevisionCommand.MERGE_ENTITY,null,null,"c",null,null,null,null,"rev",null,null,null,.9,java.util.Map.of(),mapper.readTree("{\"b\":2,\"a\":1}"),java.util.List.of(),"p","old");

        RevisionCommand copy=mapper.readValue(mapper.writeValueAsString(cmd),RevisionCommand.class);

        assertEquals("rev",copy.revisionId()); assertEquals("old",copy.rollbackOf()); assertEquals(cmd.payloadHash(),copy.payloadHash());

    }

    @Test public void legacyConstructorAritiesRemainAvailable() {
        assertArities(TrackState.class, 18, 14);
        assertArities(AlertState.class, 12, 8);
        assertArities(AnomalyEvent.class, 12, 6);
        assertArities(RevisionCommand.class, 13, 11, 7);
        assertArities(RevisionReceipt.class, 10);
        assertArities(SlowSinkEvent.class, 9);
        assertArities(FastSinkEvent.class, 8);
    }

    private static void assertArities(Class<?> type, int... arities) {
        java.util.Set<Integer> actual = java.util.Arrays.stream(type.getDeclaredConstructors())
                .map(java.lang.reflect.Constructor::getParameterCount).collect(java.util.stream.Collectors.toSet());
        for (int arity : arities) assertTrue(type.getSimpleName() + " missing constructor arity " + arity, actual.contains(arity));
    }

    @Test public void newAnomalyQuadrantsAndUnassociatedSummaryRoundTrip() throws Exception {
        AnomalyEvent.UnassociatedRadarSummary radar = new AnomalyEvent.UnassociatedRadarSummary(
                10L, 9L, 11L, 1.0, 2.0, 3.0, 4.0, -1.0, 1.0, 0.8, java.util.List.of(1), java.util.List.of("raw"), false, false);
        for (AnomalyEvent.Type type : new AnomalyEvent.Type[]{AnomalyEvent.Type.BOTH_SUPPORTED, AnomalyEvent.Type.VISION_ONLY,
                AnomalyEvent.Type.RADAR_ONLY, AnomalyEvent.Type.NEITHER_SUPPORTED}) {
            AnomalyEvent e = new AnomalyEvent("s", "r", "t", 10, type, "d", null, null, null, null, null,
                    null, "w", 9L, 11L, null, radar, null, "p");
            AnomalyEvent copy = mapper.readValue(mapper.writeValueAsString(e), AnomalyEvent.class);
            assertEquals(type, copy.type()); assertEquals(radar, copy.unassociatedRadarSummary());
        }
    }

}

