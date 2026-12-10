package org.example.marine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** Deterministic counterpart of fusion.py; the caller owns and checkpoints state. */
public final class MarineFusionLogic {
    public static final ObjectMapper JSON = new ObjectMapper();
    private static final List<String> MODALITIES = List.of("navigation", "sonar", "optical");
    private static final double RADIUS = 6378137.0;
    private MarineFusionLogic() {}

    public static ObjectNode object(Object... pairs) {
        ObjectNode node = JSON.createObjectNode();
        for (int i=0; i<pairs.length; i+=2) node.set(pairs[i].toString(), JSON.valueToTree(pairs[i+1]));
        return node;
    }
    private static ArrayNode array(Object... values) {
        ArrayNode node = JSON.createArrayNode();
        for(Object value: values) node.add(JSON.valueToTree(value));
        return node;
    }
    private static ObjectNode obj(JsonNode node) { return (ObjectNode)node; }
    private static double n(JsonNode node, String field) { return node.path(field).asDouble(); }
    private static String s(JsonNode node, String field) { return node.path(field).asText(); }
    private static void require(boolean value, String message) {
        if (!value) throw new IllegalArgumentException(message);
    }
    public static String canonical(JsonNode node) {
        if(node.isObject()) {
            TreeMap<String,String> values=new TreeMap<>();
            node.fields().forEachRemaining(e->values.put(e.getKey(),canonical(e.getValue())));
            return "{"+String.join(",", values.entrySet().stream().map(e->{
                try {return JSON.writeValueAsString(e.getKey())+":"+e.getValue();}
                catch(Exception error) {throw new IllegalArgumentException(error);}
            }).toList())+"}";
        }
        if(node.isArray()) {
            List<String> values=new ArrayList<>(); node.forEach(v->values.add(canonical(v)));
            return "["+String.join(",",values)+"]";
        }
        return node.toString();
    }
    public static String hash(String value) {
        try {return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));}
        catch(Exception e) {throw new IllegalStateException(e);}
    }
    public static String configHash(JsonNode config) {
        return hash(canonical(object("tolerance",config.path("alignment_tolerance_ms"),"scene",config.path("synthetic_test_scene"))));
    }
    public static ObjectNode initial(JsonNode config) {
        return object("state_version",1,"config_hash",configHash(config),"latest",object(),
                "last_time_ms",-1L,"last_source_index",-1L,"origin",null,
                "synthetic_tracks",object("surface",object(),"underwater",object()),
                "synthetic_track_seq",object("surface",0,"underwater",0),
                "seen",object(),"accepted",0L,"emitted",0L,"last_snapshot_id",null);
    }
    /** Exclude volatile transport timing, while retaining model/config/pixel identity. */
    public static String businessHash(JsonNode event) {
        ObjectNode business=event.deepCopy();
        JsonNode processing=business.get("processing");
        if(processing!=null && processing.isObject()) obj(processing).remove(List.of("preprocess_seconds","inference_seconds","host"));
        return hash(canonical(business));
    }

    /** Mutates only the explicitly supplied state, returning a snapshot on optical anchors. */
    public static ObjectNode ingest(ObjectNode state, JsonNode event, JsonNode config) {
        require(state.path("state_version").asInt()==1,"unsupported fusion state version");
        require(s(state,"config_hash").equals(configHash(config)),"fusion configuration changed across restore");
        String modality=s(event,"modality"), id=s(event,"event_id");
        require(MODALITIES.contains(modality),"unknown modality "+modality);
        require(!id.isBlank() && !s(event,"platform_id").isBlank() && !s(event,"replay_id").isBlank(),"missing input identity");
        require(event.path("source_key").equals(array(event.path("platform_id"),event.path("sensor_id")))
                && s(event,"fusion_key").equals(s(event,"platform_id")),"inconsistent input key");
        String fingerprint=businessHash(event);
        ObjectNode seen=obj(state.path("seen"));
        if(seen.has(id)) {
            require(seen.path(id).asText().equals(fingerprint),"event identity collision "+id);
            return null;
        }
        long time=event.path("event_time_ms").asLong();
        require(time>=state.path("last_time_ms").asLong(),"fusion input out of event-time order");
        if(event.has("source_index")) {
            require(event.path("source_index").asLong()>state.path("last_source_index").asLong(),"stale/changed source index "+id);
            state.put("last_source_index",event.path("source_index").asLong());
        }
        state.put("last_time_ms",time);
        state.put("accepted",state.path("accepted").asLong()+1);
        seen.put(id,fingerprint);
        while(seen.size()>512) seen.remove(seen.fieldNames().next());
        ObjectNode latest=obj(state.path("latest")); latest.set(modality,event.deepCopy());
        if(!"optical".equals(modality)) return null;
        ObjectNode selected=object("optical",latest.path("optical"));
        for(String name:List.of("navigation","sonar")) {
            JsonNode candidate=latest.get(name);
            if(candidate!=null) {
                long age=time-candidate.path("event_time_ms").asLong();
                if(age>=0 && age<=config.path("alignment_tolerance_ms").path(name).asLong()) selected.set(name,candidate);
            }
        }
        ArrayNode missing=JSON.createArrayNode();
        for(String name:MODALITIES) if(!selected.has(name)) missing.add(name);
        ObjectNode nav=selected.has("navigation") ? selected.path("navigation").path("payload").deepCopy() : null;
        if(nav!=null) {
            double lat=n(nav.path("position_wgs84"),"latitude_deg"), lon=n(nav.path("position_wgs84"),"longitude_deg");
            if(state.path("origin").isNull()) state.set("origin",array(lat,lon));
            double lat0=state.path("origin").get(0).asDouble(),lon0=state.path("origin").get(1).asDouble();
            nav.set("local_navigation",object("frame_id","engineering_navigation_local_east_north",
                    "origin_wgs84_deg",array(lat0,lon0),"east_north_m",array(RADIUS*Math.toRadians(lon-lon0)*Math.cos(Math.toRadians(lat0)),RADIUS*Math.toRadians(lat-lat0)),
                    "method","small_area_equirectangular; horizontal_only"));
        }
        JsonNode scene=config.path("synthetic_test_scene");
        ArrayNode surface=targets("optical",selected,nav,state,scene);
        ArrayNode underwater=targets("sonar",selected,nav,state,scene);
        String snapshotId=s(event,"replay_id")+":"+s(event,"platform_id")+":snapshot:"+time;
        ArrayNode links=scene.path("enabled").asBoolean() && nav!=null ? links(surface,underwater,snapshotId,scene.path("cross_domain_pairing")) : JSON.createArrayNode();
        ObjectNode inputs=object(),inputIds=object();
        long maxAge=0;
        for(Iterator<Map.Entry<String,JsonNode>> it=selected.fields();it.hasNext();) {
            var entry=it.next(); JsonNode input=entry.getValue();
            ObjectNode description=object();
            for(String field:List.of("event_id","sample_id","event_time_ms","source_time_us","source_time_precision","source_time_basis","sensor_id")) description.set(field,input.path(field).deepCopy());
            long offset=input.path("event_time_ms").asLong()-time;
            description.put("offset_ms",offset); maxAge=Math.max(maxAge,-offset);
            inputs.set(entry.getKey(),description); inputIds.set(entry.getKey(),input.path("event_id"));
        }
        ObjectNode fusion=object("policy","same_platform_same_replay_causal_time_alignment_and_domain_scene_composition",
                "coordinate_policy",scene.path("enabled").asBoolean()?"synthetic_test_shared_enu_from_navigation_course_and_configured_sensor_extrinsics":"navigation_wgs84_and_local_xy; optical_camera_frame; uatd_sonar_local_horizontal_approximate; no_cross_sensor_world_transform",
                "cross_domain_target_links",links,"cross_domain_association",scene.path("enabled").asBoolean()?"synthetic_nearest_test_pairing":"keep_independent",
                "time_tolerance_ms",config.path("alignment_tolerance_ms"));
        if(scene.path("enabled").asBoolean()) fusion.set("synthetic_test_assumptions",scene.deepCopy());
        Set<String> trackIds=new HashSet<>(); int common=0;
        for(JsonNode target:combined(surface,underwater)) {
            if(target.hasNonNull("track_id")) trackIds.add(s(target,"track_id"));
            if(target.path("geometry").hasNonNull("position_common_m")) common++;
        }
        ObjectNode snapshot=object("schema_version","situation-stream/1.0","event_type","situation_snapshot",
                "snapshot_id",snapshotId,"event_id",snapshotId,"platform_id",event.path("platform_id"),"fusion_key",event.path("fusion_key"),"replay_id",event.path("replay_id"),
                "event_time_ms",time,"reference_time_ms",time,"association_mode",event.path("association_mode"),"time_basis",event.path("time_basis"),
                "inputs",inputs,"input_event_ids",inputIds,"situation",object("ownship",nav,"surface",domain(surface),"underwater",domain(underwater)),
                "fusion",fusion,"quality",object("complete",missing.isEmpty(),"missing_modalities",missing,"max_input_age_ms",maxAge,
                    "surface_metric_position_count",metricCount(surface),"underwater_metric_position_count",metricCount(underwater),
                    "common_frame_position_count",common,"synthetic_track_count",trackIds.size(),"cross_domain_pair_count",links.size()),
                "summary_text","水面观测"+surface.size()+"个，水下观测"+underwater.size()+"个；导航"+(nav!=null?"已配套":"缺失")+"。");
        state.put("last_snapshot_id",snapshotId); state.put("emitted",state.path("emitted").asLong()+1);
        return snapshot;
    }
    private static ObjectNode domain(ArrayNode targets) {
        ObjectNode counts=object();
        for(JsonNode target:targets) {String name=s(target,"class_name"); counts.put(name,counts.path(name).asInt()+1);}
        return object("targets",targets,"target_count",targets.size(),"class_counts",counts);
    }
    private static int metricCount(ArrayNode targets) {
        int count=0; for(JsonNode t:targets) if(t.path("geometry").hasNonNull("position_m")) count++; return count;
    }
    private static List<JsonNode> combined(ArrayNode a,ArrayNode b) {
        List<JsonNode> values=new ArrayList<>();a.forEach(values::add);b.forEach(values::add);return values;
    }
    private static ArrayNode targets(String name,ObjectNode selected,ObjectNode nav,ObjectNode state,JsonNode scene) {
        if(!selected.has(name)) return JSON.createArrayNode();
        String domain=name.equals("optical")?"surface":"underwater";
        JsonNode event=selected.path(name);
        ArrayNode targets=event.path("payload").path("observations").deepCopy();
        for(JsonNode value:targets) {
            ObjectNode target=obj(value);
            target.set("source_event_id",event.path("event_id")); target.set("event_time_ms",event.path("event_time_ms")); target.set("target_id",target.path("observation_id"));
            if(scene.path("enabled").asBoolean() && nav!=null) worldPosition(target,domain,nav,state,scene);
        }
        if(scene.path("enabled").asBoolean() && nav!=null) tracks(domain,targets,state,event.path("event_time_ms").asLong(),scene);
        return targets;
    }
    private static void worldPosition(ObjectNode target,String domain,ObjectNode nav,ObjectNode state,JsonNode scene) {
        ObjectNode g=obj(target.path("geometry")); JsonNode position=g.get("position_m");
        if(domain.equals("surface")&&(position==null||position.isNull())) {
            double distance=n(scene,"surface_fallback_range_m"); ArrayNode fallback=JSON.createArrayNode();
            for(JsonNode component:g.path("unit_ray")) fallback.add(component.asDouble()*distance);
            position=fallback;
            g.setAll(object("kind","synthetic_range_fallback","position_m",position,"range_m",distance,"depth_z_m",position.get(2),
                "depth_method","synthetic_test_fixed_range_along_camera_ray","measurement_basis","synthetic_test_fixture; configured_fallback_range"));
        }
        require(position!=null && !position.isNull(),"missing local position "+s(target,"observation_id"));
        JsonNode calibration=scene.path("sensor_extrinsics_body_m").path(domain.equals("surface")?"optical":"sonar");
        double heading=Math.toRadians(n(nav.path("orientation_reported"),"course")), sensorHeading=heading+Math.toRadians(n(calibration,"yaw_offset_deg"));
        double right=position.get(0).asDouble(),vertical=position.get(1).asDouble(),forward=position.get(2).asDouble();
        if(domain.equals("surface")) vertical=-vertical;
        double ownE=nav.path("local_navigation").path("east_north_m").get(0).asDouble(),ownN=nav.path("local_navigation").path("east_north_m").get(1).asDouble();
        double east=ownE+n(calibration,"right")*Math.cos(heading)+n(calibration,"forward")*Math.sin(heading)+right*Math.cos(sensorHeading)+forward*Math.sin(sensorHeading);
        double north=ownN-n(calibration,"right")*Math.sin(heading)+n(calibration,"forward")*Math.cos(heading)-right*Math.sin(sensorHeading)+forward*Math.cos(sensorHeading);
        double up=n(calibration,"up")+vertical;
        String[] identity=s(target,"source_event_id").split(":",3);
        g.setAll(object("sensor_position_m",position,"position_common_m",array(east,north,up),
                "common_frame_id",s(scene,"coordinate_frame")+":"+identity[0]+":"+identity[1],"position_source","synthetic_test_transform"));
        double lat0=state.path("origin").get(0).asDouble(),lon0=state.path("origin").get(1).asDouble();
        g.set("position_wgs84",object("latitude_deg",lat0+Math.toDegrees(north/RADIUS),"longitude_deg",lon0+Math.toDegrees(east/(RADIUS*Math.cos(Math.toRadians(lat0)))),
                "altitude_m",n(nav.path("position_wgs84"),"reported_altitude_m")+up,"position_source","synthetic_test_transform"));
    }
    private static void tracks(String domain,ArrayNode observations,ObjectNode state,long time,JsonNode scene) {
        JsonNode settings=scene.path("track_association"); ObjectNode tracks=obj(state.path("synthetic_tracks").path(domain));
        List<String> expired=new ArrayList<>(); tracks.fields().forEachRemaining(e->{if(time-e.getValue().path("event_time_ms").asLong()>settings.path("max_gap_ms").asLong())expired.add(e.getKey());}); tracks.remove(expired);
        Set<String> matched=new HashSet<>();
        for(JsonNode value:observations) {
            ObjectNode target=obj(value); JsonNode point=target.path("geometry").path("position_common_m");
            String bestId=null;JsonNode bestPrevious=null;ArrayNode bestDelta=null;double bestDistance=Double.POSITIVE_INFINITY;long bestElapsed=0;
            for(Iterator<Map.Entry<String,JsonNode>> it=tracks.fields();it.hasNext();) {
                var entry=it.next(); String id=entry.getKey();JsonNode previous=entry.getValue();long elapsed=time-previous.path("event_time_ms").asLong();
                if(matched.contains(id)||elapsed<=0||!s(previous,"class_name").equals(s(target,"class_name")))continue;
                ArrayNode delta=JSON.createArrayNode();double squared=0;
                for(int i=0;i<3;i++){double d=point.get(i).asDouble()-previous.path("position_common_m").get(i).asDouble();delta.add(d);squared+=d*d;}
                double distance=Math.sqrt(squared),gate=n(settings,"base_gate_m")+n(settings,"max_speed_mps")*elapsed/1000;
                if(distance<=gate && (distance<bestDistance || (distance==bestDistance&&(bestId==null||id.compareTo(bestId)<0)))) {
                    bestId=id;bestPrevious=previous;bestDelta=delta;bestDistance=distance;bestElapsed=elapsed;
                }
            }
            if(bestId!=null) target.set("track_motion",object("previous_observation_id",bestPrevious.path("observation_id"),"delta_common_m",bestDelta,"elapsed_ms",bestElapsed,
                    "speed_mps",bestDistance/(bestElapsed/1000.0),"basis","synthetic_nearest_neighbor"));
            else {
                ObjectNode seq=obj(state.path("synthetic_track_seq"));int next=seq.path(domain).asInt()+1;seq.put(domain,next);
                String[] identity=s(target,"source_event_id").split(":",3);
                bestId=identity[0]+":"+identity[1]+":"+domain+":synthetic-track-"+String.format(Locale.ROOT,"%04d",next);
                target.set("track_motion",object("previous_observation_id",null,"delta_common_m",null,"elapsed_ms",null,"speed_mps",null,"basis","synthetic_track_start"));
            }
            target.put("track_id",bestId);target.put("track_id_basis","synthetic_nearest_neighbor");matched.add(bestId);
            tracks.set(bestId,object("observation_id",target.path("observation_id"),"class_name",target.path("class_name"),"position_common_m",point,"event_time_ms",time));
        }
    }
    private record Pair(double distance,JsonNode surface,JsonNode underwater) {}
    private static ArrayNode links(ArrayNode surface,ArrayNode underwater,String snapshotId,JsonNode settings) {
        for(JsonNode target:combined(surface,underwater)) {obj(target).put("cross_domain_link_status","no_counterpart_in_snapshot");obj(target).set("cross_domain_link_ids",JSON.createArrayNode());}
        List<Pair> pairs=new ArrayList<>();
        for(JsonNode a:surface) for(JsonNode b:underwater) {
            double squared=0;for(int i=0;i<3;i++){double delta=a.path("geometry").path("position_common_m").get(i).asDouble()-b.path("geometry").path("position_common_m").get(i).asDouble();squared+=delta*delta;}
            pairs.add(new Pair(Math.sqrt(squared),a,b));
        }
        pairs.sort(Comparator.comparingDouble(Pair::distance).thenComparing(p->s(p.surface,"observation_id")).thenComparing(p->s(p.underwater,"observation_id")));
        Set<String> usedSurface=new HashSet<>(),usedUnderwater=new HashSet<>();ArrayNode result=JSON.createArrayNode();
        for(Pair pair:pairs) {
            String surfaceId=s(pair.surface,"observation_id"),underwaterId=s(pair.underwater,"observation_id");
            if(usedSurface.contains(surfaceId)||usedUnderwater.contains(underwaterId))continue;
            String linkId=snapshotId+":synthetic-link:"+result.size();
            result.add(object("link_id",linkId,"surface_observation_id",surfaceId,"underwater_observation_id",underwaterId,
                    "surface_track_id",pair.surface.path("track_id"),"underwater_track_id",pair.underwater.path("track_id"),"distance_m",pair.distance,
                    "relation","synthetic_spatial_test_pair","identity_status","synthetic_unverified","physical_identity_claimed",false,"association_basis","greedy_nearest_pair_per_snapshot; test_fixture_only"));
            for(JsonNode target:List.of(pair.surface,pair.underwater)){obj(target).put("cross_domain_link_status","synthetically_paired");((ArrayNode)target.path("cross_domain_link_ids")).add(linkId);}
            usedSurface.add(surfaceId);usedUnderwater.add(underwaterId);
            if(result.size()>=settings.path("max_pairs").asInt(4))break;
        }
        return result;
    }
}
