package net.hwyz.iov.cloud.edd.vagw.infrastructure;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import vehicle.common.v1.Envelope;
import vagw.v1.Delivery;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * 协议契约启动门禁（EDD-VAGW-DSN-CR-006 §5/§8.3，fail-closed）。
 * <p>
 * 启动时校验：common artifact 坐标与 DescriptorSet、PayloadType registry sha、protocol major、
 * proto-vagw 坐标与 proto/DescriptorSet sha、生成 package／字段号／枚举值。任一漂移即启动失败，
 * 不从 VEH-PROTO、本地源码或缓存副本兜底。VAGW 不手写第二份业务消息目录。
 * </p>
 * <p>
 * 校验来源：classpath 内嵌的 {@code META-INF/vagw/proto-manifest.json}（PAR-PROTO 发布值 verbatim
 * 记录）与 {@code META-INF/vagw/payload-type-registry.txt}；DescriptorSet 由生成类的
 * FileDescriptor 现场构造（注入 json_name 后与原 proto 序列化一致）。
 * </p>
 */
@Slf4j
@Component
public class ProtocolContractGuard {

    private static final String MANIFEST_PATH = "META-INF/vagw/proto-manifest.json";
    private static final String REGISTRY_PATH = "META-INF/vagw/payload-type-registry.txt";
    private static final String DELIVERY_PROTO_PATH = "vagw/v1/delivery.proto";
    private static final String DELIVERY_PROFILES_PATH = "META-INF/vagw/vagw-delivery-profiles.json";

    /** delivery profile registry 的语义类型（PAR-PROTO-DSN-CR-013 §4.3） */
    public static final String DELIVERY_SEMANTIC_TYPE = "vagw.v1.GatewayDeliveryStatus";
    /** FOTA profile 受控 stage（PAR-PROTO-DSN-CR-013 §4.2） */
    public static final String STAGE_FOTA_DOWNLINK_RECEIVED = "DOWNLINK_RECEIVED";
    public static final String STAGE_FOTA_MQTT_PUBLISHED = "MQTT_PUBLISHED";

    /** 生成类型的字段顺序快照（字段号 1～9，PAR-PROTO-DSN-CR-013 §4.1） */
    private static final String[][] DELIVERY_FIELD_SNAPSHOT = {
            {"1", "original_message_id", "STRING"},
            {"2", "correlation_id", "STRING"},
            {"3", "vin", "STRING"},
            {"4", "stage", "STRING"},
            {"5", "outcome", "ENUM"},
            {"6", "reason", "STRING"},
            {"7", "retryable", "BOOL"},
            {"8", "retry_after_ms", "INT64"},
            {"9", "occurred_at_ms", "INT64"}
    };
    private static final String COMMON_POM_PROPS =
            "META-INF/maven/net.hwyz.iov.cloud.proto/proto-vehicle-common/pom.properties";
    private static final String VAGW_POM_PROPS =
            "META-INF/maven/net.hwyz.iov.cloud.proto/proto-vagw/pom.properties";

    private final ObjectMapper objectMapper;
    private final int configuredProtocolMajor;

    private Manifest manifest;
    private Set<String> payloadTypes = Set.of();
    private DeliveryProfileRegistry deliveryProfiles;

    public ProtocolContractGuard(ObjectMapper objectMapper,
                                 @Value("${vagw.fota.protocol-major:1}") int configuredProtocolMajor) {
        this.objectMapper = objectMapper;
        this.configuredProtocolMajor = configuredProtocolMajor;
    }

    @PostConstruct
    public void verify() {
        try {
            manifest = objectMapper.readValue(
                    new ClassPathResource(MANIFEST_PATH).getInputStream(), Manifest.class);
            payloadTypes = readRegistry();

            log.info("Protocol contract guard: parProtoRelease={}, protocolMajor={}",
                    manifest.parProtoRelease, manifest.protocolMajor);

            // 1. 配置 major 与 Manifest 一致
            assertValue("protocol major", configuredProtocolMajor, manifest.protocolMajor);

            // 2. common artifact 坐标
            Properties commonProps = readPomProperties(COMMON_POM_PROPS);
            assertValue("common artifactId", commonProps.getProperty("artifactId"), "proto-vehicle-common");
            assertValue("common version", commonProps.getProperty("version"), versionOf(manifest.common.coordinates));

            // 3. common DescriptorSet sha（现场构造，含 json_name）
            assertSha("common descriptor", descriptorSetBytes(Envelope.getDescriptor()),
                    manifest.common.descriptorSha256);

            // 4. PayloadType registry sha
            assertSha("payload type registry",
                    new ClassPathResource(REGISTRY_PATH).getInputStream().readAllBytes(),
                    manifest.common.payloadTypeRegistrySha256);

            // 5. proto-vagw 坐标
            Properties vagwProps = readPomProperties(VAGW_POM_PROPS);
            assertValue("proto-vagw artifactId", vagwProps.getProperty("artifactId"), "proto-vagw");
            assertValue("proto-vagw version", vagwProps.getProperty("version"), versionOf(manifest.protoVagw.coordinates));

            // 6. proto-vagw proto 源 sha（jar 内打包的 delivery.proto）
            assertSha("proto-vagw proto", readResource(DELIVERY_PROTO_PATH), manifest.protoVagw.protoSha256);

            // 7. proto-vagw DescriptorSet sha
            assertSha("proto-vagw descriptor", descriptorSetBytes(Delivery.getDescriptor()),
                    manifest.protoVagw.descriptorSha256);

            // 8. delivery profile registry：hash + 结构 + 分域 stage + 条件 presence + JSON 扩展
            byte[] registryBytes = readResource(DELIVERY_PROFILES_PATH);
            assertSha("delivery profile registry", registryBytes,
                    manifest.deliveryProfileRegistry.sha256);
            deliveryProfiles = parseDeliveryProfiles(registryBytes);
            assertDeliveryProfiles(deliveryProfiles);

            // 9. 生成类型字段号/枚举值/presence 快照校验（防止生成 package/字段号/枚举漂移）
            assertDeliveryContract();

            log.info("Protocol contract guard: ALL CHECKS PASSED (common + proto-vagw + delivery profiles: {})",
                    deliveryProfiles.profiles.keySet());
        } catch (Exception e) {
            throw new IllegalStateException("Protocol contract guard FAILED (fail-closed): " + e.getMessage(), e);
        }
    }

    public Set<String> payloadTypes() {
        return payloadTypes;
    }

    /**
     * 已锁定的 delivery profile registry（PAR-PROTO-DSN-CR-013 §4.3 / EDD-VAGW-DSN-CR-022）。
     *
     * @throws IllegalStateException 启动门禁尚未通过时
     */
    public DeliveryProfileRegistry deliveryProfiles() {
        if (deliveryProfiles == null) {
            throw new IllegalStateException("Protocol contract guard not verified yet");
        }
        return deliveryProfiles;
    }

    public int protocolMajor() {
        return manifest.protocolMajor;
    }

    public String parProtoRelease() {
        return manifest.parProtoRelease;
    }

    // ------------------------------------------------------------------
    // 校验辅助
    // ------------------------------------------------------------------

    /** 断言实际 DescriptorSet bytes 与期望 sha 一致（fail-closed）。 */
    public static void assertSha(String label, byte[] actualBytes, String expectedSha) {
        String actual = sha256(actualBytes);
        if (!expectedSha.equalsIgnoreCase(actual)) {
            throw new IllegalStateException(
                    "descriptor/proto drift for [" + label + "]: expected sha=" + expectedSha + " actual=" + actual);
        }
    }

    private static void assertValue(String label, Object actual, Object expected) {
        if (expected == null || !expected.toString().equals(String.valueOf(actual))) {
            throw new IllegalStateException(
                    "mismatch for [" + label + "]: expected=" + expected + " actual=" + actual);
        }
    }

    /**
     * 生成类型契约快照（EDD-VAGW-DSN-CR-022 §4.2）：字段号 1～9 名称/类型、字段 1/2/8 的
     * {@code proto3_optional} 与 synthetic oneof、{@code hasOriginalMessageId()}、Outcome 0～3。
     */
    private static void assertDeliveryContract() {
        Descriptors.Descriptor descriptor = Delivery.GatewayDeliveryStatus.getDescriptor();
        if (descriptor.getFields().size() != DELIVERY_FIELD_SNAPSHOT.length) {
            throw new IllegalStateException("proto-vagw GatewayDeliveryStatus field drift (expected exactly "
                    + DELIVERY_FIELD_SNAPSHOT.length + " fields, actual " + descriptor.getFields().size() + ")");
        }
        for (int i = 0; i < DELIVERY_FIELD_SNAPSHOT.length; i++) {
            Descriptors.FieldDescriptor field = descriptor.getFields().get(i);
            String[] expected = DELIVERY_FIELD_SNAPSHOT[i];
            if (field.getNumber() != Integer.parseInt(expected[0])
                    || !field.getName().equals(expected[1])
                    || !field.getType().name().equals(expected[2])) {
                throw new IllegalStateException("proto-vagw GatewayDeliveryStatus field #" + (i + 1)
                        + " drift (expected " + Arrays.toString(expected) + ", actual "
                        + field.getNumber() + "/" + field.getName() + "/" + field.getType() + ")");
            }
        }

        // 字段 1/2/8 必须为 proto3_optional，且具备 synthetic oneof
        for (int number : new int[]{1, 2, 8}) {
            Descriptors.FieldDescriptor field = descriptor.findFieldByNumber(number);
            if (!field.toProto().getProto3Optional() || field.getContainingOneof() == null
                    || !field.getContainingOneof().isSynthetic()) {
                throw new IllegalStateException("proto-vagw GatewayDeliveryStatus field #" + number
                        + " must be proto3_optional with synthetic oneof");
            }
        }
        for (int number : new int[]{3, 4, 5, 6, 7, 9}) {
            Descriptors.FieldDescriptor field = descriptor.findFieldByNumber(number);
            if (field.toProto().getProto3Optional()) {
                throw new IllegalStateException("proto-vagw GatewayDeliveryStatus field #" + number
                        + " must not be proto3_optional");
            }
        }

        // absent 与显式 empty 必须是不同 wire bytes，且生成 API 暴露 hasOriginalMessageId()
        byte[] absent = Delivery.GatewayDeliveryStatus.newBuilder().setVin("VIN").build().toByteArray();
        byte[] empty = Delivery.GatewayDeliveryStatus.newBuilder().setVin("VIN")
                .setOriginalMessageId("").build().toByteArray();
        if (Arrays.equals(absent, empty)) {
            throw new IllegalStateException("proto-vagw original_message_id presence is not observable "
                    + "(absent and explicit empty share the same wire bytes)");
        }
        try {
            Delivery.GatewayDeliveryStatus.class.getMethod("hasOriginalMessageId");
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException("proto-vagw generated API lacks hasOriginalMessageId()", e);
        }

        if (Delivery.Outcome.getDescriptor().getValues().size() != 4
                || Delivery.Outcome.OUTCOME_UNSPECIFIED.getNumber() != 0
                || Delivery.Outcome.OUTCOME_ACCEPTED.getNumber() != 1
                || Delivery.Outcome.OUTCOME_REJECTED.getNumber() != 2
                || Delivery.Outcome.OUTCOME_UNKNOWN.getNumber() != 3) {
            throw new IllegalStateException("proto-vagw Outcome enum drift (expected OUTCOME_UNSPECIFIED=0..OUTCOME_UNKNOWN=3)");
        }
    }

    // ------------------------------------------------------------------
    // delivery profile registry（PAR-PROTO-DSN-CR-013 §4.2～§4.4 / EDD-VAGW-DSN-CR-022）
    // ------------------------------------------------------------------

    private DeliveryProfileRegistry parseDeliveryProfiles(byte[] bytes) throws IOException {
        JsonNode root = objectMapper.readTree(bytes);
        int schemaVersion = root.path("schema_version").asInt(-1);
        String semanticType = root.path("semantic_type").asText("");
        Map<String, DeliveryProfile> profiles = new LinkedHashMap<>();
        JsonNode profileNodes = root.path("profiles");
        profileNodes.fieldNames().forEachRemaining(name -> {
            JsonNode node = profileNodes.get(name);
            JsonNode presence = node.path("original_message_id");
            boolean requiredNonEmpty = presence.isTextual();
            profiles.put(name, new DeliveryProfile(
                    node.path("topic").asText(""),
                    node.path("encoding").asText(""),
                    node.path("kafka_key").asText(""),
                    node.path("producer").asText(""),
                    node.path("consumer").asText(""),
                    textSet(node.path("allowed_stages")),
                    textSet(presence.path("required_non_empty_stages")),
                    textSet(presence.path("absent_allowed_stages")),
                    textSet(node.path("json_extensions")),
                    requiredNonEmpty,
                    requiredNonEmpty ? presence.asText("") : ""));
        });
        return new DeliveryProfileRegistry(schemaVersion, semanticType, profiles);
    }

    /**
     * registry 结构门禁：两 profile 精确、stage 词表互斥、条件 presence 覆盖全部 stage、
     * 唯一 JSON 扩展。新增 stage/扩展必须走契约变更，不在此处放宽。
     */
    private static void assertDeliveryProfiles(DeliveryProfileRegistry registry) {
        if (registry.schemaVersion != 1) {
            throw new IllegalStateException("delivery profile registry schema_version must be 1 (actual "
                    + registry.schemaVersion + ")");
        }
        if (!DELIVERY_SEMANTIC_TYPE.equals(registry.semanticType)) {
            throw new IllegalStateException("delivery profile registry semantic_type mismatch (expected "
                    + DELIVERY_SEMANTIC_TYPE + ", actual " + registry.semanticType + ")");
        }
        if (!registry.profiles.keySet().equals(new LinkedHashSet<>(List.of("fota", "rvo")))) {
            throw new IllegalStateException("delivery profile registry must declare exactly [fota, rvo] (actual "
                    + registry.profiles.keySet() + ")");
        }

        DeliveryProfile fota = registry.profiles.get("fota");
        assertProfileBasics("fota", fota, "PROTOBUF", "IOV-OTA");
        if (!fota.allowedStages.equals(new LinkedHashSet<>(List.of(
                STAGE_FOTA_DOWNLINK_RECEIVED, STAGE_FOTA_MQTT_PUBLISHED)))) {
            throw new IllegalStateException("fota profile allowed_stages drift (actual " + fota.allowedStages + ")");
        }
        if (!fota.originalMessageIdRequiredNonEmpty || !"REQUIRED_NON_EMPTY".equals(fota.originalMessageIdRule)) {
            throw new IllegalStateException("fota profile original_message_id must be REQUIRED_NON_EMPTY");
        }
        if (!fota.requiredNonEmptyStages.isEmpty() || !fota.absentAllowedStages.isEmpty()
                || !fota.jsonExtensions.isEmpty()) {
            throw new IllegalStateException("fota profile must not declare conditional presence or JSON extensions");
        }

        DeliveryProfile rvo = registry.profiles.get("rvo");
        assertProfileBasics("rvo", rvo, "JSON", "IOV-TSP");
        if (!rvo.allowedStages.equals(new LinkedHashSet<>(List.of(
                "DOWNLINK_RECEIVED", "WAKE_GATE", "SESSION_RECOVERY")))) {
            throw new IllegalStateException("rvo profile allowed_stages drift (actual " + rvo.allowedStages + ")");
        }
        if (!rvo.requiredNonEmptyStages.equals(Set.of("DOWNLINK_RECEIVED"))) {
            throw new IllegalStateException("rvo profile required_non_empty_stages drift (actual "
                    + rvo.requiredNonEmptyStages + ")");
        }
        if (!rvo.absentAllowedStages.equals(new LinkedHashSet<>(List.of("WAKE_GATE", "SESSION_RECOVERY")))) {
            throw new IllegalStateException("rvo profile absent_allowed_stages drift (actual "
                    + rvo.absentAllowedStages + ")");
        }
        Set<String> presenceCoverage = new HashSet<>(rvo.requiredNonEmptyStages);
        presenceCoverage.addAll(rvo.absentAllowedStages);
        if (!presenceCoverage.equals(rvo.allowedStages)) {
            throw new IllegalStateException("rvo profile conditional presence must cover every stage exactly once ("
                    + "coverage=" + presenceCoverage + ", allowed=" + rvo.allowedStages + ")");
        }
        if (rvo.requiredNonEmptyStages.stream().anyMatch(rvo.absentAllowedStages::contains)) {
            throw new IllegalStateException("rvo profile presence rule sets must be disjoint");
        }
        if (!rvo.jsonExtensions.equals(Set.of("gateway_trace_id"))) {
            throw new IllegalStateException("rvo profile json_extensions must be exactly [gateway_trace_id] (actual "
                    + rvo.jsonExtensions + ")");
        }
        // 两个 profile 共享 DOWNLINK_RECEIVED，但不得越界：FOTA-only 的 MQTT_PUBLISHED 不得进 RVO，反之亦然
        if (rvo.allowedStages.contains(STAGE_FOTA_MQTT_PUBLISHED)) {
            throw new IllegalStateException("rvo profile must not declare FOTA-only stage "
                    + STAGE_FOTA_MQTT_PUBLISHED);
        }
        if (fota.allowedStages.contains("WAKE_GATE") || fota.allowedStages.contains("SESSION_RECOVERY")) {
            throw new IllegalStateException("fota profile must not declare RVO-only stages (actual "
                    + fota.allowedStages + ")");
        }
    }

    private static void assertProfileBasics(String profileName, DeliveryProfile profile,
                                            String encoding, String consumer) {
        if (profile == null) {
            throw new IllegalStateException("delivery profile registry missing profile: " + profileName);
        }
        if (profile.topic.isBlank() || !profile.encoding.equals(encoding)
                || !profile.kafkaKey.equals("VIN") || !profile.producer.equals("VAGW")
                || !profile.consumer.equals(consumer)) {
            throw new IllegalStateException("delivery profile registry " + profileName
                    + " basics drift (topic/encoding/key/producer/consumer)");
        }
    }

    private static Set<String> textSet(JsonNode node) {
        Set<String> values = new LinkedHashSet<>();
        if (node != null && node.isArray()) {
            node.forEach(item -> values.add(item.asText("")));
        }
        return values;
    }

    /**
     * 由生成类 FileDescriptor 构造 DescriptorSet bytes（注入 json_name，与 protoc
     * --descriptor_set_out 序列化一致，供 sha 比对）。
     */
    public static byte[] descriptorSetBytes(Descriptors.FileDescriptor fd) {
        DescriptorProtos.FileDescriptorProto fileProto =
                injectJsonName(fd, fd.toProto());
        return DescriptorProtos.FileDescriptorSet.newBuilder().addFile(fileProto).build().toByteArray();
    }

    private static DescriptorProtos.FileDescriptorProto injectJsonName(
            Descriptors.FileDescriptor fd, DescriptorProtos.FileDescriptorProto proto) {
        DescriptorProtos.FileDescriptorProto.Builder b = proto.toBuilder();
        for (int i = 0; i < proto.getMessageTypeCount(); i++) {
            b.setMessageType(i, injectJsonNameMsg(fd.getMessageTypes().get(i), proto.getMessageType(i)));
        }
        return b.build();
    }

    private static DescriptorProtos.DescriptorProto injectJsonNameMsg(
            Descriptors.Descriptor d, DescriptorProtos.DescriptorProto proto) {
        DescriptorProtos.DescriptorProto.Builder b = proto.toBuilder();
        for (int i = 0; i < proto.getFieldCount(); i++) {
            b.setField(i, proto.getField(i).toBuilder()
                    .setJsonName(d.getFields().get(i).getJsonName()).build());
        }
        for (int i = 0; i < proto.getNestedTypeCount(); i++) {
            b.setNestedType(i, injectJsonNameMsg(d.getNestedTypes().get(i), proto.getNestedType(i)));
        }
        return b.build();
    }

    public static String sha256(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return java.util.HexFormat.of().formatHex(md.digest(bytes));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private Set<String> readRegistry() throws IOException {
        List<String> lines = new String(
                new ClassPathResource(REGISTRY_PATH).getInputStream().readAllBytes(),
                StandardCharsets.UTF_8).lines()
                .map(String::trim)
                .filter(l -> !l.isEmpty())
                .toList();
        return new HashSet<>(lines);
    }

    private Properties readPomProperties(String path) throws IOException {
        Properties props = new Properties();
        try (InputStream in = readResourceStream(path)) {
            props.load(in);
        }
        return props;
    }

    private byte[] readResource(String path) throws IOException {
        try (InputStream in = readResourceStream(path)) {
            return in.readAllBytes();
        }
    }

    private InputStream readResourceStream(String path) throws IOException {
        InputStream in = getClass().getClassLoader().getResourceAsStream(path);
        if (in == null) {
            throw new IOException("classpath resource not found: " + path);
        }
        return in;
    }

    private static String versionOf(String coordinates) {
        return coordinates.substring(coordinates.lastIndexOf(':') + 1);
    }

    // ------------------------------------------------------------------
    // Manifest 结构（PAR-PROTO 发布值 verbatim 记录）
    // ------------------------------------------------------------------

    public static class Manifest {
        public String parProtoRelease;
        public int protocolMajor;
        public CommonManifest common;
        public ProtoVagwManifest protoVagw;
        public DeliveryProfileRegistryManifest deliveryProfileRegistry;
    }

    public static class CommonManifest {
        public String coordinates;
        public String descriptorSha256;
        public String payloadTypeRegistrySha256;
    }

    public static class ProtoVagwManifest {
        public String coordinates;
        public String protoSha256;
        public String descriptorSha256;
    }

    public static class DeliveryProfileRegistryManifest {
        public String path;
        public String upstreamPath;
        public String sha256;
        public String semanticType;
        public int profileCount;
    }

    /** 已锁定的 delivery profile registry（解析结果，供运行时一致性校验复用）。 */
    public record DeliveryProfileRegistry(int schemaVersion, String semanticType,
                                          Map<String, DeliveryProfile> profiles) {

        public DeliveryProfile profile(String name) {
            DeliveryProfile profile = profiles.get(name);
            if (profile == null) {
                throw new IllegalStateException("delivery profile registry missing profile: " + name);
            }
            return profile;
        }
    }

    /** 单个传输 profile（Topic/stage/条件 presence/JSON 扩展）。 */
    public record DeliveryProfile(String topic, String encoding, String kafkaKey, String producer,
                                  String consumer, Set<String> allowedStages,
                                  Set<String> requiredNonEmptyStages, Set<String> absentAllowedStages,
                                  Set<String> jsonExtensions, boolean originalMessageIdRequiredNonEmpty,
                                  String originalMessageIdRule) {
    }
}
