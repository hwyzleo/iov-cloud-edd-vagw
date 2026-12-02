package net.hwyz.iov.cloud.edd.vagw.application.rvo;

import java.util.Map;
import java.util.Optional;

/**
 * RVO payload_type 方向登记（PAR-PROTO-DSN-CR-012 / EDD-VAGW-DSN-CR-021 §18.3）。
 * <p>
 * PAR-PROTO baseline 对每个 {@code vehicle.rvo.v1.*} 精确固定了方向：
 * {@code RemoteOperationRequest} 仅下行（TSP→VAGW→TBOX），其余四类仅上行（TBOX→VAGW→TSP）。
 * VAGW 不解析业务 payload，但必须拒绝「方向与 payload_type 不符」的报文——
 * 它属于协议级契约违背，按 {@code PAYLOAD_TYPE_DENIED} 进 DLQ。
 * </p>
 * <p>
 * 不参与判定：{@code message_kind}（设计明确其不参与拒收，仅观测）。
 * 未登记的新 payload_type（PAR-PROTO 后续新增）返回 {@link Optional#empty()}：方向未知，
 * 交由 registry 门禁处理，不因方向未知而提前拒绝（前向兼容）。
 * </p>
 */
public final class RvoPayloadTypes {

    /** 报文方向（相对车端：上行 = 车端上报，下行 = 云端下发） */
    public enum Direction {
        UPLINK,
        DOWNLINK
    }

    public static final String REMOTE_OPERATION_REQUEST = "vehicle.rvo.v1.RemoteOperationRequest";
    public static final String REMOTE_OPERATION_ACK = "vehicle.rvo.v1.RemoteOperationAck";
    public static final String REMOTE_OPERATION_PROGRESS = "vehicle.rvo.v1.RemoteOperationProgress";
    public static final String REMOTE_OPERATION_RESULT = "vehicle.rvo.v1.RemoteOperationResult";
    public static final String VEHICLE_STATE_REPORT = "vehicle.rvo.v1.VehicleStateReport";

    private static final Map<String, Direction> DIRECTIONS = Map.of(
            REMOTE_OPERATION_REQUEST, Direction.DOWNLINK,
            REMOTE_OPERATION_ACK, Direction.UPLINK,
            REMOTE_OPERATION_PROGRESS, Direction.UPLINK,
            REMOTE_OPERATION_RESULT, Direction.UPLINK,
            VEHICLE_STATE_REPORT, Direction.UPLINK);

    private RvoPayloadTypes() {
    }

    /** 精确方向的 payload_type；未登记类型返回空（方向未知）。 */
    public static Optional<Direction> directionOf(String payloadType) {
        if (payloadType == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(DIRECTIONS.get(payloadType));
    }

    /** 是否登记为 RVO payload_type（用于测试/诊断，不代替 registry 门禁）。 */
    public static boolean isRegistered(String payloadType) {
        return payloadType != null && DIRECTIONS.containsKey(payloadType);
    }
}
