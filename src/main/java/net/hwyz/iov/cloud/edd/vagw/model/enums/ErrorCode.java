package net.hwyz.iov.cloud.edd.vagw.model.enums;

import lombok.Getter;
import lombok.RequiredArgsConstructor;

@Getter
@RequiredArgsConstructor
public enum ErrorCode {
    DEVICE_UNKNOWN(804001, "device_sn 未知 / 未绑定 VIN"),
    DEVICE_BLOCKED(804002, "设备停用 / 黑名单 / 证书吊销，拒绝接入"),
    IDENTITY_MISMATCH(804003, "身份与报文 device_sn 不一致（越权）"),
    INVALID_ENVELOPE(804004, "报文头非法 / 解析失败"),
    PAYLOAD_DECODE_FAILED(804005, "payload 解码失败"),
    ROUTE_UNAVAILABLE(804006, "路由目标（Kafka）不可用"),
    VEHICLE_OFFLINE(804007, "下行目标车辆离线"),
    VIN_UNAUTHORIZED(804008, "下行目标 VIN 未知 / 未绑定 / 无权限"),
    ACL_SYNC_FAILED(804009, "ACL 下发 / 同步失败"),
    DEPENDENCY_UNAVAILABLE(804010, "依赖服务不可用（VIAM / keyprov）"),
    MESSAGE_EXPIRED(804011, "下行消息过期（TTL 超时）"),
    MQTT_PUBLISH_FAILED(804012, "MQTT 下行发布失败"),
    BINDING_CONFLICT(804013, "绑定冲突（同 VIN 多条 ACTIVE TBOX）"),
    BINDING_DEPENDENCY_UNAVAILABLE(804014, "绑定反查依赖（VIAM）不可用"),
    BINDING_CONTEXT_MISSING(804015, "上行会话/绑定上下文缺失"),
    AUTH_IDENTITY_MISMATCH(804016, "连接认证身份不一致或证书身份非法（拒绝接入）"),
    KEYPROV_UPSTREAM_FAILURE(804017, "keyprov 上游（VMD）失败（fail-closed，稳定 reason 见 KeyprovReason）"),
    // EDD-VAGW-DSN-CR-021 §4.5：rvo 技术事实码仅内部使用（日志/指标/审计），
    // 不作为对外字段；唤醒结果对外只暴露 reject_reason 四值。
    // 804020 / 804021 在 CR-021 §4.5 登记为 RESERVED 不得使用：
    //   限频只以 reject_reason=RATE_LIMITED 表达；依赖不可用只以 accepted=false + DENIED 表达。
    WAKE_CHANNEL_NOT_CONFIGURED(804018, "rvo 唤醒通道未配置（确认未下发）"),
    WAKE_REJECTED(804019, "rvo 唤醒通道确定性拒绝（确认未下发）"),
    SESSION_RECOVERY_TIMEOUT(804022, "rvo 唤醒后会话未在观测窗口内恢复（确认未下发）"),
    DELIVERY_OUTCOME_UNKNOWN(804023, "rvo 投递结果未知（不得用作 VEHICLE_OFFLINE）");

    private final int code;
    private final String message;
}
