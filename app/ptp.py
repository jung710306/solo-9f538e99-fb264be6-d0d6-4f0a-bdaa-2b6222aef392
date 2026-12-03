"""PTPv2 (IEEE 1588-2008) 报文编解码与配对键。

正向双步透明时钟(TC)演练实现:
  * Sync        messageType = 0x0
  * Follow_Up   messageType = 0x8

反向测距链路(Delay 机制)实现:
  * Delay_Req   messageType = 0x1  (从钟 -> TC -> 主钟, 头 34B + 10B 保留体 = 44B)
  * Delay_Resp  messageType = 0x9  (主钟 -> TC -> 发起从钟, 头 34B + 10B 时间戳
                                    + 10B requestingPortIdentity = 54B)

报文布局严格按 PTPv2 固定偏移解析, correctionField 为 64 位有符号定点数,
低 16 位为小数, 单位纳秒:
    correction_ns = correction_raw / 65536
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import Optional

PTP_VERSION_2 = 2
HEADER_LEN = 34
TIMESTAMP_BODY_LEN = 10
SYNC_LEN = HEADER_LEN + TIMESTAMP_BODY_LEN  # 44
FOLLOW_UP_LEN = SYNC_LEN
DELAY_REQ_LEN = SYNC_LEN  # Delay_Req: 34B 头 + 10B 保留(0)
PORT_ID_BODY_LEN = 10  # Delay_Resp 尾部 requestingPortIdentity: ClockIdentity 8B + portNumber 2B
DELAY_RESP_LEN = HEADER_LEN + TIMESTAMP_BODY_LEN + PORT_ID_BODY_LEN  # 54

MSG_SYNC = 0x0
MSG_DELAY_REQ = 0x1
MSG_FOLLOW_UP = 0x8
MSG_DELAY_RESP = 0x9
MSG_NAMES = {
    MSG_SYNC: "Sync",
    MSG_DELAY_REQ: "Delay_Req",
    MSG_FOLLOW_UP: "Follow_Up",
    MSG_DELAY_RESP: "Delay_Resp",
}

# controlField (IEEE 1588-2008 Table 21)
CONTROL_SYNC = 0x00
CONTROL_DELAY_REQ = 0x01
CONTROL_FOLLOW_UP = 0x03
CONTROL_DELAY_RESP = 0x04

# flagField 第一字节 bit1 = twoStepFlag
FLAG_TWO_STEP = 0x0002

CORRECTION_SCALE = 1 << 16  # 1 ns = 65536 raw units


class PtpError(ValueError):
    """PTP 报文无法解析。"""


@dataclass(frozen=True)
class PairKey:
    """按时钟域 + 源端口标识(时钟身份+端口号) + 序号配对。"""

    domain: int
    clock_id: str  # 8 字节 ClockIdentity 的十六进制
    source_port: int
    sequence_id: int

    def __str__(self) -> str:
        return f"d{self.domain}/{self.clock_id}/p{self.source_port}/seq{self.sequence_id}"

    def to_dict(self) -> dict:
        return {
            "domain": self.domain,
            "source_clock_id": self.clock_id,
            "source_port": self.source_port,
            "sequence_id": self.sequence_id,
            "key": str(self),
        }


@dataclass
class PtpMessage:
    raw: bytes
    message_type: int
    message_type_name: str
    version: int
    message_length: int
    domain: int
    flags: int
    correction_raw: int
    correction_ns: float
    clock_id: str
    source_port: int
    sequence_id: int
    control_field: int
    log_message_interval: int
    origin_seconds: Optional[int]
    origin_nanos: Optional[int]
    # Delay_Resp 专用: 尾部 requestingPortIdentity(请求方从钟)
    request_clock_id: Optional[str] = None
    request_port: Optional[int] = None

    @property
    def origin_timestamp_ns(self) -> Optional[int]:
        if self.origin_seconds is not None and self.origin_nanos is not None:
            return self.origin_seconds * 1_000_000_000 + self.origin_nanos
        return None

    @property
    def key(self) -> PairKey:
        return PairKey(self.domain, self.clock_id, self.source_port, self.sequence_id)

    def summary(self) -> dict:
        return {
            "message_type": self.message_type_name,
            "message_type_code": self.message_type,
            "version": self.version,
            "message_length": self.message_length,
            "domain": self.domain,
            "flags": f"0x{self.flags:04x}",
            "correction_raw": self.correction_raw,
            "correction_ns": round(self.correction_ns, 6),
            "source_clock_id": self.clock_id,
            "source_port": self.source_port,
            "sequence_id": self.sequence_id,
            "control_field": self.control_field,
            "log_message_interval": self.log_message_interval,
            "origin_seconds": self.origin_seconds,
            "origin_nanos": self.origin_nanos,
            "origin_timestamp_ns": (
                self.origin_seconds * 1_000_000_000 + self.origin_nanos
                if self.origin_seconds is not None and self.origin_nanos is not None
                else None
            ),
            "request_clock_id": self.request_clock_id,
            "request_port": self.request_port,
            "hex": self.raw.hex(),
        }


def encode_correction_ns(correction_ns: float | int) -> int:
    """把纳秒值编码为 correctionField 原始有符号 64 位整数。"""
    return int(round(float(correction_ns) * CORRECTION_SCALE))


def decode_correction_raw(raw: int) -> float:
    """correctionField 原始值 -> 纳秒(浮点, 保留定点小数)。"""
    return raw / CORRECTION_SCALE


def _pack_timestamp(seconds: int, nanos: int) -> bytes:
    if not (0 <= nanos < 1_000_000_000):
        raise PtpError(f"nanoseconds out of range: {nanos}")
    if seconds < 0 or seconds >= 1 << 48:
        raise PtpError(f"seconds out of 48-bit range: {seconds}")
    return seconds.to_bytes(6, "big") + struct.pack("!I", nanos)


_DEFAULT_LEN = {
    MSG_SYNC: SYNC_LEN,
    MSG_FOLLOW_UP: FOLLOW_UP_LEN,
    MSG_DELAY_REQ: DELAY_REQ_LEN,
    MSG_DELAY_RESP: DELAY_RESP_LEN,
}
_DEFAULT_CONTROL = {
    MSG_SYNC: CONTROL_SYNC,
    MSG_FOLLOW_UP: CONTROL_FOLLOW_UP,
    MSG_DELAY_REQ: CONTROL_DELAY_REQ,
    MSG_DELAY_RESP: CONTROL_DELAY_RESP,
}


def build_header(
    message_type: int,
    *,
    domain: int,
    sequence_id: int,
    clock_id: bytes,
    source_port: int,
    correction_raw: int = 0,
    flags: int = FLAG_TWO_STEP,
    control_field: int | None = None,
    log_message_interval: int = 0,
    message_length: int | None = None,
) -> bytes:
    if message_type not in _DEFAULT_LEN:
        raise PtpError(f"unsupported PTP message type: 0x{message_type:02x}")
    if len(clock_id) != 8:
        raise PtpError("ClockIdentity must be 8 bytes")
    if not (0 <= domain <= 255 and 0 <= source_port <= 0xFFFF and 0 <= sequence_id <= 0xFFFF):
        raise PtpError("domain/source_port/sequence_id out of range")
    if message_length is None:
        message_length = _DEFAULT_LEN[message_type]
    if control_field is None:
        control_field = _DEFAULT_CONTROL[message_type]

    # correctionField 是有符号 64 位
    correction_raw = int(correction_raw)
    if not -(1 << 63) <= correction_raw < (1 << 63):
        raise PtpError("correction raw out of signed 64-bit range")

    return struct.pack(
        "!BBHBBHqI8sH H B b".replace(" ", ""),
        message_type & 0x0F,  # 高 4 位 transportSpecific = 0
        PTP_VERSION_2,
        message_length,
        domain,
        0,  # reserved
        flags & 0xFFFF,
        correction_raw,
        0,  # reserved 4 bytes
        clock_id,
        source_port & 0xFFFF,
        sequence_id & 0xFFFF,
        control_field & 0xFF,
        log_message_interval if -128 <= log_message_interval <= 127 else 0,
    )


def build_sync(
    *,
    domain: int = 0,
    sequence_id: int = 0,
    clock_id: bytes = b"\x02\x00\x00\xff\xfe\x00\x00\x01",
    source_port: int = 1,
    origin_seconds: int | None = None,
    origin_nanos: int = 0,
    correction_ns: float | int = 0,
) -> bytes:
    """构造一帧 PTPv2 Sync(44 字节)。originTimestamp 缺省取当前 UTC。"""
    if origin_seconds is None:
        import time

        origin_seconds = int(time.time())
    header = build_header(
        MSG_SYNC,
        domain=domain,
        sequence_id=sequence_id,
        clock_id=clock_id,
        source_port=source_port,
        correction_raw=encode_correction_ns(correction_ns),
        control_field=CONTROL_SYNC,
    )
    return header + _pack_timestamp(origin_seconds, origin_nanos)


def build_follow_up(
    *,
    domain: int = 0,
    sequence_id: int = 0,
    clock_id: bytes = b"\x02\x00\x00\xff\xfe\x00\x00\x01",
    source_port: int = 1,
    precise_seconds: int | None = None,
    precise_nanos: int = 0,
    correction_ns: float | int = 0,
) -> bytes:
    """构造一帧 PTPv2 Follow_Up(44 字节), 携带 Sync 的精确发起时间。"""
    if precise_seconds is None:
        import time

        precise_seconds = int(time.time())
    header = build_header(
        MSG_FOLLOW_UP,
        domain=domain,
        sequence_id=sequence_id,
        clock_id=clock_id,
        source_port=source_port,
        correction_raw=encode_correction_ns(correction_ns),
        control_field=CONTROL_FOLLOW_UP,
    )
    return header + _pack_timestamp(precise_seconds, precise_nanos)


def build_delay_req(
    *,
    domain: int = 0,
    sequence_id: int = 0,
    clock_id: bytes = b"\x02\x00\x00\xff\xfe\x00\x00\x02",
    source_port: int = 1,
    correction_ns: float | int = 0,
) -> bytes:
    """构造一帧 PTPv2 Delay_Req(44 字节): 34B 头 + 10B 保留(全 0)。

    头里的 sourcePortIdentity 是发起请求的从钟标识; 报文在链路上不携带
    socket 地址, 回包通道由 TC/主钟按收包 UDP 地址记录。
    """
    header = build_header(
        MSG_DELAY_REQ,
        domain=domain,
        sequence_id=sequence_id,
        clock_id=clock_id,
        source_port=source_port,
        correction_raw=encode_correction_ns(correction_ns),
        flags=0,  # Delay_Req 不是 twoStep, twoStepFlag 置 0
        control_field=CONTROL_DELAY_REQ,
    )
    return header + b"\x00" * TIMESTAMP_BODY_LEN


def build_delay_resp(
    *,
    domain: int = 0,
    sequence_id: int = 0,
    clock_id: bytes = b"\x02\x00\x00\xff\xfe\x00\x00\x01",
    source_port: int = 1,
    receive_seconds: int,
    receive_nanos: int = 0,
    request_clock_id: bytes,
    request_port: int,
    correction_raw: int = 0,
) -> bytes:
    """构造一帧 PTPv2 Delay_Resp(54 字节)。

    头里的 sourcePortIdentity 是主钟; 体前 10B 是 receiveTimestamp(主钟实收
    Delay_Req 的时刻), 尾 10B 是 requestingPortIdentity(发起请求的从钟)。
    correctionField 由 TC 在转发时累加驻留定点值。
    """
    if len(request_clock_id) != 8:
        raise PtpError("requesting ClockIdentity must be 8 bytes")
    if not (0 <= request_port <= 0xFFFF):
        raise PtpError("requesting sourcePort out of range")
    header = build_header(
        MSG_DELAY_RESP,
        domain=domain,
        sequence_id=sequence_id,
        clock_id=clock_id,
        source_port=source_port,
        correction_raw=correction_raw,
        flags=0,
        control_field=CONTROL_DELAY_RESP,
    )
    return (
        header
        + _pack_timestamp(receive_seconds, receive_nanos)
        + request_clock_id
        + struct.pack("!H", request_port & 0xFFFF)
    )


def parse_message(data: bytes) -> PtpMessage:
    """解析一帧 Sync/Delay_Req/Follow_Up/Delay_Resp; 长度或版本不对时抛 PtpError。"""
    if not isinstance(data, (bytes, bytearray)):
        raise PtpError("datagram must be bytes")
    data = bytes(data)
    if len(data) < HEADER_LEN:
        raise PtpError(f"frame too short: {len(data)} < {HEADER_LEN}")

    first = data[0]
    message_type = first & 0x0F
    version = data[1]
    if version != PTP_VERSION_2:
        raise PtpError(f"unsupported PTP version: {version}")
    if message_type not in MSG_NAMES:
        raise PtpError(f"unsupported message type 0x{message_type:02x}")

    (message_length,) = struct.unpack_from("!H", data, 2)
    domain = data[4]
    (flags,) = struct.unpack_from("!H", data, 6)
    (correction_raw,) = struct.unpack_from("!q", data, 8)  # signed
    clock_id_bytes = data[20:28]
    (source_port,) = struct.unpack_from("!H", data, 28)
    (sequence_id,) = struct.unpack_from("!H", data, 30)
    control_field = data[32]
    log_message_interval = struct.unpack_from("!b", data, 33)[0]

    origin_seconds: Optional[int] = None
    origin_nanos: Optional[int] = None
    if len(data) >= SYNC_LEN:
        origin_seconds = int.from_bytes(data[34:40], "big")
        (origin_nanos,) = struct.unpack_from("!I", data, 40)

    request_clock_id: Optional[str] = None
    request_port: Optional[int] = None
    if message_type == MSG_DELAY_RESP:
        if len(data) < DELAY_RESP_LEN:
            raise PtpError(f"Delay_Resp frame too short: {len(data)} < {DELAY_RESP_LEN}")
        request_clock_id = data[44:52].hex()
        (request_port,) = struct.unpack_from("!H", data, 52)

    return PtpMessage(
        raw=data,
        message_type=message_type,
        message_type_name=MSG_NAMES[message_type],
        version=version,
        message_length=message_length or len(data),
        domain=domain,
        flags=flags,
        correction_raw=correction_raw,
        correction_ns=decode_correction_raw(correction_raw),
        clock_id=clock_id_bytes.hex(),
        source_port=source_port,
        sequence_id=sequence_id,
        control_field=control_field,
        log_message_interval=log_message_interval,
        origin_seconds=origin_seconds,
        origin_nanos=origin_nanos,
        request_clock_id=request_clock_id,
        request_port=request_port,
    )


def patch_correction(raw_frame: bytes, correction_raw: int) -> bytes:
    """返回把 correctionField(偏移 8, 8 字节有符号大端)改写后的新帧。"""
    frame = bytearray(raw_frame)
    if len(frame) < 16:
        raise PtpError("frame too short to patch correctionField")
    struct.pack_into("!q", frame, 8, int(correction_raw))
    return bytes(frame)


def clock_id_from_hex(text: str) -> bytes:
    text = text.strip().replace(":", "").replace("-", "")
    if len(text) != 16:
        raise ValueError("clock id must be 8 bytes / 16 hex chars")
    return bytes.fromhex(text)
