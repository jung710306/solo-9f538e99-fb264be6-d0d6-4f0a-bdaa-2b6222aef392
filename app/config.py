"""环境变量配置。所有端口/超时都可在 docker-compose 或本地运行时覆盖。"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_str(name: str, default: str) -> str:
    return os.getenv(name, default) or default


@dataclass(frozen=True)
class PathConfig:
    path_id: str
    label: str
    target_host: str
    target_port: int
    sink_bind_port: int  # 本进程内下游观测 UDP 收包口; 0 = 内核分配临时端口(测试用)


@dataclass(frozen=True)
class ReversePathConfig:
    """反向测距(Delay_Req/Delay_Resp)链路在一条出口路径上的四个 UDP 端点。

    同进程内:
      slave_south_port : 样例从钟的 UDP 口(发起 Delay_Req, 收 Delay_Resp)
      tc_south_port    : 透明时钟面向从钟的入口(收 Delay_Req, 回发 Delay_Resp)
      tc_north_port    : 透明时钟面向主钟的出口(发 Delay_Req, 收 Delay_Resp)
      master_north_port: 样例主钟口(收 Delay_Req, 发 Delay_Resp)
    端口为 0 时由内核分配临时端口(单元测试用)。
    """

    path_id: str
    label: str
    bind_host: str
    slave_south_port: int
    tc_south_port: int
    tc_north_port: int
    master_north_port: int


@dataclass
class Settings:
    http_host: str
    http_port: int
    ingress_bind: str
    ingress_port: int
    ingress_target_host: str  # 本机 API 注入报文时发往的地址(容器内即 127.0.0.1)
    pair_timeout_s: float
    timeout_action: str  # drop | forward-raw
    event_log_path: str
    captured_per_path: int
    pairs_keep: int
    paths: tuple[PathConfig, PathConfig]
    # ---- 反向测距链路 ----
    reverse_bind_host: str
    reverse_paths: tuple[ReversePathConfig, ReversePathConfig]
    reverse_master_default_delay_ms: float
    reverse_history_keep: int

    @classmethod
    def load(cls) -> "Settings":
        path_a = PathConfig(
            path_id="path-a",
            label=_env_str("PATH_A_LABEL", "A路(端口1)"),
            target_host=_env_str("PATH_A_TARGET_HOST", "127.0.0.1"),
            target_port=_env_int("PATH_A_TARGET_PORT", 3301),
            sink_bind_port=_env_int("SINK_A_PORT", 3301),
        )
        path_b = PathConfig(
            path_id="path-b",
            label=_env_str("PATH_B_LABEL", "B路(端口2)"),
            target_host=_env_str("PATH_B_TARGET_HOST", "127.0.0.1"),
            target_port=_env_int("PATH_B_TARGET_PORT", 3302),
            sink_bind_port=_env_int("SINK_B_PORT", 3302),
        )
        action = _env_str("PAIR_TIMEOUT_ACTION", "drop").lower()
        if action not in ("drop", "forward-raw"):
            action = "drop"
        reverse_a = ReversePathConfig(
            path_id="path-a",
            label=_env_str("PATH_A_LABEL", "A路(端口1)"),
            bind_host=_env_str("REVERSE_BIND_HOST", "127.0.0.1"),
            slave_south_port=_env_int("SLAVE_A_SOUTH_PORT", 3401),
            tc_south_port=_env_int("TC_A_SOUTH_PORT", 3411),
            tc_north_port=_env_int("TC_A_NORTH_PORT", 3421),
            master_north_port=_env_int("MASTER_A_NORTH_PORT", 3431),
        )
        reverse_b = ReversePathConfig(
            path_id="path-b",
            label=_env_str("PATH_B_LABEL", "B路(端口2)"),
            bind_host=_env_str("REVERSE_BIND_HOST", "127.0.0.1"),
            slave_south_port=_env_int("SLAVE_B_SOUTH_PORT", 3402),
            tc_south_port=_env_int("TC_B_SOUTH_PORT", 3422),
            tc_north_port=_env_int("TC_B_NORTH_PORT", 3432),
            master_north_port=_env_int("MASTER_B_NORTH_PORT", 3442),
        )
        return cls(
            http_host=_env_str("HTTP_HOST", "0.0.0.0"),
            http_port=_env_int("HTTP_PORT", 8000),
            ingress_bind=_env_str("INGRESS_BIND", "0.0.0.0"),
            ingress_port=_env_int("INGRESS_PORT", 3190),
            ingress_target_host=_env_str("INGRESS_TARGET_HOST", "127.0.0.1"),
            pair_timeout_s=_env_float("PAIR_TIMEOUT_S", 2.0),
            timeout_action=action,
            event_log_path=_env_str("EVENT_LOG_PATH", ""),
            captured_per_path=_env_int("CAPTURED_PER_PATH", 1000),
            pairs_keep=_env_int("PAIRS_KEEP", 2000),
            paths=(path_a, path_b),
            reverse_bind_host=_env_str("REVERSE_BIND_HOST", "127.0.0.1"),
            reverse_paths=(reverse_a, reverse_b),
            reverse_master_default_delay_ms=_env_float("REVERSE_MASTER_DEFAULT_DELAY_MS", 20.0),
            reverse_history_keep=_env_int("REVERSE_HISTORY_KEEP", 500),
        )
