# -*- coding: utf-8 -*-
"""
双重心跳 - DualHeartbeat
结合外部心跳（告诉外部）+ 内部心跳（自我感知）
"""
import time
import threading
import asyncio
from typing import Optional, Callable, Any

from .heartbeat_monitor import HeartbeatMonitor, ConnectionStatus
from .state_machine import HeartbeatStateMachine, AgentStatus, TaskPriority
from .solitary_mode import SolitaryModeExecutor


class DualHeartbeat:
    """
    双重心跳系统

    外部心跳：告诉外部系统"我还活着"
    内部心跳：告诉我自己"我还在运行"

    当外部心跳断裂时，进入独处模式自主执行
    当内部心跳断裂时，进入休眠模式节能
    """

    def __init__(
        self,
        heartbeat_interval: float = 30.0,
        missed_threshold: int = 3,
        send_heartbeat_fn: Optional[Callable[[], bool]] = None,
        check_connection_fn: Optional[Callable[[], bool]] = None,
        execute_task_fn: Optional[Callable[[Any], Any]] = None,
        on_external_beat: Optional[Callable[[], None]] = None,
    ):
        """
        Args:
            heartbeat_interval: 心跳间隔（秒）
            missed_threshold: 连续未响应次数阈值
            send_heartbeat_fn: 发送外部心跳的函数 () -> bool
            check_connection_fn: 检查外部连接的函数 () -> bool
            execute_task_fn: 执行任务的函数
            on_external_beat: 外部心跳发送成功回调
        """
        self._heartbeat_interval = heartbeat_interval

        # 外部心跳发送器
        self._send_heartbeat = send_heartbeat_fn or (lambda: True)
        self._on_external_beat = on_external_beat or (lambda: None)

        # 内部心跳监控器
        self._internal_monitor = HeartbeatMonitor(
            heartbeat_interval=heartbeat_interval,
            missed_threshold=missed_threshold,
            on_enter_solitary=self._on_enter_solitary,
            on_exit_solitary=self._on_exit_solitary,
        )

        # 状态机
        self._state_machine = HeartbeatStateMachine(
            on_enter_solitary=self._on_state_enter_solitary,
            on_exit_solitary=self._on_state_exit_solitary,
            on_task_completed=self._on_task_completed,
        )

        # 独处模式执行器
        self._solitary_executor = SolitaryModeExecutor(
            state_machine=self._state_machine,
            try_reconnect_fn=check_connection_fn,
            execute_task_fn=execute_task_fn,
        )

        # 线程
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._is_running = False
        self._stop_event = threading.Event()

        # 统计
        self._total_external_beats = 0
        self._total_internal_beats = 0
        self._last_external_beat: Optional[float] = None

    # ==================== 启动/停止 ====================

    def start(self) -> None:
        """启动双重心跳系统"""
        if self._is_running:
            return

        self._is_running = True
        self._stop_event.clear()

        # 启动内部监控线程
        self._internal_monitor.start_monitoring(check_interval=10.0)

        # 启动外部心跳发送线程
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            daemon=True,
            name="DualHeartbeat"
        )
        self._heartbeat_thread.start()

        print(f"[DualHeartbeat] 启动！心跳间隔 {self._heartbeat_interval}秒")

    def stop(self) -> None:
        """停止双重心跳系统"""
        self._is_running = False
        self._stop_event.set()
        self._internal_monitor.stop_monitoring()
        self._solitary_executor.deactivate()
        if self._heartbeat_thread:
            self._heartbeat_thread.join(timeout=5)
        print("[DualHeartbeat] 停止")

    # ==================== 心跳循环 ====================

    def _heartbeat_loop(self) -> None:
        """外部心跳发送循环"""
        while self._is_running and not self._stop_event.wait(self._heartbeat_interval):
            self._send_external_heartbeat()

    def _send_external_heartbeat(self) -> None:
        """发送外部心跳"""
        try:
            # 1. 发送外部心跳
            success = self._send_heartbeat()

            # 2. 通知内部监控器
            self._internal_monitor.on_heartbeat_received()

            # 3. 通知状态机
            if success:
                self._state_machine.on_heartbeat_received()
                self._on_external_beat()
                self._total_external_beats += 1
                self._last_external_beat = time.time()

        except Exception as e:
            print(f"[DualHeartbeat] 发送心跳异常: {e}")

    # ==================== 状态回调 ====================

    def _on_enter_solitary(self) -> None:
        """内部监控器触发独处模式"""
        print("[DualHeartbeat] 内部检测到连接断裂，激活独处模式...")
        self._state_machine.on_solitary_detected()

    def _on_exit_solitary(self) -> None:
        """内部监控器退出独处模式"""
        self._internal_monitor.exit_solitary_mode()

    def _on_state_enter_solitary(self) -> None:
        """状态机进入独处模式"""
        self._solitary_executor.activate()

    def _on_state_exit_solitary(self) -> None:
        """状态机退出独处模式"""
        self._solitary_executor.deactivate()

    def _on_task_completed(self, task) -> None:
        """任务完成回调"""
        print(f"[DualHeartbeat] 任务完成: {task.description[:30]}...")

    # ==================== 公共接口 ====================

    def beat(self) -> None:
        """
        手动触发一次心跳（外部+内部同时更新）
        建议在处理完每个消息后调用
        """
        self._internal_monitor.on_heartbeat_received()
        self._state_machine.on_heartbeat_received()
        self._total_internal_beats += 1

    def get_status(self) -> AgentStatus:
        return self._state_machine.get_status()

    def get_stats(self) -> dict:
        return {
            'status': self.get_status().value,
            'is_running': self._is_running,
            'heartbeat_interval': self._heartbeat_interval,
            'total_external_beats': self._total_external_beats,
            'total_internal_beats': self._total_internal_beats,
            'last_external_beat_ago': time.time() - self._last_external_beat if self._last_external_beat else None,
            'internal_monitor': self._internal_monitor.get_stats(),
            'state_machine': self._state_machine.get_stats(),
            'solitary_executor': self._solitary_executor.get_stats(),
        }

    def add_task(
        self,
        description: str,
        is_critical: bool = False,
        priority: TaskPriority = TaskPriority.NORMAL,
        **kwargs
    ) -> None:
        """添加任务"""
        self._state_machine.add_task_simple(description, priority, is_critical, **kwargs)

    def get_status_text(self) -> str:
        """获取状态文本描述"""
        status = self.get_status()
        if status == AgentStatus.ACTIVE:
            return "🟢 正常模式"
        elif status == AgentStatus.SOLITARY:
            return "🟡 独处模式（断线自愈中）"
        elif status == AgentStatus.SYNCING:
            return "🔵 同步模式"
        elif status == AgentStatus.OFFLINE:
            return "🔴 离线模式"
        return "⚪ 未知"

    def __repr__(self) -> str:
        s = self.get_stats()
        return (
            f"DualHeartbeat(status={s['status']}, "
            f"external_beats={s['total_external_beats']}, "
            f"internal_beats={s['total_internal_beats']}, "
            f"solitary_tasks={s['state_machine']['completed_tasks']})"
        )
