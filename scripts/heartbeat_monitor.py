# -*- coding: utf-8 -*-
"""
心跳监控器 - HeartbeatMonitor
监控心跳状态，检测连接是否断裂
"""
import time
import threading
from typing import Callable, Optional
from enum import Enum


class ConnectionStatus(Enum):
    NORMAL = "normal"
    SUSPECTED = "suspected"
    CONFIRMED = "confirmed"


class HeartbeatMonitor:
    def __init__(
        self,
        heartbeat_interval: float = 30.0,
        missed_threshold: int = 3,
        suspicious_ratio: float = 2.0,
        on_status_change: Optional[Callable] = None,
        on_enter_solitary: Optional[Callable] = None,
        on_exit_solitary: Optional[Callable] = None,
    ):
        self.heartbeat_interval = heartbeat_interval
        self.missed_threshold = missed_threshold
        self.suspicious_ratio = suspicious_ratio

        self._callbacks = {
            'status_change': on_status_change or (lambda *args: None),
            'enter_solitary': on_enter_solitary or (lambda: None),
            'exit_solitary': on_exit_solitary or (lambda: None),
        }

        self._last_beat_time: float = time.time()
        self._consecutive_misses: int = 0
        self._status: ConnectionStatus = ConnectionStatus.NORMAL
        self._is_solitary_mode: bool = False
        self._total_beats: int = 0
        self._total_misses: int = 0
        self._lock = threading.Lock()
        self._beat_history: list = []
        self._max_history = 100
        self._monitor_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

    def on_heartbeat_received(self) -> None:
        with self._lock:
            now = time.time()
            elapsed = now - self._last_beat_time
            is_missed = elapsed > self.heartbeat_interval * self.suspicious_ratio
            self._record_beat(now, is_missed)
            old_status = self._status
            self._last_beat_time = now
            self._consecutive_misses = 0
            self._total_beats += 1
            if self._status == ConnectionStatus.SUSPECTED:
                self._status = ConnectionStatus.NORMAL
                self._emit_status_change(old_status, self._status)

    def check_connection(self) -> ConnectionStatus:
        with self._lock:
            elapsed = time.time() - self._last_beat_time
            threshold = self.heartbeat_interval * self.suspicious_ratio
            old_status = self._status

            if elapsed <= self.heartbeat_interval:
                self._status = ConnectionStatus.NORMAL
                self._consecutive_misses = 0
            elif elapsed <= threshold:
                if self._status != ConnectionStatus.SUSPECTED:
                    self._status = ConnectionStatus.SUSPECTED
                    self._emit_status_change(old_status, self._status)
            else:
                self._consecutive_misses += 1
                self._record_beat(time.time(), True)
                self._total_misses += 1
                if self._status != ConnectionStatus.CONFIRMED:
                    self._status = ConnectionStatus.CONFIRMED
                    self._emit_status_change(old_status, self._status)
                if self._consecutive_misses >= self.missed_threshold and not self._is_solitary_mode:
                    self._trigger_solitary_mode()

            return self._status

    def is_solitary_mode(self) -> bool:
        with self._lock:
            return self._is_solitary_mode

    def get_stats(self) -> dict:
        with self._lock:
            return {
                'status': self._status.value,
                'is_solitary': self._is_solitary_mode,
                'consecutive_misses': self._consecutive_misses,
                'total_beats': self._total_beats,
                'total_misses': self._total_misses,
                'last_beat_elapsed': time.time() - self._last_beat_time,
                'miss_rate': self._total_misses / max(1, self._total_beats + self._total_misses),
            }

    def reset(self) -> None:
        with self._lock:
            self._last_beat_time = time.time()
            self._consecutive_misses = 0
            self._status = ConnectionStatus.NORMAL
            self._is_solitary_mode = False

    def exit_solitary_mode(self) -> None:
        with self._lock:
            if self._is_solitary_mode:
                self._is_solitary_mode = False
                self._consecutive_misses = 0
                self._status = ConnectionStatus.NORMAL
                self._emit_status_change(ConnectionStatus.CONFIRMED, ConnectionStatus.NORMAL)
                self._callbacks['exit_solitary']()

    def _record_beat(self, timestamp: float, missed: bool) -> None:
        self._beat_history.append((timestamp, missed))
        if len(self._beat_history) > self._max_history:
            self._beat_history.pop(0)

    def _trigger_solitary_mode(self) -> None:
        if not self._is_solitary_mode:
            self._is_solitary_mode = True
            print(f"[HeartbeatMonitor] 触发独处模式！连续{self._consecutive_misses}次未收到心跳")
            self._callbacks['enter_solitary']()

    def _emit_status_change(self, old: ConnectionStatus, new: ConnectionStatus) -> None:
        if old != new:
            print(f"[HeartbeatMonitor] 状态: {old.value} -> {new.value}")
            self._callbacks['status_change'](old, new)

    def start_monitoring(self, check_interval: float = 10.0) -> None:
        if self._monitor_thread and self._monitor_thread.is_alive():
            return
        self._stop_event.clear()
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop,
            args=(check_interval,),
            daemon=True,
            name="HeartbeatMonitor"
        )
        self._monitor_thread.start()
        print(f"[HeartbeatMonitor] 监控线程启动，检查间隔{check_interval}秒")

    def stop_monitoring(self) -> None:
        self._stop_event.set()
        if self._monitor_thread:
            self._monitor_thread.join(timeout=5)
        print("[HeartbeatMonitor] 监控线程停止")

    def _monitor_loop(self, check_interval: float) -> None:
        while not self._stop_event.wait(check_interval):
            status = self.check_connection()
            if status == ConnectionStatus.CONFIRMED:
                print(f"[HeartbeatMonitor] 检测到连接断裂 (第{self._consecutive_misses}次)")
