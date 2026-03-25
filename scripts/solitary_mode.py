# -*- coding: utf-8 -*-
"""
独处模式执行器 - SolitaryModeExecutor
断线自愈核心：当心跳断裂时，AI自主继续执行关键任务
"""
import time
import threading
import asyncio
from typing import Callable, Optional, List, Any, Dict
from datetime import datetime

from .state_machine import HeartbeatStateMachine, Task, TaskPriority


class SolitaryModeExecutor:
    """
    独处模式执行器

    核心职责：
    1. 在心跳断裂时接管任务执行
    2. 筛选并执行关键任务队列
    3. 缓存执行结果
    4. 定期尝试重连
    5. 恢复连接后同步结果
    """

    def __init__(
        self,
        state_machine: HeartbeatStateMachine,
        try_reconnect_fn: Optional[Callable[[], bool]] = None,
        sync_results_fn: Optional[Callable[[List[Task]], bool]] = None,
        execute_task_fn: Optional[Callable[[Task], Any]] = None,
        reconnect_interval: int = 60,
        solitary_timeout: int = 600,
    ):
        """
        Args:
            state_machine: 关联的状态机
            try_reconnect_fn: 尝试重连的函数 () -> bool
            sync_results_fn: 同步结果的函数 (List[Task]) -> bool
            execute_task_fn: 执行任务的函数 (Task) -> Any
            reconnect_interval: 重连尝试间隔（秒），默认60秒
            solitary_timeout: 独处超时（秒），默认600秒（10分钟）
        """
        self._state = state_machine
        self._try_reconnect = try_reconnect_fn or self._default_try_reconnect
        self._sync_results = sync_results_fn or self._default_sync_results
        self._execute_task = execute_task_fn or self._default_execute_task

        self._reconnect_interval = reconnect_interval
        self._solitary_timeout = solitary_timeout

        self._is_running = False
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        # 统计
        self._solitary_start_time: Optional[float] = None
        self._tasks_executed_in_solitary: int = 0
        self._reconnect_attempts: int = 0

    # ==================== 生命周期 ====================

    def activate(self) -> None:
        """激活独处模式"""
        if self._is_running:
            return

        self._is_running = True
        self._stop_event.clear()
        self._solitary_start_time = time.time()
        self._tasks_executed_in_solitary = 0
        self._reconnect_attempts = 0

        print(f"[SolitaryMode] 激活！超时设置: {self._solitary_timeout}秒")
        print(f"[SolitaryMode] 开始执行关键任务...")

        # 启动执行线程
        self._thread = threading.Thread(
            target=self._solitary_loop,
            daemon=True,
            name="SolitaryModeExecutor"
        )
        self._thread.start()

    def deactivate(self) -> None:
        """停用独处模式"""
        self._is_running = False
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=5)
        print("[SolitaryMode] 停用")

    # ==================== 独处循环 ====================

    def _solitary_loop(self) -> None:
        """独处模式主循环"""
        while self._is_running and not self._stop_event.is_set():
            # 1. 检查是否超时
            if self._solitary_start_time:
                elapsed = time.time() - self._solitary_start_time
                if elapsed > self._solitary_timeout:
                    print(f"[SolitaryMode] 独处超时({elapsed:.0f}秒)，切换到OFFLINE")
                    self._state.on_connection_timeout()
                    break

            # 2. 尝试获取并执行关键任务
            task = self._state.get_next_task()
            if task:
                self._execute_in_solitary(task)
            else:
                # 没有任务了，短暂休眠
                self._stop_event.wait(timeout=5)

            # 3. 尝试重连
            if self._reconnect_attempts == 0 or \
               (time.time() - self._last_reconnect_attempt > self._reconnect_interval):
                if self._try_reconnect_attempt():
                    self._on_reconnect()

        self._is_running = False

    def _execute_in_solitary(self, task: Task) -> None:
        """在独处模式下执行任务"""
        print(f"[SolitaryMode] 执行关键任务: {task.description[:50]}...")
        try:
            result = self._execute_task(task)
            self._state.complete_task(task.task_id, result)
            self._tasks_executed_in_solitary += 1
            print(f"[SolitaryMode] 任务完成: {task.task_id}")
        except Exception as e:
            print(f"[SolitaryMode] 任务执行失败: {e}")

    def _try_reconnect_attempt(self) -> bool:
        """尝试一次重连"""
        self._reconnect_attempts += 1
        self._last_reconnect_attempt = time.time()
        print(f"[SolitaryMode] 尝试重连 (第{self._reconnect_attempts}次)...")

        try:
            success = self._try_reconnect()
            if success:
                print("[SolitaryMode] 重连成功！")
            else:
                print("[SolitaryMode] 重连失败")
            return success
        except Exception as e:
            print(f"[SolitonealMode] 重连异常: {e}")
            return False

    def _on_reconnect(self) -> None:
        """重连成功后的处理"""
        # 1. 状态机切换到SYNCING
        self._state.on_reconnect_success()

        # 2. 同步结果
        solitary_tasks = self._state.get_solitary_completed_tasks()
        if solitary_tasks:
            print(f"[SolitaryMode] 同步 {len(solitary_tasks)} 个任务结果...")
            sync_ok = self._sync_results(solitary_tasks)
            if sync_ok:
                print("[SolitaryMode] 结果同步成功！")
            else:
                print("[SolitaryMode] 结果同步失败，结果已缓存")
                # 保留未同步的任务供下次同步

        # 3. 状态机切换到ACTIVE
        self._state.on_sync_complete()

        # 4. 停用独处模式
        self.deactivate()

    # ==================== 默认实现 ====================

    def _default_try_reconnect(self) -> bool:
        """默认重连尝试：通过HTTP健康检查"""
        try:
            import requests
            # 尝试连接OpenClaw Gateway
            r = requests.get('http://localhost:18789/health', timeout=5)
            return r.status_code == 200
        except:
            # 尝试备用端口
            try:
                import requests
                r = requests.get('http://localhost:18789/api/status', timeout=5)
                return r.status_code == 200
            except:
                return False

    def _default_sync_results(self, tasks: List[Task]) -> bool:
        """默认同步结果：写入本地文件"""
        try:
            from pathlib import Path
            sync_file = Path(__file__).parent / "solitary_results.json"
            results = [
                {
                    'task_id': t.task_id,
                    'description': t.description,
                    'result': str(t.result) if t.result else None,
                    'completed_at': datetime.fromtimestamp(t.completed_at).isoformat() if t.completed_at else None,
                }
                for t in tasks
            ]
            with open(sync_file, 'w', encoding='utf-8') as f:
                import json
                json.dump(results, f, ensure_ascii=False, indent=2)
            print(f"[SolitaryMode] 结果已保存到 {sync_file}")
            return True
        except Exception as e:
            print(f"[SolitaryMode] 保存结果失败: {e}")
            return False

    def _default_execute_task(self, task: Task) -> Any:
        """默认任务执行：简单返回描述"""
        print(f"[SolitaryMode] 模拟执行: {task.description}")
        time.sleep(1)  # 模拟执行时间
        return {"status": "completed_in_solitary", "task_id": task.task_id}

    # ==================== 统计 ====================

    def get_stats(self) -> dict:
        return {
            'is_running': self._is_running,
            'solitary_duration': time.time() - self._solitary_start_time if self._solitary_start_time else 0,
            'tasks_executed': self._tasks_executed_in_solitary,
            'reconnect_attempts': self._reconnect_attempts,
            'timeout_setting': self._solitary_timeout,
            'reconnect_interval': self._reconnect_interval,
        }

    def is_active(self) -> bool:
        return self._is_running
