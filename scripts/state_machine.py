# -*- coding: utf-8 -*-
"""
心跳状态机 - HeartbeatStateMachine
管理 Agent 的状态转换：ACTIVE <-> SOLITARY <-> SYNCING
"""
import time
import threading
import json
import os
from typing import Callable, Optional, List, Dict, Any
from enum import Enum
from pathlib import Path


class AgentStatus(Enum):
    """Agent状态枚举"""
    ACTIVE = "active"       # 正常模式
    SOLITARY = "solitary"  # 独处模式（断线自愈）
    SYNCING = "syncing"    # 同步模式（恢复连接后同步结果）
    OFFLINE = "offline"    # 离线


class TaskPriority(Enum):
    """任务优先级"""
    CRITICAL = 1   # 关键任务：独处模式下继续执行
    NORMAL = 2      # 普通任务：暂停
    LOW = 3         # 低优先级：可丢弃


class Task:
    """任务封装"""
    def __init__(
        self,
        task_id: str,
        description: str,
        priority: TaskPriority = TaskPriority.NORMAL,
        is_critical: bool = False,
        metadata: Optional[Dict] = None,
    ):
        self.task_id = task_id
        self.description = description
        self.priority = priority
        self.is_critical = is_critical
        self.metadata = metadata or {}
        self.created_at = time.time()
        self.completed_at: Optional[float] = None
        self.result: Optional[Any] = None
        self.status: str = "pending"

    def __repr__(self):
        return f"Task({self.task_id}, {self.priority.name}, {self.status})"


class HeartbeatStateMachine:
    """
    心跳状态机

    状态转换：
    ACTIVE --[连续N次心跳断裂]--> SOLITARY --[重连成功]--> SYNCING --[同步完成]--> ACTIVE
                                    |
                                    +--[超时未恢复]--> OFFLINE
    """

    def __init__(
        self,
        storage_path: Optional[str] = None,
        on_enter_solitary: Optional[Callable] = None,
        on_exit_solitary: Optional[Callable] = None,
        on_enter_syncing: Optional[Callable] = None,
        on_enter_offline: Optional[Callable] = None,
        on_task_completed: Optional[Callable] = None,
    ):
        """
        Args:
            storage_path: 状态持久化路径
            on_enter_solitary: 进入独处模式回调
            on_exit_solitary: 退出独处模式回调
            on_enter_syncing: 进入同步模式回调
            on_enter_offline: 进入离线模式回调
            on_task_completed: 任务完成回调
        """
        self._storage_path = storage_path or str(
            Path(__file__).parent / "state.json"
        )

        self._callbacks = {
            'enter_solitary': on_enter_solitary or (lambda: None),
            'exit_solitary': on_exit_solitary or (lambda: None),
            'enter_syncing': on_enter_syncing or (lambda: None),
            'enter_offline': on_enter_offline or (lambda: None),
            'task_completed': on_task_completed or (lambda *args: None),
        }

        # 状态
        self._status = AgentStatus.ACTIVE
        self._status_since = time.time()
        self._solitary_duration = 0.0
        self._lock = threading.Lock()

        # 任务队列
        self._pending_tasks: List[Task] = []
        self._completed_tasks: List[Task] = []  # 独处期间完成的任务（待同步）
        self._discarded_tasks: List[Task] = []

        # 统计
        self._total_solitary_episodes = 0
        self._total_uptime = 0.0

        # 加载持久化状态
        self._load_state()

    # ==================== 状态管理 ====================

    def get_status(self) -> AgentStatus:
        return self._status

    def get_status_duration(self) -> float:
        return time.time() - self._status_since

    def get_time_in_solitary(self) -> float:
        return self._solitary_duration

    def get_stats(self) -> dict:
        with self._lock:
            return {
                'status': self._status.value,
                'status_duration': self.get_status_duration(),
                'solitary_duration': self._solitary_duration,
                'total_solitary_episodes': self._total_solitary_episodes,
                'pending_tasks': len(self._pending_tasks),
                'completed_tasks': len(self._completed_tasks),
                'discarded_tasks': len(self._discarded_tasks),
            }

    def _set_status(self, new_status: AgentStatus) -> None:
        if self._status == new_status:
            return

        old_status = self._status
        self._status = new_status
        self._status_since = time.time()

        # 状态进入时的处理
        if new_status == AgentStatus.SOLITARY:
            self._total_solitary_episodes += 1
            print(f"[StateMachine] 进入独处模式 (第{self._total_solitary_episodes}次)")
            self._callbacks['enter_solitary']()
        elif new_status == AgentStatus.SYNCING:
            print("[StateMachine] 进入同步模式")
            self._callbacks['enter_syncing']()
        elif new_status == AgentStatus.OFFLINE:
            print("[StateMachine] 进入离线模式")
            self._callbacks['enter_offline']()
        elif new_status == AgentStatus.ACTIVE:
            if old_status == AgentStatus.SOLITARY:
                print(f"[StateMachine] 退出独处模式，时长{self._solitary_duration:.0f}秒")
                self._callbacks['exit_solitary']()
            print("[StateMachine] 恢复正常模式")

        self._save_state()

    # ==================== 任务管理 ====================

    def add_task(self, task: Task) -> None:
        with self._lock:
            self._pending_tasks.append(task)
            print(f"[StateMachine] 添加任务: {task.description[:50]} (优先级:{task.priority.name})")

    def add_task_simple(
        self,
        description: str,
        priority: TaskPriority = TaskPriority.NORMAL,
        is_critical: bool = False,
        **kwargs
    ) -> Task:
        task_id = f"task_{int(time.time() * 1000)}"
        task = Task(task_id, description, priority, is_critical, kwargs)
        self.add_task(task)
        return task

    def get_next_task(self) -> Optional[Task]:
        """获取下一个待执行任务（根据当前模式决定返回哪些）"""
        with self._lock:
            if not self._pending_tasks:
                return None

            if self._status == AgentStatus.ACTIVE:
                # 正常模式：返回所有任务
                return self._pending_tasks.pop(0)
            elif self._status == AgentStatus.SOLITARY:
                # 独处模式：只返回关键任务
                critical = [t for t in self._pending_tasks if t.is_critical or t.priority == TaskPriority.CRITICAL]
                if critical:
                    self._pending_tasks.remove(critical[0])
                    return critical[0]
                return None
            else:
                # 同步/离线模式：暂停
                return None

    def complete_task(self, task_id: str, result: Any = None) -> bool:
        """标记任务完成"""
        with self._lock:
            for task in self._pending_tasks:
                if task.task_id == task_id:
                    task.status = "completed"
                    task.completed_at = time.time()
                    task.result = result
                    self._pending_tasks.remove(task)

                    if self._status == AgentStatus.SOLITARY:
                        # 独处期间完成的任务需要同步
                        self._completed_tasks.append(task)
                        print(f"[StateMachine] 独处模式完成任务: {task.description[:30]}... (待同步)")
                    else:
                        self._completed_tasks.append(task)

                    self._callbacks['task_completed'](task)
                    return True
            return False

    def discard_task(self, task_id: str, reason: str = "") -> bool:
        """丢弃任务"""
        with self._lock:
            for task in self._pending_tasks:
                if task.task_id == task_id:
                    task.status = "discarded"
                    task.result = reason
                    self._pending_tasks.remove(task)
                    self._discarded_tasks.append(task)
                    print(f"[StateMachine] 丢弃任务: {task.description[:30]} ({reason})")
                    return True
            return False

    def get_pending_tasks(self) -> List[Task]:
        with self._lock:
            return list(self._pending_tasks)

    def get_completed_tasks(self) -> List[Task]:
        with self._lock:
            return list(self._completed_tasks)

    def get_solitary_completed_tasks(self) -> List[Task]:
        """获取独处期间完成的任务（用于同步）"""
        with self._lock:
            return [t for t in self._completed_tasks if t.completed_at and
                    t.created_at >= (time.time() - self._solitary_duration - 10)]

    def get_pending_count(self) -> int:
        return len(self._pending_tasks)

    # ==================== 状态转换 ====================

    def on_heartbeat_received(self) -> None:
        """收到心跳时调用"""
        if self._status == AgentStatus.SOLITARY:
            # 收到心跳，说明恢复了
            self._solitary_duration += time.time() - self._status_since
            self._set_status(AgentStatus.SYNCING)

    def on_solitary_detected(self) -> None:
        """检测到需要进入独处模式"""
        if self._status == AgentStatus.ACTIVE:
            self._set_status(AgentStatus.SOLITARY)

    def on_reconnect_success(self) -> bool:
        """
        重连成功调用
        Returns:
            True 如果成功切换到SYNCING
        """
        if self._status == AgentStatus.SOLITARY:
            self._solitary_duration += time.time() - self._status_since
            self._set_status(AgentStatus.SYNCING)
            return True
        return False

    def on_sync_complete(self) -> None:
        """同步完成，恢复正常模式"""
        if self._status == AgentStatus.SYNCING:
            self._completed_tasks.clear()
            self._set_status(AgentStatus.ACTIVE)

    def on_connection_timeout(self) -> None:
        """连接超时（独处模式持续过久）"""
        if self._status == AgentStatus.SOLITARY:
            self._set_status(AgentStatus.OFFLINE)

    def reset(self) -> None:
        """重置状态机"""
        with self._lock:
            self._status = AgentStatus.ACTIVE
            self._status_since = time.time()
            self._solitary_duration = 0.0
            self._pending_tasks.clear()
            self._completed_tasks.clear()
            self._discarded_tasks.clear()
            self._save_state()
            print("[StateMachine] 状态机已重置")

    # ==================== 持久化 ====================

    def _save_state(self) -> None:
        """保存状态到文件"""
        try:
            state = {
                'status': self._status.value,
                'status_since': self._status_since,
                'solitary_duration': self._solitary_duration,
                'total_solitary_episodes': self._total_solitary_episodes,
                'completed_tasks_count': len(self._completed_tasks),
                'saved_at': time.time(),
            }
            with open(self._storage_path, 'w', encoding='utf-8') as f:
                json.dump(state, f, ensure_ascii=False, indent=2)
        except Exception as e:
            print(f"[StateMachine] 保存状态失败: {e}")

    def _load_state(self) -> None:
        """从文件加载状态"""
        if not os.path.exists(self._storage_path):
            return
        try:
            with open(self._storage_path, 'r', encoding='utf-8') as f:
                state = json.load(f)

            # 只恢复必要状态
            if 'status' in state and 'saved_at' in state:
                saved_time = state['saved_at']
                if time.time() - saved_time < 3600:  # 1小时内
                    print(f"[StateMachine] 恢复状态: {state['status']}")
            else:
                print("[StateMachine] 无有效状态，从ACTIVE开始")
        except Exception as e:
            print(f"[StateMachine] 加载状态失败: {e}")

    # ==================== 调试 ====================

    def __repr__(self) -> str:
        return (
            f"HeartbeatStateMachine(status={self._status.value}, "
            f"pending={len(self._pending_tasks)}, "
            f"completed={len(self._completed_tasks)})"
        )
