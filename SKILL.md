---
name: smart-heartbeat
description: >
  断线自愈心跳系统。当用户提到"心跳"、"断线自愈"、"独处模式"、"AI自主运行"、"连接断裂"、"自我感知"、"断线恢复"、"任务持续执行"等相关场景时激活。
  也用于：当AI需要"在连接断开时继续执行任务"、"自我感知确认"、"任务队列在断线后恢复"、"AGENT状态机设计"时使用。
---

# Smart-Heartbeat: 断线自愈心跳系统

## 核心理念

> 心跳不仅是"对外部的报平安"，更是"对自己的感知确认"
> 当心跳断裂时，AI进入「独处模式」——继续执行关键任务，定期重连，恢复后自动同步结果

## 架构概览

```
正常模式                    独处模式
─────────────────        ──────────────────────
用户消息 → 心跳Poll    →    [检测到心跳断裂]
         ↓                      ↓
    OpenClaw处理         触发「独处模式」
         ↓                      ↓
    正常任务执行         自主任务执行队列
         ↓                      ↓
    心跳ACK返回          本地结果缓存
                              ↓
                          定期尝试重连
                              ↓
                          重连成功 → 同步结果 → 恢复正常
```

## 状态机

```
ACTIVE ──[连续N次心跳断裂]──→ SOLITARY ──[重连成功]──→ SYNCING ──[同步完成]──→ ACTIVE
                                    │
                                    └──[超时10分钟]──→ OFFLINE
```

| 状态 | 说明 | 任务执行 |
|------|------|---------|
| ACTIVE | 正常模式 | 全部执行 |
| SOLITARY | 独处模式 | 仅CRITICAL任务 |
| SYNCING | 同步模式 | 暂停，等待同步 |
| OFFLINE | 离线模式 | 全部暂停 |

## 快速开始

```python
from skills.smart_heartbeat.scripts import OpenClawHeartbeat

hb = OpenClawHeartbeat(
    gateway_url="http://localhost:18789",
    heartbeat_interval=30.0,
    missed_threshold=3,
    reconnect_interval=60,
    solitary_timeout=600,
    storage_path="heartbeat_state.json",
    on_task_execute=lambda t: execute_task(t),
    on_sync=lambda tasks: sync_results(tasks),
)

hb.start()
hb.add_task("完成报告", is_critical=True)
hb.stop()
```

## 核心组件

| 模块 | 文件 | 说明 |
|------|------|------|
| HeartbeatMonitor | `scripts/heartbeat_monitor.py` | 监控心跳，检测断裂（ConnectionStatus: NORMAL→SUSPECTED→CONFIRMED） |
| HeartbeatStateMachine | `scripts/state_machine.py` | 状态机 + 任务队列 + 完整持久化 |
| SolitaryModeExecutor | `scripts/solitary_mode.py` | 独处模式：筛选CRITICAL任务 + 定期重连 |
| OpenClawHeartbeat | `scripts/openclaw_heartbeat.py` | 入口：推荐使用，整合所有组件 |

## 任务优先级

| 优先级 | 值 | 独处模式行为 |
|--------|---|------------|
| CRITICAL | 1 | 继续执行 |
| NORMAL | 2 | 暂停 |
| LOW | 3 | 丢弃 |

```python
hb.add_task("关键任务", is_critical=True)
hb.add_task("普通任务", is_critical=False)
```

## 配置参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| heartbeat_interval | 30.0 | 心跳间隔（秒） |
| missed_threshold | 3 | 连续断裂次数阈值 |
| reconnect_interval | 60 | 重连尝试间隔（秒） |
| solitary_timeout | 600 | 独处模式超时（秒，10分钟） |

## 状态查询

```python
# 获取状态文本
print(hb.get_status_text())
# 🟢 正常 / 🟡 独处模式 / 🔵 同步中 / 🔴 离线

# 获取详细统计
stats = hb.get_stats()
# {'status': 'active', 'total_solitary_tasks': 3, ...}

# 查看任务队列
pending = hb.get_state().get_pending_tasks()
completed = hb.get_state().get_completed_tasks()
```

## OpenClaw HEARTBEAT.md 集成

在 Agent 的 `HEARTBEAT.md` 中配置：

```markdown
# HEARTBEAT.md

# 断线自愈心跳系统已激活
# 当连续3次心跳未响应时，自动进入独处模式
# 关键任务会继续执行，无需人工干预
```

## 进阶：自定义同步逻辑

```python
def custom_sync(tasks):
    """自定义同步逻辑"""
    for task in tasks:
        save_to_database(task)
    return True  # 返回True表示同步成功

hb = OpenClawHeartbeat(
    on_sync=custom_sync,
    ...
)
```

## 注意事项

1. **任务持久化**：状态每添加/完成任务时自动保存到 `storage_path`
2. **跨会话恢复**：Agent 重启后会自动还原 pending_tasks
3. **独处超时**：默认10分钟，超时切换到 OFFLINE
4. **Gateway URL**：根据实际 OpenClaw Gateway 端口配置（默认18789）

详细设计文档：参考 `references/` 目录
