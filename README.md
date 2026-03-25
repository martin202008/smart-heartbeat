# Smart-Heartbeat: 断线自愈心跳系统

> "心跳不仅是`对外部的报平安`，更是`对自己的感知确认`"
> 当心跳断裂时，AI进入「独处模式」——继续执行关键任务，定期重连，恢复后自动同步结果。

## 功能特性

- **双重心跳**：外部心跳（告诉外部）+ 内部心跳（自我感知）
- **独处模式**：连接断裂时，AI自动切换到自主执行模式
- **智能恢复**：定期尝试重连，成功后自动同步结果
- **状态持久化**：任务队列跨会话恢复，Agent重启不丢任务
- **任务分级**：CRITICAL任务在断线后继续执行，普通任务暂停

## 安装

```bash
# 方法1：直接复制 scripts/ 目录到你的项目
cp -r scripts/ /your/project/

# 方法2：作为 OpenClaw Skill 使用
# 将 smart-heartbeat/ 放入 OpenClaw skills 目录
```

## 快速开始

```python
from skills.smart_heartbeat.scripts import OpenClawHeartbeat

hb = OpenClawHeartbeat(
    gateway_url="http://localhost:18789",
    heartbeat_interval=30.0,     # 心跳间隔（秒）
    missed_threshold=3,         # 连续断裂次数阈值
    reconnect_interval=60,       # 重连尝试间隔（秒）
    solitary_timeout=600,        # 独处模式超时（秒）
    storage_path="state.json",   # 状态持久化路径
    on_task_execute=lambda t: execute_task(t),
    on_sync=lambda tasks: sync_results(tasks),
)

hb.start()
hb.add_task("完成报告生成", is_critical=True)
hb.stop()
```

## 架构图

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
ACTIVE ──[连续N次断裂]──→ SOLITARY ──[重连成功]──→ SYNCING ──[同步完成]──→ ACTIVE
                                    │
                                    └──[超时10分钟]──→ OFFLINE
```

| 状态 | 说明 | 任务执行 |
|------|------|---------|
| ACTIVE | 正常模式 | 全部执行 |
| SOLITARY | 独处模式 | 仅CRITICAL任务 |
| SYNCING | 同步模式 | 暂停 |
| OFFLINE | 离线模式 | 全部暂停 |

## 任务优先级

```python
# CRITICAL: 断线后继续执行
hb.add_task("完成报告", is_critical=True)

# NORMAL: 断线后暂停
hb.add_task("普通任务", is_critical=False)

# LOW: 断线后丢弃
hb.add_task("低优先级任务", priority=TaskPriority.LOW)
```

## 配置参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| heartbeat_interval | 30.0 | 心跳间隔（秒） |
| missed_threshold | 3 | 连续断裂次数阈值 |
| reconnect_interval | 60 | 重连尝试间隔（秒） |
| solitary_timeout | 600 | 独处模式超时（秒） |

## API 参考

### OpenClawHeartbeat

| 方法 | 说明 |
|------|------|
| `start()` | 启动心跳系统 |
| `stop()` | 停止心跳系统 |
| `beat()` | 手动触发一次心跳 |
| `add_task(desc, is_critical)` | 添加任务 |
| `get_status()` | 获取状态（active/solitary/syncing/offline） |
| `get_status_text()` | 获取带emoji的状态文本 |
| `get_stats()` | 获取详细统计信息 |

### HeartbeatStateMachine

| 方法 | 说明 |
|------|------|
| `add_task_simple(desc, is_critical)` | 添加任务 |
| `get_next_task()` | 获取下一个任务（根据当前模式过滤） |
| `complete_task(task_id, result)` | 标记任务完成 |
| `get_pending_tasks()` | 获取待处理任务列表 |
| `get_completed_tasks()` | 获取已完成任务列表 |

## OpenClaw 集成

在 OpenClaw 的 `HEARTBEAT.md` 中配置：

```markdown
# 断线自愈心跳系统已激活
# 当连续3次心跳未响应时，自动进入独处模式
# 关键任务会继续执行，无需人工干预
```

## 与 OpenClaw Agent 集成

```python
from skills.smart_heartbeat.scripts import OpenClawHeartbeat

# 初始化
hb = OpenClawHeartbeat(
    gateway_url="http://localhost:18789",
    storage_path="heartbeat_state.json",
    on_task_execute=lambda t: agent.execute(t),
)

# 会话开始时启动
hb.start()

# 会话结束时停止
hb.stop()
```

## License

MIT
