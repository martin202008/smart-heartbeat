# -*- coding: utf-8 -*-
"""
Smart-Heartbeat Example
断线自愈心跳系统使用示例
"""
from skills.smart_heartbeat.scripts import OpenClawHeartbeat


def example_basic():
    """基本使用示例"""
    def execute_task(task):
        print(f"执行: {task.description[:30]}...")
        return {"status": "success"}

    hb = OpenClawHeartbeat(
        gateway_url="http://localhost:18789",
        heartbeat_interval=5.0,
        missed_threshold=2,
        reconnect_interval=30,
        solitary_timeout=60,
        storage_path="heartbeat_state.json",
        on_task_execute=execute_task,
    )

    # 添加任务
    hb.add_task("完成重要报告", is_critical=True)
    hb.add_task("普通任务B", is_critical=False)

    hb.start()

    # 模拟运行
    import time
    for i in range(10):
        time.sleep(1)
        print(f"[{i+1}s] {hb.get_status_text()} | beats={hb.get_stats()['total_external_beats']}")

    hb.stop()
    print("Done!")


if __name__ == "__main__":
    example_basic()
