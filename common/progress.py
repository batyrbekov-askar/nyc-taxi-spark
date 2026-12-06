"""
Вывод хода выполнения Spark-запросов в консоль.
"""

def show_progress(stages, inflight_tasks, operation_id, done, **kwargs):
    """Обработчик прогресса для Spark Connect: печатает выполненные задачи."""
    if stages:
        total = sum(s.num_tasks for s in stages)
        completed = sum(s.num_completed_tasks for s in stages)
        print(f"\r  задачи: {completed}/{total}, выполняется: {inflight_tasks}", end="")
    if done:
        print("  ✓ готово")