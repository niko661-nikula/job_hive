"""
测试 Pipeline 功能的示例脚本
"""
import time
from job_hive import HiveWork, Pipeline
from job_hive.queue.redis_queue import RedisQueue

# 定义一些测试任务函数
def add_one(x):
    """给输入加1"""
    print(f"add_one called with: {x}")
    result = x + 1
    print(f"add_one result: {result}")
    return result

def multiply_by_two(x):
    """将输入乘以2"""
    print(f"multiply_by_two called with: {x}")
    result = x * 2
    print(f"multiply_by_two result: {result}")
    return result

def to_string(x):
    """将输入转换为字符串"""
    print(f"to_string called with: {x}")
    result = f"Result is: {x}"
    print(f"to_string result: {result}")
    return result

def main():
    # 创建Redis队列
    queue = RedisQueue(name="test_pipeline", host="localhost", port=6379, db=0)

    # 创建HiveWork实例
    work = HiveWork(queue)

    # 使用delay_task装饰器创建延迟任务
    @work.delay_task()
    def task1(x):
        return add_one(x)

    @work.delay_task()
    def task2(x):
        return multiply_by_two(x)

    @work.delay_task()
    def task3(x):
        return to_string(x)

    # 创建Pipeline：任务将按顺序执行，上一个任务的输出作为下一个任务的输入
    # 预期执行流程: 5 -> add_one(5) = 6 -> multiply_by_two(6) = 12 -> to_string(12) = "Result is: 12"
    job1 = task1(5)  # 第一个任务的入参为5
    job2 = task2()   # 第二个任务接收第一个任务的返回值
    job3 = task3()   # 第三个任务接收第二个任务的返回值

    pipeline = Pipeline(job1, job2, job3)

    # 提交pipeline到队列
    work.pipeline_commit(pipeline)

    print(f"Pipeline submitted with ID: {pipeline.pipeline_id}")
    print(f"First job ID: {pipeline.first_job.job_id}")
    print(f"Last job ID: {pipeline.last_job.job_id}")
    print(f"Total jobs in pipeline: {len(pipeline)}")

    # 等待最后一个任务完成并获取结果
    print("\nWaiting for pipeline to complete...")
    final_job = work.wait(pipeline.last_job.job_id)

    if final_job:
        print(f"\nFinal job status: {final_job.status}")
        print(f"Final result: {final_job.result}")
    else:
        print("Failed to get final job result")

if __name__ == "__main__":
    main()
