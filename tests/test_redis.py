from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job
from job_hive import Group
from job_hive import Pipeline

work = HiveWork(queue=RedisQueue(name="test", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def hello(index):
    print('你是', index)
    # 判断index是否为3，如果是3则抛出异常
    if index == 3:
        raise Exception('test')
    text = 'hello world {}'.format(index)
    return text


@work.delay_task()
def add_one(value):
    print('Adding one to', value)
    return value + 1


@work.delay_task()
def multiply_by_two(value):
    print('Multiplying', value, 'by two')
    return value * 2


if __name__ == '__main__':
    # Test Group functionality
    print("Testing Group functionality...")
    group = Group(
        hello(1),
        hello(2),
        hello(3),
        hello(4),
        hello(5),
    )
    work.group_commit(group)
    work.work(result_ttl=30)
    
    # Test Pipeline functionality
    print("\nTesting Pipeline functionality...")
    pipeline = Pipeline(
        add_one(1),
        multiply_by_two,
        add_one
    )
    job_id = work.push_pipeline(pipeline)
    print(f"Pipeline job ID: {job_id}")
    work.work(result_ttl=30)