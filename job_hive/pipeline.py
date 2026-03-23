from typing import TYPE_CHECKING, List, Any, Optional, Dict
import uuid

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output is passed as input to the next job.
    """

    def __init__(self, *jobs: 'Job') -> None:
        self._jobs = list(jobs)
        self._locked = False
        self._pipeline_id = str(uuid.uuid4())

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot be modified after commit")
        self._jobs.append(delay_job)

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def lock(self) -> bool:
        return self._locked

    @property
    def pipeline_id(self) -> str:
        return self._pipeline_id

    @property
    def first_job(self) -> Optional['Job']:
        """Returns the first job in the pipeline."""
        if self._jobs:
            return self._jobs[0]
        return None

    @property
    def last_job(self) -> Optional['Job']:
        """Returns the last job in the pipeline."""
        if self._jobs:
            return self._jobs[-1]
        return None

    def prepare_jobs(self) -> None:
        """
        Prepare all jobs in the pipeline for execution.
        Injects pipeline context into the first job.
        """
        if not self._jobs:
            return

        # 存储pipeline元数据到第一个任务
        first_job = self._jobs[0]
        pipeline_data = {
            'pipeline_id': self._pipeline_id,
            'job_ids': [job.job_id for job in self._jobs],
            'current_index': 0,
            'total_jobs': len(self._jobs)
        }

        # 将pipeline数据注入到第一个任务的kwargs中
        if not first_job._kwargs:
            first_job._kwargs = {}
        first_job._kwargs['_pipeline_context'] = pipeline_data

    @staticmethod
    def is_pipeline_job(job: 'Job') -> bool:
        """
        Check if a job is part of a pipeline.
        """
        if not job._kwargs:
            return False
        return '_pipeline_context' in job._kwargs or '_pipeline_meta' in job._kwargs

    @staticmethod
    def get_pipeline_context(job: 'Job') -> Optional[Dict[str, Any]]:
        """
        Get pipeline context from a job.
        """
        if not job._kwargs:
            return None
        context = job._kwargs.get('_pipeline_context')
        if context is None:
            context = job._kwargs.get('_pipeline_meta')
        return context

    @staticmethod
    def get_next_job_id(job: 'Job') -> Optional[str]:
        """
        Get the next job ID in the pipeline.
        Returns None if this is the last job.
        """
        context = Pipeline.get_pipeline_context(job)
        if context is None:
            return None

        job_ids = context.get('job_ids', [])
        current_index = context.get('current_index', 0)

        if current_index + 1 >= len(job_ids):
            return None

        return job_ids[current_index + 1]

    @staticmethod
    def prepare_next_job(next_job: 'Job', result: Any, current_context: Dict[str, Any]) -> None:
        """
        Prepare the next job in the pipeline with the current job's result.
        """
        if not next_job._kwargs:
            next_job._kwargs = {}

        job_ids = current_context.get('job_ids', [])
        current_index = current_context.get('current_index', 0)

        next_job._kwargs['_pipeline_result'] = result
        next_job._kwargs['_pipeline_meta'] = {
            'pipeline_id': current_context.get('pipeline_id'),
            'job_ids': job_ids,
            'current_index': current_index + 1,
            'total_jobs': current_context.get('total_jobs')
        }

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self) -> int:
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(jobs={self._jobs}, pipeline_id={self._pipeline_id})"
