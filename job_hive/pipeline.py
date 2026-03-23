from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._jobs)

    def __call__(self, *args, **kwargs):
        """
        Execute the pipeline by running jobs in sequence,
        passing the result of each job as the argument to the next.
        """
        if not self._jobs:
            return None
        
        # Use the provided args and kwargs for the first job
        result = self._jobs[0](*args, **kwargs)
        
        # Pass the result of the previous job as the argument to the next
        for job in self._jobs[1:]:
            result = job(result)
        
        return result

    def __repr__(self):
        return f"Pipeline(jobs={self._jobs})"

    def to_job(self, *args, **kwargs):
        """
        Convert the pipeline to a single job that executes the pipeline.
        """
        from job_hive.job import Job
        
        def pipeline_wrapper():
            return self(*args, **kwargs)
        
        return Job(pipeline_wrapper)
