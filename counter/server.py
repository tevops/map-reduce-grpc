import glob
import grpc
import time
import uuid
import threading

from enum import Enum, auto
from concurrent import futures
from dataclasses import dataclass
from typing import Dict, Optional

from counter.grpc_files import driver_pb2
from counter.grpc_files import driver_pb2_grpc
from counter.manager import submit_task_to_driver
from counter.utils import (
    driver_logger as logger,
    local_port,
    config,
)
from counter.utils.constants import (
    MAP, REDUCE, EID,
    NOTASKSYET, NOMORETASKS,
)


class TaskState(Enum):
    PENDING = auto()
    ASSIGNED = auto()
    COMPLETED = auto()


@dataclass
class TaskRecord:
    task_id: str
    task_type: str
    state: TaskState = TaskState.PENDING
    assigned_at: Optional[float] = None
    map_id: int = 0
    input_file: str = ""
    no_of_reducers: int = 0
    reduce_id: int = 0


def no_more_tasks():
    return driver_pb2.taskMetadata(
        mapID=0,
        taskID=EID,
        taskType=NOMORETASKS,
        reduceID=0,
        inputFile="",
        noOfReducers=0,
    )


def come_back_later():
    return driver_pb2.taskMetadata(
        mapID=0,
        taskID=EID,
        taskType=NOTASKSYET,
        reduceID=0,
        inputFile="",
        noOfReducers=0,
    )


class Driver(driver_pb2_grpc.DriverServicer):
    """
    Coordinates a map-reduce job. Dispatches tasks to workers on
    request, enforces map-before-reduce ordering, and reassigns
    tasks that exceed the timeout.
    """
    TASK_TIMEOUT = 30.0

    def __init__(self):
        self._lock = threading.Lock()
        self._tasks: Dict[str, TaskRecord] = {}
        self._phase = "IDLE"
        self._no_of_reducers = 0
        self._no_of_mappers = 0
        logger.info(f"Driver initialized on port {config.driver_port}")

    @staticmethod
    def _new_id() -> str:
        return uuid.uuid4().hex[:12]

    def _reap_stale_tasks(self):
        now = time.monotonic()
        for task in self._tasks.values():
            if (task.state == TaskState.ASSIGNED
                    and task.assigned_at is not None
                    and now - task.assigned_at > self.TASK_TIMEOUT):
                logger.info(f"Task {task.task_id} timed out, re-queuing")
                task.state = TaskState.PENDING
                task.assigned_at = None

    def _all_completed(self, task_type: str) -> bool:
        return all(
            t.state == TaskState.COMPLETED
            for t in self._tasks.values()
            if t.task_type == task_type
        )

    def _next_pending(self, task_type: str) -> Optional[TaskRecord]:
        for task in self._tasks.values():
            if task.task_type == task_type and task.state == TaskState.PENDING:
                return task
        return None

    def _create_reduce_tasks(self):
        for rid in range(self._no_of_reducers):
            task_id = self._new_id()
            self._tasks[task_id] = TaskRecord(
                task_id=task_id,
                task_type=REDUCE,
                reduce_id=rid,
            )
        logger.info(f"Created {self._no_of_reducers} reduce tasks")

    def _to_proto(self, record: TaskRecord):
        return driver_pb2.taskMetadata(
            mapID=record.map_id,
            taskID=record.task_id,
            taskType=record.task_type,
            reduceID=record.reduce_id,
            inputFile=record.input_file,
            noOfReducers=record.no_of_reducers,
        )

    def startDriver(self, request, context):
        """Accept a job: discover input files and create map tasks."""
        with self._lock:
            if self._phase != "IDLE":
                logger.warning("startDriver called while a job is active")
                return driver_pb2.status(code=409)

            files = sorted(glob.glob(f"{request.filesDirectory}/*.txt"))
            if not files:
                logger.error(f"No .txt files found in {request.filesDirectory}")
                return driver_pb2.status(code=400)

            self._no_of_mappers = len(files)
            self._no_of_reducers = request.noOfReducers

            for i, filepath in enumerate(files):
                task_id = self._new_id()
                self._tasks[task_id] = TaskRecord(
                    task_id=task_id,
                    task_type=MAP,
                    map_id=i,
                    input_file=filepath,
                    no_of_reducers=self._no_of_reducers,
                )

            self._phase = "MAP"
            logger.info(
                f"Job accepted: {self._no_of_mappers} map tasks "
                f"over {self._no_of_reducers} reducers"
            )
            return driver_pb2.status(code=200)

    def requestTask(self, request, context):
        """Hand out the next available task to a requesting worker."""
        with self._lock:
            self._reap_stale_tasks()

            if self._phase == "IDLE":
                return come_back_later()

            if self._phase == "DONE":
                return no_more_tasks()

            if self._phase == "MAP":
                task = self._next_pending(MAP)
                if task:
                    task.state = TaskState.ASSIGNED
                    task.assigned_at = time.monotonic()
                    logger.debug(f"Assigned map task {task.task_id}")
                    return self._to_proto(task)

                if self._all_completed(MAP):
                    self._create_reduce_tasks()
                    self._phase = "REDUCE"
                    logger.info("Map phase complete, entering reduce phase")
                else:
                    return come_back_later()

            if self._phase == "REDUCE":
                task = self._next_pending(REDUCE)
                if task:
                    task.state = TaskState.ASSIGNED
                    task.assigned_at = time.monotonic()
                    logger.debug(f"Assigned reduce task {task.task_id}")
                    return self._to_proto(task)

                if self._all_completed(REDUCE):
                    self._phase = "DONE"
                    logger.info("All tasks complete")
                    return no_more_tasks()

                return come_back_later()

            return come_back_later()

    def reportTask(self, request, context):
        """Mark a task as completed."""
        with self._lock:
            task = self._tasks.get(request.taskID)
            if task is None:
                logger.warning(f"Unknown task ID: {request.taskID}")
                return driver_pb2.status(code=404)

            task.state = TaskState.COMPLETED
            task.assigned_at = None
            logger.info(f"Task {request.taskID} ({task.task_type}) completed")

            all_done = (
                self._phase == "REDUCE" and self._all_completed(REDUCE)
            )
            if all_done:
                self._phase = "DONE"
                logger.info("All tasks finished")
                return driver_pb2.status(code=300)

            return driver_pb2.status(code=200)


def start_driver(port: str, timeout: str, input_file: str = None):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    driver_pb2_grpc.add_DriverServicer_to_server(Driver(), server)
    server.add_insecure_port(local_port(port))

    try:
        server.start()
        logger.info(f"Driver serving on {local_port(port)}")
        if input_file:
            submit_task_to_driver(filesDirectory=input_file)
    except KeyboardInterrupt:
        server.stop(0)
    server.wait_for_termination(timeout=int(timeout))
