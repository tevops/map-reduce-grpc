from counter.client import Worker
from counter.server import Driver, TaskState
from counter.utils.constants import MAP, REDUCE, NOMORETASKS, NOTASKSYET


class FakeRequest:
    """Stand-in for protobuf request objects in unit tests."""
    def __init__(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)


def test_task_type_keys():
    """Worker must expose map and reduce as callable methods."""
    assert hasattr(Worker, MAP)
    assert hasattr(Worker, REDUCE)


def test_start_driver_creates_map_tasks(tmp_path):
    for i in range(3):
        (tmp_path / f"file{i}.txt").write_text(f"word{i}")

    driver = Driver()
    result = driver.startDriver(
        FakeRequest(filesDirectory=str(tmp_path), noOfReducers=2, noOfMappers=3),
        None,
    )
    assert result.code == 200
    assert driver._phase == "MAP"
    map_tasks = [t for t in driver._tasks.values() if t.task_type == MAP]
    assert len(map_tasks) == 3


def test_mapper_count_from_files_not_config(tmp_path):
    """noOfMappers in the request is ignored; actual file count decides."""
    for i in range(2):
        (tmp_path / f"file{i}.txt").write_text("hello")

    driver = Driver()
    driver.startDriver(
        FakeRequest(filesDirectory=str(tmp_path), noOfReducers=1, noOfMappers=100),
        None,
    )
    map_tasks = [t for t in driver._tasks.values() if t.task_type == MAP]
    assert len(map_tasks) == 2


def test_rejects_second_job(tmp_path):
    (tmp_path / "file.txt").write_text("hello")
    driver = Driver()
    req = FakeRequest(filesDirectory=str(tmp_path), noOfReducers=1, noOfMappers=1)
    assert driver.startDriver(req, None).code == 200
    assert driver.startDriver(req, None).code == 409


def test_request_before_job():
    driver = Driver()
    task = driver.requestTask(FakeRequest(count=1), None)
    assert task.taskType == NOTASKSYET


def test_dispatches_map_first(tmp_path):
    for i in range(2):
        (tmp_path / f"file{i}.txt").write_text(f"word{i}")

    driver = Driver()
    driver.startDriver(
        FakeRequest(filesDirectory=str(tmp_path), noOfReducers=1, noOfMappers=2),
        None,
    )
    task = driver.requestTask(FakeRequest(count=1), None)
    assert task.taskType == MAP


def test_map_before_reduce_barrier(tmp_path):
    """Reduce tasks are only dispatched after all map tasks complete."""
    (tmp_path / "file.txt").write_text("hello")

    driver = Driver()
    driver.startDriver(
        FakeRequest(filesDirectory=str(tmp_path), noOfReducers=2, noOfMappers=1),
        None,
    )

    task = driver.requestTask(FakeRequest(count=1), None)
    assert task.taskType == MAP
    driver.reportTask(FakeRequest(taskID=task.taskID), None)

    task = driver.requestTask(FakeRequest(count=1), None)
    assert task.taskType == REDUCE


def test_come_back_when_tasks_in_flight(tmp_path):
    """If all tasks are assigned but not complete, workers are told to wait."""
    (tmp_path / "file.txt").write_text("hello")

    driver = Driver()
    driver.startDriver(
        FakeRequest(filesDirectory=str(tmp_path), noOfReducers=1, noOfMappers=1),
        None,
    )

    driver.requestTask(FakeRequest(count=1), None)
    second = driver.requestTask(FakeRequest(count=1), None)
    assert second.taskType == NOTASKSYET


def test_stale_task_reassignment(tmp_path):
    """Tasks exceeding the timeout are re-queued and re-assigned."""
    (tmp_path / "file.txt").write_text("hello")

    driver = Driver()
    driver.TASK_TIMEOUT = 0
    driver.startDriver(
        FakeRequest(filesDirectory=str(tmp_path), noOfReducers=1, noOfMappers=1),
        None,
    )

    first = driver.requestTask(FakeRequest(count=1), None)
    assert first.taskType == MAP

    second = driver.requestTask(FakeRequest(count=1), None)
    assert second.taskType == MAP
    assert second.taskID == first.taskID


def test_full_lifecycle(tmp_path):
    """Map -> report -> reduce -> report -> done."""
    (tmp_path / "file.txt").write_text("hello")

    driver = Driver()
    driver.startDriver(
        FakeRequest(filesDirectory=str(tmp_path), noOfReducers=1, noOfMappers=1),
        None,
    )

    task = driver.requestTask(FakeRequest(count=1), None)
    assert task.taskType == MAP
    driver.reportTask(FakeRequest(taskID=task.taskID), None)

    task = driver.requestTask(FakeRequest(count=1), None)
    assert task.taskType == REDUCE
    response = driver.reportTask(FakeRequest(taskID=task.taskID), None)
    assert response.code == 300

    task = driver.requestTask(FakeRequest(count=1), None)
    assert task.taskType == NOMORETASKS
