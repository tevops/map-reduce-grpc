import glob
import grpc

from pathlib import Path
from typing import List, Dict
from concurrent import futures
from collections import Counter

from counter.grpc_files import worker_pb2, worker_pb2_grpc
from counter.grpc_files import driver_pb2, driver_pb2_grpc
from counter.manager import engage_worker

from counter.utils.constants import (
    MAP, REDUCE, NOMORETASKS,
    OUTPUT, INTERMEDIATE,
)
from counter.utils import (
    worker_logger as logger,
    local_port, wait,
    main_logger,
)


class Worker(worker_pb2_grpc.WorkerServicer):
    """Executes map and reduce tasks assigned by the Driver."""

    def __init__(self):
        logger.debug("Worker initialized")

    def askForTask(self, request, context):
        """Connect to the Driver and pull tasks until none remain."""
        driver_addr = local_port(port=request.port)

        for attempt in range(5):
            logger.info(f"Connecting to Driver on {driver_addr} (attempt {attempt + 1}/5)")
            channel = grpc.insecure_channel(driver_addr)

            try:
                grpc.channel_ready_future(channel).result(timeout=10)
            except grpc.FutureTimeoutError:
                logger.info("Could not reach Driver, retrying in 5 seconds")
                wait(5)
                continue

            driver = driver_pb2_grpc.DriverStub(channel)

            while True:
                try:
                    task = driver.requestTask(driver_pb2.task(count=1))
                except grpc.RpcError as e:
                    logger.error(f"RPC error requesting task: {e}")
                    break

                if task.taskType in (MAP, REDUCE):
                    try:
                        self._execute(task)
                        response = driver.reportTask(
                            driver_pb2.taskStatus(taskID=task.taskID)
                        )
                        if response.code == 300:
                            logger.info("All tasks finished, exiting")
                            return worker_pb2.status(code=300)
                    except Exception:
                        logger.exception(f"Failed task {task.taskID}")

                elif task.taskType == NOMORETASKS:
                    logger.info("No more tasks, exiting")
                    return worker_pb2.status(code=300)

                else:
                    logger.info("No tasks available yet, waiting")
                    wait(5)

        return worker_pb2.status(code=300)

    def _execute(self, task):
        """Dispatch a task to the appropriate handler."""
        if task.taskType == MAP:
            self.map(
                inputFile=task.inputFile,
                noOfReducers=task.noOfReducers,
                mapID=task.mapID,
            )
        elif task.taskType == REDUCE:
            self.reduce(reduceID=task.reduceID)

    def map(self, inputFile: str, noOfReducers: int, mapID: int, **_) -> None:
        logger.debug(f"Map task: file={inputFile}, mapID={mapID}")
        words = self.read_input_file(input_file=inputFile)
        buckets = self.split_to_intermediate(
            no_of_reducers=noOfReducers,
            words=words,
        )
        for bucket_id, bucket in enumerate(buckets):
            self.write_map_results(
                map_id=mapID,
                bucket_id=bucket_id,
                results=bucket,
            )

    def reduce(self, reduceID: int, **_) -> None:
        logger.debug(f"Reduce task: reduceID={reduceID}")
        intermediate_files = self.collect_intermediate_files(reduce_id=reduceID)
        counts = self.apply_counting(intermediate_files=intermediate_files)
        self.write_reduce_results(reduce_id=reduceID, results=counts)

    @staticmethod
    def read_input_file(input_file: str) -> List:
        with open(input_file, "r") as f:
            words = f.read().lower().split()
        return [w for w in words if w.isalpha()]

    @staticmethod
    def split_to_intermediate(no_of_reducers: int, words: List[str]) -> List[List]:
        """Partitions words into reducer buckets by first letter."""
        buckets = [[] for _ in range(no_of_reducers)]
        for word in words:
            bucket_index = (ord(word[0]) - 97) % no_of_reducers
            buckets[bucket_index].append(word)
        return buckets

    @staticmethod
    def write_map_results(map_id: int, bucket_id: int, results: List):
        path = Path(INTERMEDIATE, f"mr-{map_id}-{bucket_id}")
        with open(path, "w") as f:
            f.write("\n".join(results))

    @staticmethod
    def collect_intermediate_files(reduce_id) -> List[str]:
        return glob.glob(f"./{INTERMEDIATE.name}/*-{reduce_id}")

    @staticmethod
    def apply_counting(intermediate_files: List) -> Counter:
        counter = Counter()
        for filepath in intermediate_files:
            with open(filepath, "r") as f:
                words = f.read().split()
            counter.update(words)
        return counter

    @staticmethod
    def write_reduce_results(reduce_id, results: Dict):
        path = Path(OUTPUT, f"out-{reduce_id}")
        with open(path, "w") as f:
            f.write(
                "\n".join(
                    f"{word.capitalize()} {count}"
                    for word, count in results.items()
                )
            )


def start_worker(port, timeout, engage: bool = True):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    worker_pb2_grpc.add_WorkerServicer_to_server(Worker(), server)
    server.add_insecure_port(local_port(port))

    try:
        server.start()
        main_logger.info(f"Worker running on {local_port(port)}")

        if engage:
            success = engage_worker(port=port)
            if success:
                server.stop(0)

    except KeyboardInterrupt:
        server.stop(0)
    server.wait_for_termination(timeout=int(timeout))


if __name__ == "__main__":
    from argparse import ArgumentParser

    parser = ArgumentParser(description="Start a MapReduce worker")
    parser.add_argument("--port", "-p", type=str, required=True)
    parser.add_argument("--timeout", "-t", type=str, default="60")
    parser.add_argument("--no-engage", action="store_true", default=False,
                        help="Start without immediately requesting tasks.")
    args = parser.parse_args()

    start_worker(
        port=args.port,
        timeout=args.timeout,
        engage=not args.no_engage,
    )
