import glob
import grpc

from pathlib import Path
from typing import List, Dict

from concurrent import futures
from collections import Counter
from argparse import ArgumentParser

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
    """
    A client class that does map-reduce 
    operations if Driver provides. 
    """
    logger.debug('--init--')

    def askForTask(self, request, context):
        """
        Invoked to make the Worker start looking for tasks.
            :param request:
            :param context:
            :return:
        """
        for attempt in range(5):
            logger.info(f"CONNECTING TO DRIVER ON: {request.port}")
            channel = grpc.insecure_channel(
                local_port(port=request.port)
            )
            tasks_complete: bool = False
            while not tasks_complete:
                try:
                    grpc.channel_ready_future(channel).result(timeout=10)
                    driver = driver_pb2_grpc.DriverStub(channel)

                    task = driver.requestTask(
                        driver_pb2.task(count=1)
                    )
                    logger.debug(f"TASK {task}")
                    if task.taskType in [MAP, REDUCE]:
                        """
                            string inputFile = 1;
                            int32 noOfReducers = 2;
                            int32 mapID = 3;
                            string reduceID = 4;
                            string taskID = 5;
                        """
                        try:
                            logger.debug(task.taskType)
                            getattr(self, task.taskType).__call__(
                                mapID = task.mapID,
                                reduceID=task.reduceID,
                                inputFile=task.inputFile,
                                noOfReducers = task.noOfReducers,
                            )
                            try:
                                response = driver.reportTask(
                                    driver_pb2.taskStatus(
                                        taskID=task.taskID,
                                    )
                                )
                                logger.debug(f"REPORTED {response}")
                                if response.code == 300:
                                    logger.info("ALL TASKS FINISHED - EXITING")
                                    tasks_complete = True

                            except Exception as e:
                                logger.critical(e)

                        except grpc.RpcError as rpc_error:
                            logger.debug("RPC EXCEPTION OCCURRED")
                            logger.debug(rpc_error)

                        except Exception as e:
                            logger.debug("GENERAL EXCEPTION OCCURRED")

                            logger.debug(task)
                            logger.exception(e)


                    elif task.taskType == NOMORETASKS:
                        logger.info("NO MORE TASKS TO COMPLETE")
                        return worker_pb2.status(code=300)

                    else:
                        logger.debug(task)
                        logger.info("NO TASKS YET; WILL ASK LATER")
                        wait(5)

                except grpc.FutureTimeoutError:
                    logger.info(
                        f"COULD NOT CONNECT TO DRIVER - "
                        f"TRYING IN 5 SECONDS ATTEMPT:{attempt+1}/5"
                    )
                    wait(5)
                    break

        return worker_pb2.status(code=300)

    def map(self, inputFile: str, noOfReducers: int, mapID: int, **_) -> None:
        """
        Performs map operation and writes the final results into intermediary files.

        :param inputFile: Path to read raw text from.
        :param noOfReducers: Number of final buckets to put in.
        :param mapID: Map task ID - decided by the Driver.
        :param _: To avoid TypeError: during dynamic calls.

        """
        logger.debug("STARTING MAP PROCESS")
        words = self.read_input_file(input_file=inputFile)
        intermediate_files = self.split_to_intermediate(
            no_of_reducers=noOfReducers,
            words=words,
        )
        for bucket_id, intermediate_file in enumerate(intermediate_files):
            self.write_map_results(
                        map_id=mapID,
                        bucket_id=bucket_id,
                        results=intermediate_file,
                    )
        logger.debug("MAP PROCESS FINISHED")


    def reduce(self, reduceID: str, **_) -> None:
        """
        Performs reduce operation over intermediary files
        and stores result into 'out' folder.

        :param reduceID: Provided by the Driver - used to select
                         which files to reduce over
        :param _: To avoid TypeError: during dynamic calls.
        """
        logger.debug("STARTING REDUCE PROCESS")

        intermediate_files = self.collect_intermediate_files(reduce_id=reduceID)
        final_results = self.apply_counting(intermediate_files=intermediate_files)
        self.write_reduce_results(reduce_id=reduceID, results=final_results)

        logger.debug("REDUCE PROCESS FINISHED")

    @staticmethod
    def read_input_file(input_file: str) -> List:
        """ Returns all substrings with alphabetic characters. """
        logger.debug(f"READING {input_file}")

        with open(input_file, "r") as file:
            words = file.read().lower()
            words = words.split()

        return list(
            filter(
                lambda word: word.isalpha(),
                words,
            )
        )

    @staticmethod
    def split_to_intermediate(
            no_of_reducers: int,
            words: List[str],
    ) -> List[List]:

        """ Splits words into intermediate buckets."""

        intermediate = [[] for i in range(no_of_reducers)]
        position = lambda x: ord(x) - 97

        for word in words:
            bucket_index = position(word[0]) % no_of_reducers
            intermediate[bucket_index].append(word)
        return intermediate


    @staticmethod
    def write_map_results(map_id: int, bucket_id: int, results: List):
        """
        :param map_id: Provided by Driver
        :param bucket_id: Calculated in Worker.split_to_intermediate() method.
        :param results: List of word strings.
        :return:
        """
        write_path = Path(
                    INTERMEDIATE,
                    f"mr-{map_id}-{bucket_id}",
                )
        logger.debug(f"WRITING {write_path}")
        with open(write_path.as_posix(),  "w+") as file:
            file.write("\n".join(results))

    @staticmethod
    def collect_intermediate_files(reduce_id):
        """ Collects files which have pattern *-reduce_id in name. """
        logger.debug(f"COLLECTING INTERMEDIATE FILES")
        return glob.glob(f"./{INTERMEDIATE.name}/*-{reduce_id}")

    @staticmethod
    def apply_counting(intermediate_files: List):
        """ Counts words from list of intermediate files. """
        logger.debug(f"APPLYING COUNTING ON {len(intermediate_files)} FILES")
        counter = Counter([])
        for file in intermediate_files:
            with open(file, 'r') as content:
                words = content.read().split()
            counter.update(words)
        return counter

    @staticmethod
    def write_reduce_results(reduce_id: str, results: Dict):
        """ Writes final reduced counts into 'out' folder. """
        write_path = Path(OUTPUT, f"out-{reduce_id}")
        logger.debug(f"WRITING {write_path}")
        with open(write_path, 'w+') as file:
            file.write(
                "\n".join(
                    f"{word.capitalize()} {count}" for word, count in results.items()
                )
            )




def start_worker(port, timeout, engage: bool = True):
    """
    Starts Worker class.

    :param port: the port on which the Worker will be running.
    :param timeout: Shut down if idle.
    :param engage: Whether the Worker should start pinging
                   the Driver for tasks upon startup.

    """
    main_logger.info(f"STARTING WORKER ON {port}")

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    worker_pb2_grpc.add_WorkerServicer_to_server(Worker(), server)
    server.add_insecure_port(local_port(port))

    try:
        server.start()
        main_logger.info(f"WORKER RUNNING ON {port}")

        if engage:
            success = engage_worker(port=port)

            if success:
                server.stop(0)

    except KeyboardInterrupt:
        server.stop(0)
    server.wait_for_termination(timeout=int(timeout))


def parse_args():
    parser = ArgumentParser(
                        prog="Worker arg parser",
                        description="Starts a worker")


    parser.add_argument(
        '--port', '-p', type=str,
        help="The port on which to start a Worker"
    )
    parser.add_argument(
        '--timeout', '-t', type=str,
        help="The timeout value to terminate"    )

    parser.add_argument(
        '--engage', action='store_true', default=True,
        help="Whether the worker should attempt asking for tasks upon starting."
    )
    # PLACEHOLDERS
    parser.add_argument('--llevel:DEBUG', action="store_true")
    parser.add_argument('--llevel:INFO', action="store_true")
    parser.add_argument('--llevel:WARNING', action="store_true")
    parser.add_argument('--llevel:CRITICAL', action="store_true")


    return parser.parse_args()

if __name__ == '__main__':
    args = parse_args()
    start_worker(
        port=args.port,
        timeout=args.timeout,
        engage=args.engage,
    )