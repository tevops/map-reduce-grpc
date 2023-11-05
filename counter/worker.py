import glob
import grpc

from pathlib import Path
from typing import List, Dict


from concurrent import futures
from collections import Counter



import counter.server.worker_pb2 as worker
from counter.server.worker_pb2_grpc import (
    add_WorkerServicer_to_server as add_worker,
    WorkerServicer,
)

from counter.utils.constants import (
    OUTPUT, INTERMEDIATE,
)
from counter.utils import (
    worker_logger as logger,
    local_port,
    wait, main_logger,
)

class Worker(WorkerServicer):
    

    def __init__(self):
        super().__init__()

    def setDriverPort(self, request, context):
        self.driver_port = request.port
        logger.debug(f"RETRIEVED DRIVER PORT {request.port}")
        return worker.status(code=200)


    def map(self, request, context):
        logger.debug("STARTING MAP PROCESS")
        words = self.read_input_file(inputFile=request.filePath)
        intermediate_files = self.split_to_intermediate(
            no_of_reducers=request.noOfReducers,
            words=words,
        )
        for bucket_id, intermediate_file in enumerate(intermediate_files):
            self.write_map_results(
                        mapid=request.mapID,
                        bucket_id=bucket_id,
                        results=intermediate_file,
                    )

        return worker.status(code=200)

    def reduce(self, request, context):
        logger.debug("STARTING REDUCE PROCESS")

        intermediate_files = self.collect_intermediate_files(request_id=request.id)
        final_results = self.apply_counting(intermediate_files=intermediate_files)
        self.write_reduce_results(reduce_id=request.id, results=final_results)

        return worker.status(code=200)

    def terminate(self, request, context):
        pass

    @staticmethod
    def read_input_file(inputFile: str) -> List:
        """ Returns all substrings with alphabetic characters. """
        logger.debug(f"READING {inputFile}")

        with open(inputFile, "r") as file:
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
    def write_map_results(mapid: int, bucket_id: int, results: List):
        with open(
                Path(
                    INTERMEDIATE,
                    f"mr-{mapid}-{bucket_id}",
                ).as_posix(),  "w+") as file:
            file.write("\n".join(results))

    @staticmethod
    def collect_intermediate_files(request_id):
        logger.debug(f"COLLECTING INTERMEDIATE FILES")
        return glob.glob(f"./{INTERMEDIATE.name}/*-{request_id}")

    @staticmethod
    def apply_counting(intermediate_files: List):
        logger.debug(f"APPLYING COUNTING ON {len(intermediate_files)} FILES")
        counter = Counter([])
        for file in intermediate_files:
            with open(file, 'r') as content:
                words = content.read().split()
            counter.update(words)
        return counter

    @staticmethod
    def write_reduce_results(reduce_id: int, results: Dict):
        write_path = Path(OUTPUT, f"out-{reduce_id}")
        logger.debug(f"COLLECTING INTERMEDIATE FILES IN {write_path}")
        with open(write_path, 'w+') as file:
            file.write(
                "\n".join(
                    f"{word.capitalize()} {count}" for word, count in results.items()
                )
            )




def start_worker(port, timeout):
    main_logger.info(f"STARTING WORKER ON {port}")
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    add_worker(Worker(), server)


    server.add_insecure_port(local_port(port))
    server.start()

    try:
        while True:
            wait()
            logger.debug(f"RUNNING ON PORT {port}")
    except KeyboardInterrupt:
        server.stop(0)
