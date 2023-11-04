from concurrent import futures
import glob
import sys
import time
import grpc

import counter.server.worker_pb2 as workers_pb2
import counter.server.worker_pb2_grpc as workers_pb2_grpc

from  counter.server import driver_pb2_grpc
from counter.server import driver_pb2
from counter.utils.loggers import get_logger


class Driver(driver_pb2_grpc.DriverServicer):

    def __init__(self) -> None:
        super().__init__()
        self.workers = {}
        self.logger = get_logger("Driver")
        self.logger.debug("-- init -- ")

    def retrieve_available_worker(self):
        for port, worker in self.workers.items():
            if worker[0] == 0:
                self.logger.debug(f"FOUND AVAILABLE WORKER ON PORT: {port}")
                return port

        return False

    def mapTasks(self, port, filePath, mapID, noOfReducers):
        self.workers[port][0] = 1

        try:
            request = workers_pb2.mapMetadata(filePath=filePath, mapID=mapID, noOfReducers=noOfReducers)
        except Exception as e:
            print(str(e))  # Logging would be ideal. Just doing simple printing for now

        response = self.workers[port][1].map(request)  # call the map method using the stub

        if response.code != 200:
            print("Error in response")  # Logging would be ideal. Just doing simple printing for now

        self.workers[port][0] = 0  # release worker

        return

    def reduceTasks(self, workerPort, reducer_id):
        self.workers[workerPort][0] = 1  # mark worker as busy

        try:
            request = workers_pb2.reducerMetadata(id=reducer_id)
        except Exception as e:
            print(str(e))  # Logging would be ideal. Just doing simple printing for now

        response = self.workers[workerPort][1].reduce(request)

        if response.code != 200:
            print("Error in response")  # Logging would be ideal. Just doing simple printing for now

        self.workers[workerPort][0] = 0  # release worker

        return

    def startDriver(self, request, context):
        driverPort = int(sys.argv[1])
        noOfReduceTasks = request.noOfReducers
        noOfMapTasks = request.noOfMappers

        self.logger.debug(
            f"STARTING ON PORT:{driverPort} WITH "
            f"{noOfReduceTasks}: ReduceTasks and "
            f"{noOfMapTasks}: MapTasks")

        inputFiles = glob.glob(f"{request.filesDirectory}/*.txt")
        self.logger.debug(f"Inputfiles {inputFiles}")

        worker_ports = [int(port) for port in request.ports.split(',')]
        self.logger.debug(f"WorkerPort: {worker_ports}")

        for port in worker_ports:

            channel = grpc.insecure_channel(f"127.0.0.1:{port}")
            try:
                self.logger.debug(f"CONNETCTING TO WORKER ON: {channel}")
                grpc.channel_ready_future(channel).result(timeout=10)

            except grpc.FutureTimeoutError:
                self.logger.exception(f"COULD NOT CONNECT: {channel}")

            self.workers[port] = [0, workers_pb2_grpc.WorkerStub(channel)]
            request = workers_pb2.driverPort(port=driverPort)

            self.logger.debug(f"CREATING REQUEST")
            statusCode = self.workers[port][1].setDriverPort(request)

            if statusCode.code != 200:
                self.logger.exception("Error in setting driver port")

        self.logger.debug(f"SUBMITTING MAP TASKS")
        with futures.ThreadPoolExecutor() as executor:
            mapIdCounter = 0

            for filePath in inputFiles:
                self.logger.debug(f"PROCESSING {filePath}")
                if mapIdCounter >= noOfMapTasks:
                    mapIdCounter = 0

                workerAvailable = self.retrieve_available_worker()
                while workerAvailable == False:
                    time.sleep(3)  # sleep and wait for a worker to be free
                    workerAvailable = self.retrieve_available_worker()

                executor.submit(
                    self.mapTasks,
                    worker=workerAvailable,
                    filePath=filePath,
                    mapIdCounter=mapIdCounter,
                    noOfReduceTasks=noOfReduceTasks,
                )

                mapIdCounter += 1

        self.logger.debug(f"SUBMITTING REDUCE TASKS")
        with futures.ThreadPoolExecutor() as executor:

            for reduceID in range(noOfReduceTasks):

                workerAvailable = self.retrieve_available_worker()

                while workerAvailable == False:
                    time.sleep(3)  # sleep and wait for a worker to be free
                    workerAvailable = self.retrieve_available_worker()

                executor.submit(
                    self.reduceTasks,
                    workerPort=workerAvailable,
                    reducer_id=reduceID,
                )

        return driver_pb2.status(code=200)


def server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    driver_pb2_grpc.add_DriverServicer_to_server(Driver(), server)

    # get driver port
    port = sys.argv[1]
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("KEYBOARD")
        server.stop(0)


if __name__ == "__main__":
    server()